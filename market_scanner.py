#!/usr/bin/env python3
"""NIFTY v147 price and open-interest scanner. Python 3.11, standard library only."""

from __future__ import annotations

import argparse
import copy
import fcntl
import json
import math
import os
import smtplib
import ssl
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from hashlib import sha256
from math import isfinite, sqrt
from pathlib import Path
from statistics import median
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

VERSION = "147.4.0"
# Releases share this on-disk schema so positions and queued alerts survive upgrades.
STATE_VERSION = "145.0.0"
IST = timezone(timedelta(hours=5, minutes=30))
INDEX = "NSE_INDEX|Nifty 50"
INDIA_VIX = "NSE_INDEX|India VIX"
MINUTE = timedelta(minutes=1)
THREE = 3 * MINUTE
ALERT_KINDS = {"ENTRY", "SL_REVISED", "T1", "T2", "T2_REVISED", "EXIT"}
REVERSAL_KINDS = {"DOUBLE_REJECTION", "WICK_RETEST"}


class ScannerError(RuntimeError):
    pass


class ProviderError(ScannerError):
    pass


class DataError(ScannerError):
    pass


def finite_json_float(value: Any) -> float:
    f = float(value)
    if not math.isfinite(f):
        raise ValueError("nonfinite value")
    return f


def timestamp(value: Any) -> datetime:
    if isinstance(value, bool) or value is None:
        raise DataError("Invalid timestamp")
    try:
        if isinstance(value, (int, float)) or (
            isinstance(value, str) and value.isdigit()
        ):
            n = float(value)
            if not math.isfinite(n):
                raise ValueError("nonfinite timestamp")
            dt = datetime.fromtimestamp(n / 1000 if n > 1e11 else n, timezone.utc)
        else:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError("timezone absent")
        return dt.astimezone(IST)
    except (ValueError, OverflowError, TypeError) as exc:
        raise DataError("Invalid timestamp") from exc


def read_number(value: Any, name: str, *, positive=False, nonnegative=False) -> float:
    if isinstance(value, bool):
        raise DataError("Boolean numeric field " + name)
    try:
        n = float(value)
    except (ValueError, TypeError) as exc:
        raise DataError("Invalid numeric field " + name) from exc
    if not math.isfinite(n) or (positive and n <= 0) or (nonnegative and n < 0):
        raise DataError("Nonfinite/out of range " + name)
    return n


@dataclass(frozen=True)
class Candle:
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0

    def __post_init__(self):
        if self.start.tzinfo is None or self.start.second or self.start.microsecond:
            raise DataError("Candle start must be timezone-aware, minute aligned")
        values = (self.open, self.high, self.low, self.close, self.volume)
        if (
            not all(math.isfinite(x) for x in values)
            or min(values[:4]) <= 0
            or self.volume < 0
        ):
            raise DataError("Invalid OHLCV")
        if (
            self.low > min(self.open, self.close)
            or self.high < max(self.open, self.close)
            or self.high < self.low
        ):
            raise DataError("Impossible OHLC")


def day_time(now: datetime, hour: int, minute: int) -> datetime:
    return now.astimezone(IST).replace(
        hour=hour, minute=minute, second=0, microsecond=0
    )


def serialize_bar(c: Candle) -> list[Any]:
    return [c.start.isoformat(), c.open, c.high, c.low, c.close, c.volume]


def parse_candles(raw: list, now: datetime) -> list[Candle]:
    """Drop uncompleted bars; refuse inconsistent duplicates, duplicates do not shadow data."""
    if not isinstance(raw, list):
        raise DataError("Candle payload must be list")
    unique: dict[datetime, Candle] = {}
    for row in raw:
        try:
            if not isinstance(row, (list, tuple)) or len(row) < 5:
                raise DataError("Malformed candle row")
            start = timestamp(row[0])
            if start.second or start.microsecond:
                raise DataError("Unaligned candle")
            if start + timedelta(minutes=1) > now - timedelta(seconds=1):
                continue
            c = Candle(
                start,
                *(
                    read_number(row[i], f"candle_{i}", positive=True)
                    for i in range(1, 5)
                ),
                (
                    read_number(row[5], "volume", nonnegative=True)
                    if len(row) > 5
                    else 0.0
                ),
            )
        except (DataError, TypeError) as exc:
            raise DataError("Invalid OHLC row") from exc
        if c.start in unique and c != unique[c.start]:
            raise DataError("Conflicting duplicate candles")
        unique[c.start] = c
    ordered = sorted(unique.values(), key=lambda c: c.start)
    if not ordered:
        raise DataError("No completed candles")
    return ordered


def aggregate(
    bars: list[Candle], duration: int, session_open: datetime
) -> list[Candle]:
    groups: dict[datetime, list[Candle]] = {}
    for bar in bars:
        offset = (bar.start - session_open) // MINUTE
        if offset >= 0:
            start = session_open + (offset // duration) * duration * MINUTE
            groups.setdefault(start, []).append(bar)
    return [
        Candle(
            start,
            group[0].open,
            max(bar.high for bar in group),
            min(bar.low for bar in group),
            group[-1].close,
            sum(bar.volume for bar in group),
        )
        for start, group in sorted(groups.items())
        if len(group) == duration
        and all(bar.start == start + i * MINUTE for i, bar in enumerate(group))
    ]


class Upstox:

    def __init__(self, token: str):
        if not token or any((c in token for c in "\r\n")):
            raise ProviderError("UPSTOX_ANALYTICS_TOKEN missing or invalid")
        self._token = token

    source = "UPSTOX"
    endpoint = "https://api.upstox.com"

    def get(
        self, path: str, params: dict | None = None, *, timeout: int = 7, attempts: int = 2
    ):
        url = (
            self.endpoint
            + path
            + ("?" + urlencode(params) if params else "")
        )
        req = Request(
            url,
            headers={
                "Authorization": "Bearer " + self._token,
                "Accept": "application/json",
                "User-Agent": f"nifty-scanner/{VERSION}",
            },
        )
        for attempt in range(attempts):
            try:
                with urlopen(req, timeout=timeout) as r:

                    def reject_constant(value):
                        raise ValueError("Invalid numeric JSON")

                    obj = json.load(
                        r, parse_constant=reject_constant, parse_float=finite_json_float
                    )
                if (
                    not isinstance(obj, dict)
                    or obj.get("status") != "success"
                    or "data" not in obj
                ):
                    raise ProviderError(
                        "Upstox returned an unsuccessful or invalid response"
                    )
                return obj["data"]
            except HTTPError as e:
                if e.code in (429, 500, 502, 503, 504) and attempt + 1 < attempts:
                    time.sleep(1 + attempt)
                    continue
                raise ProviderError(f"Upstox request failed HTTP {e.code}") from None
            except (URLError, TimeoutError, OSError, ValueError):
                if attempt + 1 < attempts:
                    time.sleep(1 + attempt)
                    continue
                raise ProviderError(
                    "Upstox request failed or returned invalid JSON"
                ) from None
        raise ProviderError("Upstox request failed")

    def candles(self, key=INDEX):
        data = self.get(
            "/v3/historical-candle/intraday/" + quote(key, safe="") + "/minutes/1"
        )
        if not isinstance(data, dict) or not isinstance(data.get("candles"), list):
            raise ProviderError("Invalid candle response")
        return data["candles"]

    def contracts(self, today: date):
        data = self.get("/v2/option/contract", {"instrument_key": INDEX})
        if not isinstance(data, list):
            raise ProviderError("Invalid option contract response")
        rows = []
        for r in data:
            if not isinstance(r, dict):
                raise ProviderError("Malformed contract record")
            if r.get("underlying_key") != INDEX or r.get("instrument_type") not in (
                "CE",
                "PE",
            ):
                continue
            try:
                exp = date.fromisoformat(str(r["expiry"]))
            except (ValueError, KeyError):
                continue
            if exp >= today:
                try:
                    strike = read_number(
                        r["strike_price"], "listed_strike", positive=True
                    )
                    lot = read_number(r["lot_size"], "listed_lot", positive=True)
                    key = r["instrument_key"]
                    if not lot.is_integer() or not isinstance(key, str) or not key:
                        continue
                except (DataError, KeyError):
                    continue
                rows.append(
                    {
                        "expiry": exp.isoformat(),
                        "instrument_key": key,
                        "instrument_type": r["instrument_type"],
                        "strike_price": strike,
                        "lot_size": int(lot),
                    }
                )
        if not rows:
            return None, []
        expiry = min((date.fromisoformat(r["expiry"]) for r in rows)).isoformat()
        return (expiry, [r for r in rows if r["expiry"] == expiry])

    def chain(self, expiry: str, contracts: list[dict]):
        data = self.get(
            "/v2/option/chain", {"instrument_key": INDEX, "expiry_date": expiry},
            timeout=3, attempts=1,
        )
        if not isinstance(data, list) or not data:
            raise ProviderError("Empty option chain")
        valid = {
            r["instrument_key"]: (float(r["strike_price"]), r["instrument_type"])
            for r in contracts
            if r.get("instrument_key") and r.get("strike_price") is not None
        }
        result = {}
        repeated = set()
        for row in data:
            if (
                not isinstance(row, dict)
                or row.get("underlying_key") != INDEX
                or row.get("expiry") != expiry
            ):
                continue
            try:
                strike = read_number(
                    row.get("strike_price"), "chain strike", positive=True
                )
            except DataError:
                continue
            for side, field in (("CE", "call_options"), ("PE", "put_options")):
                option = row.get(field)
                if not isinstance(option, dict):
                    continue
                key = option.get("instrument_key")
                if not isinstance(key, str) or valid.get(key) != (strike, side):
                    continue
                if key in result:
                    repeated.add(key)
                market = option.get("market_data") or {}
                try:
                    oi = read_number(market.get("oi"), "live OI", nonnegative=True)
                except (AttributeError, DataError):
                    oi = None
                prices = {}
                if isinstance(market, dict):
                    for source, name in (("bid_price", "bid"), ("ask_price", "ask"), ("ltp", "ltp")):
                        try:
                            prices[name] = read_number(market.get(source), name, positive=True)
                        except DataError:
                            prices[name] = None
                greeks = option.get("option_greeks") or {}
                for name in ("iv","delta","theta","gamma","volume"):
                    try:
                        prices[name] = read_number((market if name=="volume" else greeks).get(name),name)
                    except (AttributeError,DataError):
                        prices[name] = None
                result[key] = {
                    **prices,
                    "instrument_key": key,
                    "expiry": expiry,
                    "strike": strike,
                    "side": side,
                    "oi": oi if oi is not None and oi.is_integer() else None,
                }
        usable = [row for key, row in result.items() if key not in repeated]
        if not usable:
            raise ProviderError("Incomplete option chain")
        return usable

    def quotes(self, keys: list[str], **request_options):
        if not keys:
            return {}
        data = self.get(
            "/v2/market-quote/quotes", {"instrument_key": ",".join(dict.fromkeys(keys))},
            **request_options,
        )
        if not isinstance(data, dict):
            raise ProviderError("Invalid quote response")
        out = {}
        for q in data.values():
            if not isinstance(q, dict):
                continue
            key = q.get("instrument_token")
            stamp = q.get("timestamp")
            if key not in keys or not stamp:
                continue
            try:
                if key in (INDEX, INDIA_VIX):
                    quoted = {
                        "last_price": read_number(
                            q.get("last_price"), "last price", positive=True
                        )
                    }
                else:
                    depth = q.get("depth") or {}
                    buys = depth.get("buy") or []
                    sells = depth.get("sell") or []
                    quoted = {}
                    for field, levels in (("bid", buys), ("ask", sells)):
                        price = (levels[0] or {}).get("price") if levels else None
                        try:
                            quoted[field] = read_number(price, field, positive=True)
                        except DataError:
                            quoted[field] = 0.0
                out[key] = {**quoted, "timestamp": stamp}
            except (AttributeError, DataError, TypeError):
                continue
        return out


    def audit_quotes(self, keys):
        return self.quotes(keys, timeout=2, attempts=1)


@contextmanager
def local_lock(state_path: Path):
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(state_path) + ".lock", "a+") as f:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def append_audit(path: Path, event: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(
            json.dumps(event, sort_keys=True, allow_nan=False, separators=(",", ":"))
            + "\n"
        )
        f.flush()
        os.fsync(f.fileno())


def arm_delivery(state: dict, token: str, now: datetime) -> int:
    if not token:
        raise ScannerError("Notification claim token required")
    count = 0
    for e in state["outbox"]:
        if (
            e.get("kind") in ALERT_KINDS
            and e.get("status") == "CLAIMED"
            and e.get("claim") == token
        ):
            # MUST be COMMITTED and PUSHED before the first SMTP socket.
            e.update(
                status="DELIVERY_UNCERTAIN",
                attempted_at=now.isoformat(),
                smtp_stage="ARMED_NO_NETWORK",
            )
            count += 1
    return count


FEED_ERRORS = (ScannerError, OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, OverflowError)


def grid_for(contracts: list[dict]) -> list[float]:
    return sorted({c["strike_price"] for c in contracts})


def atm_index(grid: list[float], spot: float) -> int:
    return min(range(len(grid)), key=lambda i: abs(grid[i] - spot))


def opening_band(grid: list[float], close: float) -> list[float]:
    if not grid:
        return []
    index = atm_index(grid, close)
    return grid[max(0, index - 10) : index + 11]


def nearby_oi_pivots(grid, close, closing):
    """Keep nearby paired concentrations on either side of the prior close."""
    pivots = []
    for strike in option_window(grid, close, wing=2):
        call, put = closing.get((strike, "CE")), closing.get((strike, "PE"))
        if call is None or put is None or call == put:
            continue
        side = "CE" if call > put else "PE"
        pivots.append({"price": strike, "side": side,
                       "role": "RESISTANCE" if side == "CE" else "SUPPORT",
                       "closing_oi": max(call, put), "opposite_closing_oi": min(call, put)})
    return pivots


def opening_map(
    prior: Candle,
    expiry: str,
    grid: list[float],
    opening: dict,
    closing: dict,
    source_at: datetime,
) -> dict:
    """Rank each leg independently. Keep nearby buildup strikes at their own prices."""
    band = opening_band(grid, prior.close)
    levels, scores, missing = [], [], []
    for side, prefix, role in (("PE", "S", "SUPPORT"), ("CE", "R", "RESISTANCE")):
        known = []
        for strike in band:
            key = (strike, side)
            if key not in closing:
                missing.append({"strike": strike, "side": side})
                continue
            change = closing[key] - opening[key] if key in opening else None
            known.append(
                {
                    "price": strike,
                    "side": side,
                    "role": role,
                    "opening_oi": opening.get(key),
                    "closing_oi": closing[key],
                    "change": change,
                }
            )
        known.sort(
            key=lambda row: (
                -row["closing_oi"],
                abs(row["price"] - prior.close),
                row["price"],
            )
        )
        for rank, row in enumerate(known, 1):
            row["close_rank"] = rank
        primary = sorted(
            [row for row in known if row["closing_oi"] > 0][:2],
            key=lambda row: (abs(row["price"] - prior.close), row["price"]),
        )
        primary_indices = {band.index(row["price"]) for row in primary}
        labels = {row["price"]: f"{prefix}{i}" for i, row in enumerate(primary, 1)}
        for row in known:
            strike = row["price"]
            label = labels.get(strike)
            adjacent = any(abs(band.index(strike) - i) == 1 for i in primary_indices)
            if label or (adjacent and row["change"] is not None and row["change"] > 0):
                levels.append(
                    {
                        **row,
                        "label": label or f"{side}_{strike:g}",
                        "reason": (
                            "CLOSING_CONCENTRATION" if label else "ADJACENT_BUILDUP"
                        ),
                    }
                )
        scores.extend(known)
    pivots = nearby_oi_pivots(grid, prior.close, closing)
    nearby = [p for p in pivots if (p["side"] == "CE" and p["price"] > prior.close)
              or (p["side"] == "PE" and p["price"] < prior.close)]
    return {
        "session": prior.start.date().isoformat(),
        "expiry": expiry,
        "source_at": source_at.isoformat(),
        "strike_step": min((b - a for a, b in zip(grid, grid[1:])), default=50.0),
        "prior": serialize_bar(prior),
        "levels": levels,
        "nearby_levels": nearby,
        "nearby_pivots": pivots,
        "scores": scores,
        "missing": missing,
    }


class MarketData(Upstox):
    def bounds(self, day: date) -> tuple[datetime, datetime] | None:
        rows = self.get(f"/v2/market/timings/{day}")
        if not isinstance(rows, list):
            raise ProviderError("INVALID_EXCHANGE_CALENDAR")
        sessions = set()
        for row in rows:
            if row.get("exchange") != "NFO":
                continue
            start, end = timestamp(row["start_time"]), timestamp(row["end_time"])
            if start.date() == day and start < end:
                if (start.hour, start.minute) == (9, 15):
                    end = min(end, day_time(start, 15, 30))
                sessions.add((start, end))
        if len(sessions) > 1:
            raise ProviderError("MULTIPLE_EXCHANGE_SESSIONS")
        return next(iter(sessions), None)

    def historical(self, key: str, interval: str, start: date, end: date) -> list:
        data = self.get(
            f"/v3/historical-candle/{quote(key, safe='')}/{interval}/{end}/{start}"
        )
        if not isinstance(data, dict) or not isinstance(data.get("candles"), list):
            raise ProviderError("INVALID_HISTORICAL_CANDLES")
        return data["candles"]

    def prior_map(self, today: date, expiry: str, contracts: list[dict]) -> dict:
        raw = self.historical(
            INDEX, "days/1", today - timedelta(days=45), today - timedelta(days=1)
        )
        prior = parse_candles(raw, datetime.combine(today, datetime.min.time(), IST))[
            -1
        ]
        day = today - timedelta(days=1)
        while day > prior.start.date():
            if self.bounds(day):
                raise ProviderError("LATEST_COMPLETED_SESSION_INDEX_CANDLE_MISSING")
            day -= timedelta(days=1)
        bounds = self.bounds(prior.start.date())
        if not bounds:
            raise ProviderError("PRIOR_INDEX_CANDLE_HAS_NO_EXCHANGE_SESSION")
        opens, closes = bounds
        grid = grid_for(contracts)
        band = set(opening_band(grid, prior.close))
        to_fetch = [c for c in contracts if c["strike_price"] in band]

        def read_leg(contract):
            ends = {}
            try:
                rows = self.historical(
                    contract["instrument_key"], "minutes/1", day, day
                )
                for row in rows:
                    at = timestamp(row[0])
                    if at in (opens, closes - MINUTE) and len(row) >= 7:
                        try:
                            oi = read_number(row[6], "historical OI", nonnegative=True)
                        except DataError:
                            continue
                        if oi.is_integer():
                            if at in ends and ends[at] != int(oi):
                                raise DataError("CONFLICTING_HISTORICAL_OI")
                            ends[at] = int(oi)
            except FEED_ERRORS as exc:
                return contract, {}, str(exc)
            return contract, ends, None

        opening, closing, errors = {}, {}, []
        with ThreadPoolExecutor(max_workers=4) as pool:
            for contract, ends, error in pool.map(read_leg, to_fetch):
                key = (contract["strike_price"], contract["instrument_type"])
                if error:
                    errors.append({"strike": key[0], "side": key[1], "reason": error})
                if opens in ends:
                    opening[key] = ends[opens]
                if closes - MINUTE in ends:
                    closing[key] = ends[closes - MINUTE]
        result = opening_map(prior, expiry, grid, opening, closing, closes)
        result["errors"] = errors
        return result


@dataclass(frozen=True)
class Level:
    price: float
    role: str
    label: str


def market_levels(mapping: dict | None) -> list[Level]:
    if not mapping:
        return []
    prior = mapping["prior"]
    levels = [
        Level(row["price"], row["role"], row["label"]) for row in mapping["levels"]
    ]
    return levels + [
        Level(prior[2], "RESISTANCE", "PRIOR_HIGH"),
        Level(prior[3], "SUPPORT", "PRIOR_LOW"),
    ]


def decision_close(opens: datetime, now: datetime) -> datetime:
    # Candle timestamps are starts. Keep the provider close grace used by v141.
    return opens + max(0, (now - timedelta(seconds=1) - opens) // THREE) * THREE


def minutes_for(through: datetime) -> set[datetime]:
    return {through - n * MINUTE for n in (3, 2, 1)}


def wick_retest(bars: list[Candle], level: float, role: int, zone_width: float):
    """Find a second approach separated by a retreat from the first wick."""
    if len(bars) < 3:
        return None
    current, previous = bars[-1], bars[-2]
    rebound = current.high - previous.high if role > 0 else previous.low - current.low
    if rebound <= 0:
        return None
    retreat = previous.low if role > 0 else previous.high
    following = previous
    for prior in reversed(bars[:-2]):
        if following.start - prior.start != THREE or role * (prior.close - level) >= 0:
            break
        wick = prior.high if role > 0 else prior.low
        if abs(wick - level) <= zone_width and role * (wick - retreat) >= zone_width:
            return {"at": (prior.start + THREE).isoformat(), "extreme": wick}
        retreat = min(retreat, prior.low) if role > 0 else max(retreat, prior.high)
        following = prior
    return None


def directional_context(threes, through, context, signals):
    """Qualify level tests against recent structure and detect independent range breaks."""
    if (
        not threes
        or threes[-1].start + THREE != through
        or context.get("through") != through.isoformat()
        or "close" not in context
    ):
        return []
    bar = threes[-1]
    prev = threes[-4:-1]
    if not prev:
        context["regime"] = "OPENING"
        return signals
    if any(b.start + THREE != n.start for b, n in zip(prev, [*prev[1:], bar])):
        context["regime"] = "DATA_GAP"
        return []
    # Three bars are the shortest window with two consecutive close-to-close
    # moves. Overlapping highs and lows alone do not establish a trend.
    high = max(b.high for b in prev)
    low = min(b.low for b in prev)
    changes = [b.close - a.close for a, b in zip(prev, prev[1:])]
    bias = 0
    if len(changes) == 2:
        if min(changes) > 0:
            bias = 1
        elif max(changes) < 0:
            bias = -1
    breakout = 1 if bar.close > high else -1 if bar.close < low else 0
    context["recent_structure"] = dict(
        high=high, low=low, close_changes=changes, bias=bias, breakout=breakout
    )
    # Require a break of the most recent opposing bar on reversals. A
    # continuation in balance needs a close outside the whole range.
    balanced = len(prev) == 3 and not bias
    inside_balance = balanced and not breakout
    allowed = []
    for signal in signals:
        if inside_balance and signal["kind"] not in REVERSAL_KINDS:
            continue
        side = signal["side"]
        if breakout and side != breakout:
            continue
        if signal["kind"] in REVERSAL_KINDS:
            if side == bias:
                continue
            trigger = prev[-1].high if side > 0 else prev[-1].low
            if side * (bar.close - trigger) <= 0:
                # Early opening reversals can confirm at the live quote after
                # a completed close through the prior candle body.
                body = (
                    max(prev[-1].open, prev[-1].close)
                    if side > 0
                    else min(prev[-1].open, prev[-1].close)
                )
                if len(prev) == 3 or side * (bar.close - body) <= 0:
                    continue
            signal = dict(signal, confirmation_level=trigger)
        elif bias == -side and not breakout:
            continue
        allowed.append(signal)
    if breakout:
        # A break against an established trend needs a rejection or a
        # subsequent continuation. Never relabel the first bounce.
        if bias == -breakout:
            allowed = [s for s in allowed if s["kind"] in REVERSAL_KINDS]
        elif not any(s["side"] == breakout for s in allowed):
            edge = high if breakout > 0 else low
            allowed.append(
                dict(
                    id=f"{through.isoformat()}:{breakout}",
                    at=through.isoformat(),
                    side=breakout,
                    scenario="CONTINUOUS_BULLISH" if breakout > 0 else "CONTINUOUS_BEARISH",
                    kind="CONTINUATION",
                    level=edge,
                    level_label="RECENT_RANGE_BREAK",
                    invalidation=bar.low if breakout > 0 else bar.high,
                    structure_at=bar.start.isoformat(),
                    close=bar.close,
                    first_test=None,
                    retest_extreme=bar.low if breakout > 0 else bar.high,
                )
            )
    if inside_balance and not allowed:
        context["regime"] = "SIDEWAYS"
        return []
    context["regime"] = (
        allowed[0]["scenario"]
        if allowed
        else "BULLISH"
        if bias > 0
        else "BEARISH"
        if bias < 0
        else "UNCONFIRMED"
    )
    return allowed


def price_event(
    bars: list[Candle], opens: datetime, through: datetime, mapping: dict | None
) -> tuple[dict, dict | None]:
    """Replay closed candles causally. Extremes describe trend; closes confirm level events."""
    threes = [bar for bar in aggregate(bars, 3, opens) if bar.start + THREE <= through]
    fixed = market_levels(mapping)
    step = (mapping or {}).get("strike_step", 50.0)
    zone_width = step / 2
    fixed = list({(level.price, level.role): level for level in reversed(fixed)}.values())
    intraday = []
    tests = {}
    defended = {}
    flipped = set()
    previous = before_previous = None
    context = {"state": "COLLECTING_OPENING_BASELINE"}
    bias = 0
    for bar in threes:
        at = bar.start + THREE
        if bar.start != (previous.start + THREE if previous else opens):
            tests.clear()
            defended.clear()
            flipped.clear()
            intraday.clear()
            before_previous = None
            bias, previous = 0, bar
            context = {"state": "DATA_GAP", "through": at.isoformat()}
            continue
        prior = (mapping or {}).get("prior")
        previous_close = previous.close if previous else prior[4] if prior else None
        high_break = bar.high > previous.high if previous else bool(prior and bar.high > prior[2])
        low_break = bar.low < previous.low if previous else bool(prior and bar.low < prior[3])
        if high_break and not low_break:
            bias = 1
        elif low_break and not high_break:
            bias = -1
        context = {
            "state": (
                "SIDEWAYS" if previous and high_break == low_break
                else {1: "BULLISH", -1: "BEARISH", 0: "SIDEWAYS"}[bias]
            ),
            "trend_side": bias,
            "level_zone_width": zone_width,
            "through": at.isoformat(),
            "higher_high": high_break,
            "lower_low": low_break,
            "previous_close": previous_close,
            "open": bar.open,
            "high": bar.high,
            "low": bar.low,
            "close": bar.close,
            "tests": [],
        }
        moves, wick_moves = [], []
        if previous_close is not None:
            if before_previous is not None:
                for role, extreme, left, right in (
                    (1, previous.high, before_previous.high, bar.high),
                    (-1, previous.low, before_previous.low, bar.low),
                ):
                    if role * (extreme - left) <= 0 or role * (extreme - right) <= 0:
                        continue
                    label = "RESISTANCE" if role > 0 else "SUPPORT"
                    if any(((-1 if level in flipped else 1)
                            * (1 if level.role == "RESISTANCE" else -1)) == role
                           and abs(level.price - extreme) <= zone_width
                           for level in (*fixed, *intraday)):
                        continue
                    level = Level(extreme, label, "CONFIRMED_INTRADAY_SWING")
                    intraday.append(level)
                    tests[(level, role)] = {
                        "at": (previous.start + THREE).isoformat(), "extreme": extreme,
                        "separated": False,
                    }
            for level in (*fixed, *intraday):
                price = level.price
                direction = 1 if level.role == "RESISTANCE" else -1
                # A cleared resistance can become support, and vice versa.
                role = -direction if level in flipped else direction
                key = (level, role)
                crossed = role * (previous_close - price) <= 0 < role * (bar.close - price)
                extends = (role > 0 and high_break) or (role < 0 and low_break)
                if crossed:
                    tested = key in tests
                    defended.pop(level, None)
                    tests.pop(key, None)
                    tests.pop((level, -role), None)
                    if extends and (level in fixed or tested):
                        stop = bar.low if role > 0 else bar.high
                        if previous:
                            stop = min(stop, previous.low) if role > 0 else max(stop, previous.high)
                        moves.append((role, level, stop, "CONTINUATION", None))
                    if level in flipped:
                        flipped.remove(level)
                    else:
                        flipped.add(level)
                    continue

                extreme = bar.high if role > 0 else bar.low
                near = abs(extreme - price) <= zone_width
                rejected = near and role * (price - bar.close) > 0 and role * (extreme - bar.close) > 0
                first = tests.get(key)
                if not rejected:
                    if first and not near and role * (price - extreme) > zone_width:
                        first["separated"] = True
                    continue
                role_name = "RESISTANCE" if role > 0 else "SUPPORT"
                context["tests"].append({
                    "level": price, "role": role_name,
                    "extreme": extreme, "at": at.isoformat(),
                    "first_test": first["at"] if first else None,
                })
                # Require a distinct intervening swing away from the tested zone.
                if first and first["separated"]:
                    if level in intraday:
                        defended[level] = {"level": price, "role": role_name,
                                           "first_test": first["at"], "last_test": at.isoformat()}
                    stop = max(first["extreme"], extreme) if role > 0 else min(first["extreme"], extreme)
                    moves.append((-role, level, stop, "DOUBLE_REJECTION", first["at"]))
                elif first is None or (
                    not first["separated"] and role * (extreme - first["extreme"]) > 0
                ):
                    tests[key] = {
                        "at": at.isoformat(),
                        "extreme": extreme, "separated": False,
                    }
                if at == through and not (first and first["separated"]):
                    wick_first = wick_retest(threes, price, role, zone_width)
                    if wick_first:
                        stop = max(wick_first["extreme"], extreme) if role > 0 else min(
                            wick_first["extreme"], extreme)
                        move = (-role, level, stop, "WICK_RETEST", wick_first["at"])
                        if not any(other[0] == -role and other[1].price == price
                                   for other in wick_moves):
                            wick_moves.append(move)
        reversals = [move for move in moves if move[3] == "DOUBLE_REJECTION"]
        continuations = [move for move in moves if move[3] == "CONTINUATION"]
        signals = []
        for collection in (reversals, continuations, wick_moves):
            sides = {move[0] for move in collection}
            if len(sides) > 1:
                context["conflicting_level_events"] = True
            for side, level, stop, kind, first_test in sorted(
                collection, key=lambda move: side_key(move, bar.close), reverse=True,
            ):
                if side * (bar.close - stop) <= 0:
                    continue
                if kind in REVERSAL_KINDS:
                    scenario = "BEARISH_TO_BULLISH" if side > 0 else "BULLISH_TO_BEARISH"
                else:
                    scenario = "CONTINUOUS_BULLISH" if side > 0 else "CONTINUOUS_BEARISH"
                signals.append({
                    "id": f"{at.isoformat()}:{side}", "at": at.isoformat(), "side": side,
                    "scenario": scenario, "kind": kind, "level": level.price, "level_label": level.label,
                    "close": bar.close, "invalidation": stop, "first_test": first_test,
                    "structure_at": first_test or (previous.start if previous else bar.start).isoformat(),
                    "retest_extreme": bar.low if side > 0 else bar.high,
                })
        context["price_candidates"] = signals
        context["defended_intraday"] = list(defended.values())
        before_previous = previous
        previous = bar
    raw = context.get("price_candidates", [])
    candidates = directional_context(threes, through, context, raw)
    context["price_candidates"] = candidates
    if context.get("regime") == "SIDEWAYS":
        context.update(state="SIDEWAYS", trend_side=0)
    context["level_events_seen"] = len(raw)
    context["conflicting_level_events"] = len({s["side"] for s in candidates}) > 1
    return context, candidates[0] if candidates else None


def side_key(move: tuple, close: float) -> float:
    side, level, _, kind, _ = move
    return -abs(level.price - close) if kind == "DOUBLE_REJECTION" else side * level.price


OI_WING = 3
OI_WINDOW_SIZE = 2 * OI_WING + 1


def option_window(grid: list[float], spot: float, *, wing: int = OI_WING) -> list[float]:
    """Listed strikes around the nearest ATM. Preserve the existing tie break."""
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    atm = atm_index(grid, spot)
    return grid[max(0, atm - wing) : atm + wing + 1]


def oi_sample(chain: list[dict], expiry: str, now: datetime, source="UPSTOX") -> dict:
    legs = {
        f'{float(row["strike"])}:{row["side"]}': [row["instrument_key"], int(row["oi"])]
        for row in chain
        if row["expiry"] == expiry and row["oi"] is not None
    }
    return {
        "received_at": now.isoformat(), "expiry": expiry, "legs": legs, "source": source,
        "premiums": {f'{float(row["strike"])}:{row["side"]}': row["ltp"]
                     for row in chain if row["expiry"] == expiry and row.get("ltp") is not None},
        "quotes": {
            f'{float(row["strike"])}:{row["side"]}': {
                **row
            }
            for row in chain if row["expiry"] == expiry
        },
    }


def day_state(day: date) -> dict:
    return {
        "day": day.isoformat(),
        "map": None,
        "map_attempt": None,
        "minutes": [],
        "samples": [],
        "last_signal": None,
        "consumed": [],
        "session": None,
        "last_v144_setup": None,
        "last_v144_exit": None,
        "setup_watches": {},
    }


def new_state(day: date) -> dict:
    return {"version": STATE_VERSION, "position": None, "outbox": [], **day_state(day)}


def roll_state(state: dict, day: date):
    if state["day"] != day.isoformat():
        state.pop("last_strategy_exit",None)
        state.pop("last_entry_slot",None)
        state.pop("last_exit_slot",None)
        state.pop("direction_exits",None)
        state.update(day_state(day))
        state["outbox"] = [
            event
            for event in state["outbox"]
            if event["status"] not in ("SENT", "EXPIRED")
        ]


def event_id(
    state: dict, kind: str, reason: str, position: dict, now: datetime, *, revision=None, **info
) -> str:
    key = f'{kind}:{position["id"]}'
    if revision is not None:
        key += f":{revision}"
    digest = sha256(key.encode()).hexdigest()[:24]
    if not any(row["id"] == digest for row in state["outbox"]):
        state["outbox"].append(
            {
                "id": digest,
                "kind": kind,
                "created_at": now.isoformat(),
                "status": "PENDING",
                "position": copy.deepcopy(position),
                "reason": reason,
                **info,
            }
        )
    return digest


def close_position(state: dict, now: datetime, reason: str, **info) -> dict:
    position = state["position"]
    if position.get("strategy")==147:
        state.setdefault("direction_exits",{})[str(position["side"])]=now.isoformat()
        state["last_strategy_exit"]={"side":position["side"],"at":now.isoformat()}
    identity = event_id(state, "EXIT", reason, position, now, **info)
    state["position"] = None
    if position.get("v144_plan"):
        state["last_v144_exit"] = {"side": position["side"], "at": now.isoformat()}
    return {
        "action": "EXIT",
        "reason": reason,
        "position_id": position["id"],
        "alert_id": identity,
        **info,
    }


def event_option_quote(reading, side, earliest=None):
    if reading is None or (earliest is not None and reading[1] < earliest):
        return None
    value, observed = reading
    return {"price": value, "at": observed.isoformat(), "side": side}


def manage_legacy_position(
    state: dict,
    bars: list[Candle],
    spot: float | None,
    now: datetime,
    deadline: datetime,
    opens: datetime,
) -> dict:
    position = state["position"]
    if not position:
        return {"action": "NONE"}
    opened = timestamp(position["opened_at"])
    if opened.date() < now.date() or now >= deadline:
        return close_position(state, now, "SESSION_EXIT", spot=spot)
    side, target = position["side"], position["target"]
    target2 = position.get("target2")

    def observe_targets(price, **info):
        if target2 is None:
            if target is not None and side * (price - target) >= 0:
                return close_position(state, now, "FIRST_OBJECTIVE", spot=price, **info)
            return None
        if not position.get("target1_hit") and side * (price - target) >= 0:
            position["target1_hit"] = True
            event_id(state, "T1", "FIRST_OBJECTIVE", position, now, spot=price, **info)
        if not position.get("target2_hit") and side * (price - target2) >= 0:
            position["target2_hit"] = True
            extension = position.get("extension")
            if extension is not None:
                # Once T2 is reached, the T1 level protects the continuation leg.
                position["stop"] = max((position["stop"], target), key=lambda p: side * p)
            event_id(state, "T2", "SECOND_OBJECTIVE", position, now, spot=price, **info)
            if extension is None:
                return close_position(state, now, "SECOND_OBJECTIVE", spot=price, **info)
        extension = position.get("extension")
        if extension is not None and side * (price - extension) >= 0:
            return close_position(state, now, "CONTINUATION_OBJECTIVE", spot=price, **info)
        return None
    through = timestamp(position["monitored_through"])
    failed = {
        bar.start + THREE: bar.close
        for bar in aggregate(bars, 3, opens)
        if bar.start + THREE > opened and side * (bar.close - position["level"]) <= 0
    }
    for bar in bars:
        if bar.start < through:
            continue
        if bar.start > through:
            break
        adverse, favorable = (bar.low, bar.high) if side == 1 else (bar.high, bar.low)
        at = bar.start + MINUTE
        # If both prices occur within an OHLC bar their order is unknown.
        if side * (adverse - position["stop"]) <= 0:
            return close_position(
                state, now, "STRUCTURAL_STOP", spot=adverse, candle_at=at.isoformat()
            )
        exit_at_target = observe_targets(favorable, candle_at=at.isoformat())
        if exit_at_target:
            return exit_at_target
        if at in failed:
            return close_position(
                state, now, "FAILED_BREAK", spot=failed[at], candle_at=at.isoformat()
            )
        through = at
        position["monitored_through"] = at.isoformat()
    if spot is not None:
        if side * (spot - position["stop"]) <= 0:
            return close_position(state, now, "STRUCTURAL_STOP", spot=spot)
        exit_at_target = observe_targets(spot)
        if exit_at_target:
            return exit_at_target
    gap = bool(bars and through <= bars[-1].start)
    return {
        "action": "HOLD",
        "position_id": position["id"],
        "candle_gap": gap,
        "index_quote_available": spot is not None,
        "target1_hit": position.get("target1_hit", False),
        "target2_hit": position.get("target2_hit", False),
    }


def update_prices(
    state: dict,
    api: MarketData,
    opens: datetime,
    closes: datetime,
    through: datetime,
    clock: Callable,
    errors: dict,
) -> list[Candle]:
    rows = {timestamp(row[0]): row for row in state["minutes"]}
    for attempt in range(2):
        try:
            response = api.candles()
            for bar in parse_candles(response, clock()):
                if opens <= bar.start < closes:
                    rows[bar.start] = serialize_bar(bar)
        except FEED_ERRORS as exc:
            errors["candles"] = str(exc)
        else:
            errors.pop("candles", None)
        if through <= opens or minutes_for(through) <= rows.keys():
            break
        if attempt == 0:
            time.sleep(1)
    state["minutes"] = [rows[at] for at in sorted(rows)]
    return parse_candles(state["minutes"], clock()) if rows else []


TARGET_RADIUS = 10.0
ENTRY_RR = 1.05
INITIAL_SPOT_RISK = 25.0
RUNNER_PREMIUM_RISK = 12.0


def quote_value(row, field, lower, now):
    """Use the provider timestamp; freshness belongs to this scan's data window."""
    if not row:
        return None
    try:
        at = timestamp(row["timestamp"])
        value = read_number(row[field], field, positive=True)
    except (KeyError, ScannerError, ValueError, TypeError):
        return None
    return (value, at) if lower <= at <= now else None


def compare_chain(current, previous, strikes):
    result = {}
    if not previous or not current or previous["expiry"] != current["expiry"]:
        return result
    if previous.get("source", "UPSTOX") != current.get("source", "UPSTOX"):
        return result
    for strike in strikes:
        row = {}
        for leg in ("CE", "PE"):
            key = f"{float(strike)}:{leg}"
            old = previous["legs"].get(key)
            new = current["legs"].get(key)
            if old and new and old[0] == new[0] and old[1] > 0:
                row[leg] = 100 * (new[1] - old[1]) / old[1]
        result[strike] = row
    return result


def strike_oi_evidence(strike, current, previous, changes, earlier):
    """Premium and OI movement can suggest a flow, without identifying the trader."""
    volumes, premium_flow = {}, {}
    for leg in ("CE", "PE"):
        key = f"{strike:.1f}:{leg}"
        current_row = current.get("legs", {}).get(key)
        volumes[leg] = current_row[1] if current_row else None
        now_price = current.get("premiums", {}).get(key)
        old_price = (previous or {}).get("premiums", {}).get(key)
        change = changes.get(strike, {}).get(leg)
        if now_price is None or old_price is None or change is None:
            continue
        price_change = now_price - old_price
        if change > 0 and price_change:
            flow = "BUYING_BUILDUP" if price_change > 0 else "WRITING_BUILDUP"
        elif change < 0 and price_change:
            flow = "WRITING_UNWIND" if price_change > 0 else "BUYING_UNWIND"
        else:
            flow = None
        direction = "RISING" if price_change > 0 else "FALLING" if price_change < 0 else "UNCHANGED"
        quote = current.get("quotes", {}).get(key, {})
        bid, ask = quote.get("bid"), quote.get("ask")
        within_spread = (
            0 < bid <= ask and bid <= old_price <= ask and bid <= now_price <= ask
            if bid is not None and ask is not None else None
        )
        premium_flow[leg] = {
            "inference": flow,
            "premium_change": price_change,
            "previous_premium": old_price,
            "premium": now_price,
            "premium_direction": direction,
            "within_quoted_spread": within_spread,
        }
    call, put = volumes["CE"], volumes["PE"]
    dominant = None
    if call is not None and put is not None:
        dominant = "CE" if call > put else "PE" if put > call else "BALANCED"
    return {"strike": strike, "change_pct": changes.get(strike, {}),
            "prior_change_pct": earlier.get(strike, {}), "oi": volumes,
            "dominant_oi": dominant, "indicative_premium_flow": premium_flow}


def snapshot_in_slot(sample, slot):
    return slot <= timestamp(sample["received_at"]) < slot + THREE


def chain_at(samples, slot, expiry, source):
    return next(
        (s for s in reversed(samples) if s["expiry"] == expiry
         and s.get("source", "UPSTOX") == source
         and snapshot_in_slot(s, slot)),
        None,
    )


def eligible_target(position, at):
    if not position.get("target1_hit"):
        return position["target"]
    active_at = position.get("target2_active_at")
    return position.get("target2") if active_at and at >= timestamp(active_at) else None


def observe_spot(bar, position):
    side = position["side"]
    target = eligible_target(position, bar.start)
    extreme = bar.high if side > 0 else bar.low
    stop_active = position.get("premium_stop") is None
    adverse = bar.low if side > 0 else bar.high
    hit_target = target is not None and side * (extreme - target) >= -TARGET_RADIUS
    hit_stop = stop_active and side * (adverse - position["stop"]) <= 0
    return extreme if hit_target else None, adverse if hit_stop else None


def raise_runner_stop(position, bid, observed):
    stop = position["premium_stop"]
    peak = position.get("premium_high", stop + RUNNER_PREMIUM_RISK)
    if bid <= peak:
        return None
    position.update(premium_high=bid, premium_high_at=observed.isoformat(),
                    premium_stop=max(stop, round(bid - RUNNER_PREMIUM_RISK, 2)))
    if position["premium_stop"] > stop:
        return {"previous_stop": stop, "stop": position["premium_stop"],
                "high_bid": bid, "observed_at": observed.isoformat()}
    return None


def restore_runner_peak(position, log_path, now):
    """Initialize a pre-trail position from fresh bids already saved in the audit."""
    if (not position or not position.get("v144_plan") or position.get("premium_stop") is None
            or position.get("premium_anchor") is None or not position.get("premium_anchor_at")
            or "premium_high" in position):
        return None
    anchor_at = timestamp(position["premium_anchor_at"])
    if anchor_at.date() != now.date():
        return None
    position["premium_high"] = max(position["premium_anchor"], position["premium_stop"] + RUNNER_PREMIUM_RISK)
    if position["premium_high"] == position["premium_anchor"]:
        position["premium_high_at"] = anchor_at.isoformat()
    latest = (anchor_at, position["premium_anchor"])
    change = None
    try:
        with log_path.open(encoding="utf-8") as audit:
            for line in audit:
                try:
                    frame = json.loads(line)
                    action = frame.get("position_action") or {}
                    stop = frame.get("runner_stop") or {}
                    if action.get("position_id") != position["id"] or stop.get("anchor_at") != (
                            position["premium_anchor_at"]):
                        continue
                    observed = timestamp(stop["bid_at"])
                    if not anchor_at <= observed <= now:
                        continue
                    bid = read_number(stop["observed_bid"], "audited option bid", positive=True)
                except FEED_ERRORS:
                    continue
                if observed <= latest[0]:
                    continue
                latest = (observed, bid)
                raised = raise_runner_stop(position, bid, observed)
                if raised:
                    change = raised
    except OSError:
        pass
    position.update(premium_last_bid_at=latest[0].isoformat(), premium_last_bid=latest[1])
    return change


def manage_live_position(state, bars, spot_reading, bid_reading, now, deadline, opens, cutoff_bid=None):
    position = state["position"]
    if not position:
        return {"action": "NONE"}
    spot = spot_reading[0] if spot_reading else None
    if not position.get("v144_plan"):
        return manage_legacy_position(state, bars, spot, now, deadline, opens)
    cutoff = timestamp(position["opened_at"]).date() < now.date() or now >= deadline
    side = position["side"]
    cursor = timestamp(position["monitored_through"])
    pending_at_start = position.get("pending_interval")
    anchor_at = position.get("premium_anchor_at")
    if bid_reading and anchor_at and bid_reading[1] < timestamp(anchor_at):
        bid_reading = None
    last_bid_at = position.get("premium_last_bid_at")
    if bid_reading and last_bid_at and bid_reading[1] <= timestamp(last_bid_at):
        bid_reading = None
    new_t1 = None
    spot_stop_reanchor = None

    def publish_t1():
        nonlocal new_t1
        if new_t1:
            value, at = new_t1
            event_id(state, "T1", "T1_TRIM_50_PERCENT", position, now,
                     spot=value, observed_at=at.isoformat(),
                     option_quote=event_option_quote(bid_reading, "BID", at))
            new_t1 = None

    def finish(reason, event_spot, **details):
        publish_t1()
        if "option_quote" not in details:
            at = timestamp(details.get("observed_at", now.isoformat()))
            reading = cutoff_bid if reason.startswith("SESSION_EXIT") else bid_reading
            if "PREMIUM_STOP" in reason and (not reading or reading[1] != at):
                reading = None
            details["option_quote"] = event_option_quote(reading, "BID", at)
        outcome = close_position(state, now, reason, spot=event_spot, **details)
        if spot_stop_reanchor is not None:
            outcome["spot_stop_reanchor"] = spot_stop_reanchor
        return outcome

    def anchor(not_before):
        if bid_reading and bid_reading[1] >= not_before and position.get("premium_stop") is None:
            bid, at = bid_reading
            position.update(premium_anchor=bid, premium_anchor_at=at.isoformat(),
                            premium_high=bid, premium_high_at=at.isoformat(),
                            premium_last_bid_at=at.isoformat(), premium_last_bid=bid,
                            premium_stop=round(bid - RUNNER_PREMIUM_RISK, 2))

    def trail():
        stop = position.get("premium_stop")
        if stop is None or bid_reading is None or bid_reading[0] <= stop:
            return None
        bid, at = bid_reading
        position.update(premium_last_bid_at=at.isoformat(), premium_last_bid=bid)
        return raise_runner_stop(position, bid, at)

    def target_hit(value, at):
        nonlocal new_t1
        if position.get("target1_hit"):
            return finish("T2_REACHED", value, observed_at=at.isoformat())
        position.update(target1_hit=True, fraction=0.5, target1_observed_at=at.isoformat())
        position.pop("spot_stop_anchor_due", None)
        new_t1 = value, at
        return None

    def record_proposed_touch(value, at):
        target = position.get("target2")
        if (position.get("target1_hit") and target is not None
                and eligible_target(position, at) is None
                and side * (value - target) >= -TARGET_RADIUS):
            position.setdefault("proposed_t2_touch", {"spot": value, "observed_at": at.isoformat(),
                                                      "target": target})

    def unresolved(pending):
        boundary = timestamp(pending["start"]) + MINUTE
        if pending is pending_at_start and position.get("premium_stop") is not None:
            if (bid_reading and bid_reading[1] >= boundary
                    and bid_reading[0] <= position["premium_stop"]):
                related_spot = spot_reading if spot_reading and spot_reading[1] >= boundary else None
                return finish("LATER_VERIFIED_PREMIUM_STOP", related_spot[0] if related_spot else None,
                              spot_observed_at=related_spot[1].isoformat() if related_spot else None,
                              observed_at=bid_reading[1].isoformat(), pending_interval=pending)
        elif pending is pending_at_start:
            for later in bars:
                if later.start < boundary or later.start + MINUTE > min(now, deadline):
                    continue
                adverse = later.low if side > 0 else later.high
                if side * (adverse - position["stop"]) <= 0:
                    return finish("LATER_VERIFIED_SPOT_STOP", adverse,
                                  observed_at=(later.start + MINUTE).isoformat(),
                                  pending_interval=pending)
            if (spot_reading and boundary <= spot_reading[1] <= deadline
                    and side * (spot - position["stop"]) <= 0):
                return finish("LATER_VERIFIED_SPOT_STOP", spot,
                              observed_at=spot_reading[1].isoformat(), pending_interval=pending)
        if cutoff:
            return finish("SESSION_EXIT_UNRESOLVED_INTERVAL", spot, pending_interval=pending)
        publish_t1()
        return {"action": "UNRESOLVED", **pending, "premium_stop_trail": trail()}

    # Re-read an unresolved minute on subsequent scans. A later spot or bid
    # does not establish the ordering of events inside that earlier minute.
    for bar in bars:
        if bar.start < cursor:
            continue
        if bar.start > cursor:
            break
        end = bar.start + MINUTE
        if end > deadline:
            break
        hit, stopped = observe_spot(bar, position)
        bid_has_stopped = (
            position.get("premium_stop") is not None and bid_reading is not None
            and bid_reading[0] <= position["premium_stop"]
        )
        if bid_has_stopped and bid_reading[1] < bar.start and not position.get("pending_interval"):
            return finish("PREMIUM_STOP", spot, observed_at=bid_reading[1].isoformat())
        observed_bid_stop = bid_has_stopped and bar.start <= bid_reading[1] < end
        if hit is not None and (stopped is not None or observed_bid_stop):
            pending = position.setdefault("pending_interval", {
                "start": bar.start.isoformat(), "reason": "TARGET_AND_STOP_ORDER_UNVERIFIED",
            })
            if observed_bid_stop:
                pending["premium_stop_at"] = bid_reading[1].isoformat()
                pending["premium_stop_quote"] = event_option_quote(bid_reading, "BID")
                if spot_reading and spot_reading[1].replace(second=0, microsecond=0) == bar.start:
                    pending["spot_at_bid"] = spot
            return unresolved(pending)
        if position.get("pending_interval"):
            # A refreshed prior candle can remove an apparent touch. Keep a
            # timestamped bid observation from the original scan across retries.
            pending = position["pending_interval"]
            observed_stop = pending.get("premium_stop_at")
            if observed_stop and hit is not None:
                return unresolved(pending)
            position.pop("pending_interval")
            if observed_stop:
                return finish("PREMIUM_STOP", pending.get("spot_at_bid"), observed_at=observed_stop,
                              option_quote=pending.get("premium_stop_quote"))
        if stopped is not None:
            return finish("SPOT_STOP", stopped, observed_at=end.isoformat())
        if observed_bid_stop:
            return finish("PREMIUM_STOP", spot, observed_at=bid_reading[1].isoformat())
        if hit is not None:
            outcome = target_hit(hit, end)
            if outcome:
                return outcome
        record_proposed_touch(bar.high if side > 0 else bar.low, end)
        due = position.get("spot_stop_anchor_due")
        if due is not None and end == timestamp(due):
            old_stop = position["stop"]
            candidate = round(bar.close - side * INITIAL_SPOT_RISK, 2)
            tightens = side * (candidate - old_stop) > 0
            position.update(stop=candidate if tightens else old_stop,
                            spot_stop_anchor=bar.close, spot_stop_anchor_at=end.isoformat())
            position.pop("spot_stop_anchor_due")
            status = "UNCHANGED"
            if tightens:
                status = "TIGHTENED"
            elif candidate != old_stop:
                status = "MAXIMUM_INITIAL_RISK"
            spot_stop_reanchor = {"previous_stop": old_stop, "candidate_stop": candidate,
                                  "stop": position["stop"], "status": status,
                                  "nifty_close": bar.close, "at": end.isoformat()}
            if tightens:
                alert = event_id(state, "SL_REVISED", "SPOT_SL_TIGHTENED", position, now,
                                 spot=bar.close, observed_at=end.isoformat(),
                                 spot_stop_adjustment=dict(spot_stop_reanchor),
                                 option_quote=event_option_quote(bid_reading, "BID", end))
                spot_stop_reanchor["alert_id"] = alert
        cursor = end
        position["monitored_through"] = end.isoformat()

    if position.get("pending_interval"):
        return unresolved(position["pending_interval"])
    baseline = position.get("target1_observed_at")
    if baseline:
        anchor(timestamp(baseline))
    premium_stop = position.get("premium_stop")
    bid_stop = premium_stop is not None and bid_reading and bid_reading[0] <= premium_stop
    if spot_reading and spot_reading[1] >= timestamp(position["opened_at"]):
        value, at = spot_reading
        if premium_stop is None and side * (value - position["stop"]) <= 0:
            return finish("SPOT_STOP", value, observed_at=at.isoformat())
        target = eligible_target(position, at)
        if target is not None and side * (value - target) >= -TARGET_RADIUS:
            # These are point observations, so compare their actual timestamps.
            if bid_stop and bid_reading[1] < at:
                return finish("PREMIUM_STOP", None, observed_at=bid_reading[1].isoformat())
            if bid_stop and bid_reading[1] == at:
                position["pending_interval"] = {
                    "start": at.replace(second=0, microsecond=0).isoformat(),
                    "premium_stop_at": at.isoformat(), "spot_at_bid": value,
                    "premium_stop_quote": event_option_quote(bid_reading, "BID"),
                    "reason": "TARGET_AND_STOP_ORDER_UNVERIFIED",
                }
                return unresolved(position["pending_interval"])
            outcome = target_hit(value, at)
            if outcome:
                return outcome
            anchor(at)
        record_proposed_touch(value, at)
    if bid_stop:
        return finish("PREMIUM_STOP", spot, observed_at=bid_reading[1].isoformat())
    if cutoff:
        observed = max(deadline, spot_reading[1]) if spot_reading else now
        return finish("SESSION_EXIT", spot, observed_at=observed.isoformat())
    stop_trail = trail()
    publish_t1()
    return {"action": "HOLD", "position_id": position["id"], "fraction": position["fraction"],
            "premium_stop_trail": stop_trail,
            "spot_stop_reanchor": spot_stop_reanchor,
            "spot_stop_anchor_pending": "spot_stop_anchor_due" in position,
            "premium_stop_pending": bool(position.get("target1_hit") and position.get("premium_stop") is None),
            "proposed_t2_touch": position.get("proposed_t2_touch")}


def audit_runner_stop(position, bid_reading):
    """Record the price and timestamp used to judge the active stop."""
    if not position or not position.get("v144_plan") or not position.get("target1_hit"):
        return None
    stop = position.get("premium_stop")
    anchor_at = position.get("premium_anchor_at")
    if bid_reading and anchor_at and bid_reading[1] < timestamp(anchor_at):
        bid_reading = None
    last_bid_at = position.get("premium_last_bid_at")
    if bid_reading and last_bid_at:
        last_at = timestamp(last_bid_at)
        if bid_reading[1] < last_at or (bid_reading[1] == last_at
                                        and bid_reading[0] != position.get("premium_last_bid")):
            bid_reading = None
    if stop is None:
        status = "AWAITING_T1_ANCHOR"
    elif bid_reading is None:
        status = "FRESH_BID_UNAVAILABLE"
    else:
        status = "AT_OR_BELOW_STOP" if bid_reading[0] <= stop else "ABOVE_STOP"
    return {
        "status": status,
        "t1_at": position.get("target1_observed_at"),
        "anchor_at": anchor_at,
        "highest_bid": position.get("premium_high", position.get("premium_anchor")),
        "highest_bid_at": position.get("premium_high_at", anchor_at),
        "active_premium_sl": stop,
        "active_spot_sl": position["stop"] if stop is None else None,
        "observed_bid": bid_reading[0] if bid_reading else None,
        "bid_at": bid_reading[1].isoformat() if bid_reading else None,
    }


# Strike selection and risk management. Prices are per unit.
MIN_RR = 1.05
LEGS = ("CE", "PE")


def dominance(row):
    call, put = (row["oi"][leg] for leg in LEGS)
    return (put - call) / (put + call)


def floors(history, rows, side):
    """Compare today's advantage with the typical prior advantage in this direction."""
    local = median(abs(dominance(r)) for r in rows)
    # Prior dominance on the other side contributes no positive floor.
    return {
        strike: max(0.0, min(side * median(values), local)) if values else 1.0
        for strike, values in history.items()
    }


def writing(rows):
    return {
        leg: [
            r["strike"]
            for r in rows
            if r["change_pct"][leg] > 0
            and r["indicative_premium_flow"].get(leg, {}).get("inference") == "WRITING_BUILDUP"
        ]
        for leg in LEGS
    }


def flow(row, side):
    """Strengthening defense or retreat of opposing OI, net of adverse changes."""
    own, defense = LEGS if side == 1 else LEGS[::-1]
    d = row["change_pct"]
    inferred = row["indicative_premium_flow"]
    # A rising option with rising OI can be buying alongside writing
    # on the other leg. Do not mislabel this as adverse writing.
    if (
        inferred.get(own, {}).get("inference") == "BUYING_BUILDUP"
        and inferred.get(defense, {}).get("inference") == "WRITING_BUILDUP"
        and d[defense] > 0
    ):
        return d[defense] + d[own]
    return d[defense] - d[own]


def itm_indices(size, side):
    atm = size // 2
    return (atm - side, atm - 2 * side)


def assess_oi(rows, side, minimum):
    """Rows are sorted low to high with ATM in the middle. Never substitute ATM."""
    own, defense = LEGS if side == 1 else LEGS[::-1]
    writers = writing(rows)
    result = []
    atm = len(rows) // 2
    for offset, i in enumerate(itm_indices(len(rows), side), start=1):
        r = rows[i]
        k = r["strike"]
        adjacent = [rows[j] for j in {atm, i - 1, i + 1} if 0 <= j < len(rows)]
        supporting = [a["strike"] for a in adjacent if side * dominance(a) > 0 and flow(a, side) > 0]
        # Neighbours corroborate direction. The purchased strike itself
        # must still pass both absolute and relative OI requirements.
        if not supporting and len(adjacent) >= 2:
            recent = [
                a["strike"]
                for a in adjacent
                if a["strike"] in writers[defense]
                and a["indicative_premium_flow"].get(own, {}).get("premium_change", 0) > 0
                and flow(a, side) > 0
            ]
            if len(recent) >= 2:
                supporting = recent
        threshold = minimum[k] if isinstance(minimum, dict) else minimum
        margin = side * dominance(r)
        gap = r["oi"][defense] - r["oi"][own]
        fresh = flow(r, side)
        change = r["indicative_premium_flow"].get(own, {}).get("premium_change", 0)
        failures = []
        if all(writers.values()):
            failures.append("TWO_SIDED_WRITING")
        if writers[own]:
            failures.append("OPPOSING_WRITING")
        if gap <= 0:
            failures.append("NO_ABSOLUTE_OI_ADVANTAGE")
        elif margin < threshold:
            failures.append("BELOW_RELATIVE_OI_FLOOR")
        if fresh <= 0:
            failures.append("OI_DOMINANCE_WEAKENING")
        if not supporting:
            failures.append("NO_NEIGHBOUR_CONFIRMATION")
        if change <= 0:
            failures.append("NO_PREMIUM_EXPANSION")
        result.append(
            dict(
                strike=k,
                offset=offset,
                gap=gap,
                dominance=margin,
                minimum=threshold,
                fresh=fresh,
                neighbours=sorted(supporting),
                premium_change=change,
                failures=failures,
            )
        )
    return result


def price_check(signal, context, minute, spot, expiry_day):
    side = signal["side"]
    if side * (minute.close - minute.open) <= 0:
        return "UNCONFIRMED_LAST_MINUTE"
    if any(side * (value - signal["level"]) <= 0 for value in (minute.close, spot)):
        return "LEVEL_RECLAIMED"
    if "confirmation_level" in signal and side * (spot - signal["confirmation_level"]) <= 0:
        return "REVERSAL_NOT_CONFIRMED"
    structure = context.get("recent_structure", {})
    if structure.get("breakout") == side:
        boundary = structure["high" if side == 1 else "low"]
        if side * (spot - boundary) <= 0:
            return "BREAKOUT_RECLAIMED"
    if side * (spot - signal["invalidation"]) <= 0:
        return "STRUCTURE_INVALID"
    if context["high"] <= context["low"]:
        return "FLAT_BAR"
    if side * (context["close"] - context["open"]) <= 0:
        return "DIRECTION_NOT_CONFIRMED"
    previous = context.get("previous_close")
    if previous is not None and side * (context["close"] - previous) <= 0:
        return "NO_CLOSE_FOLLOW_THROUGH"
    return None


def weakening_wall(row, side):
    """Report barrier pressure only when two OI comparisons corroborate it."""
    own, defense = LEGS if side == 1 else LEGS[::-1]
    # A relative shift can coexist with a growing absolute wall. Compare
    # the actual OI gap as well, using the chain before this scan.
    prior = row.get("prior_oi", {})
    if not prior.get(own) or not prior.get(defense):
        return False
    if row["oi"][own] - row["oi"][defense] >= prior[own] - prior[defense]:
        return False
    for deltas, movement in (
        (row["change_pct"], row["indicative_premium_flow"]),
        (row.get("prior_change_pct", {}), row.get("prior_flow", {})),
    ):
        if (
            movement.get(defense, {}).get("inference") != "WRITING_BUILDUP"
            or movement.get(own, {}).get("premium_change", 0) <= 0
            or deltas.get(defense, 0) <= 0
            or deltas.get(defense, 0) <= deltas.get(own, 0)
        ):
            return False
    return True


def levels(side, spot, context, rows, reference, step):
    """Nearest obstacles first. Never discard a close obstacle to improve RR."""
    role = "RESISTANCE" if side == 1 else "SUPPORT"
    pool = {p: name for p, name in reference}
    for row in rows:
        if side * dominance(row) < 0:
            # Weakening open interest is evidence of pressure on a level.
            # A spot confirmation, below, controls when it clears the route.
            pool.setdefault(row["strike"], "LIVE_OI")
    for test in context.get("defended_intraday", []):
        if test["role"] == role:
            pool[test["level"]] = "DEFENDED_INTRADAY"
    out = []
    for price in sorted(pool, reverse=side < 0):
        if side * (price - spot) <= 0:
            continue
        out.append((price, pool[price]))
    return out


def screen_setup(signal, context, minute, spot, expiry_day, rows, minimum, references, step):
    """One set of gates for historical and current decisions, before quotes."""
    side = signal["side"]
    goals = levels(side, spot, context, rows, references, step)[:2]
    checks = assess_oi(rows, side, minimum)
    reason = price_check(signal, context, minute, spot, expiry_day)
    if reason is None:
        # For opening reversals the signal only becomes actionable beyond
        # the confirmation extreme. Never roll past the first target after that.
        anchor = context["close"]
        if side * (signal.get("confirmation_level", anchor) - anchor) > 0:
            anchor = signal["confirmation_level"]
        original = levels(side, anchor, context, rows, references, step)
        if original and side * (spot - original[0][0]) >= 0:
            goals = original[:2]
            reason = "FIRST_OBJECTIVE_ALREADY_REACHED"
        elif len(goals) < 2:
            reason = "TWO_OBJECTIVES_REQUIRED"
        elif side * (goals[0][0] - spot) < 12 * MIN_RR:
            reason = "OBSTACLE_INSIDE_MINIMUM_REWARD"
        elif all(r["failures"] for r in checks):
            reason = "NO_ELIGIBLE_STRIKE"
    return dict(decision=reason or "AWAITING_QUOTES", objectives=goals, strike_checks=checks)


def expected_move(spot, vix, minutes):
    return spot * vix / 100 * sqrt(max(0, minutes) / (252 * 375))


def risk(
    row,
    side,
    spot,
    targets,
    vix,
    minutes,
    expiry_day,
    bid,
    ask,
    greeks,
    lot,
    fee,
    *,
    spot_pace=0.0,
    adverse_distance=None,
):
    """Estimate net premium reward with observable costs and target-specific time."""
    if not all(
        type(greeks.get(k)) in (float, int) and isfinite(greeks[k])
        for k in ("iv", "delta", "theta", "gamma", "volume")
    ):
        return "MISSING_GREEKS_OR_VOLUME"
    iv = greeks["iv"]
    delta = side * greeks["delta"]
    theta = greeks["theta"]
    gamma = greeks["gamma"]
    volume = greeks["volume"]
    if not (iv > 0 and 0 < delta <= 1 and theta <= 0 and gamma >= 0):
        return "INVALID_GREEKS"

    spread = ask - bid
    if not 0 < bid <= ask or lot <= 0 or volume < lot:
        return "ILLIQUID"
    if row["premium_change"] <= spread:
        return "MOMENTUM_BELOW_SPREAD"

    move = expected_move(spot, vix, minutes)
    d1, d2 = (side * (level - spot) for level in targets)
    row.update(remaining_move=move, target_distance=d2, directional_pace=spot_pace)
    if not 0 < d1 < d2 or minutes < THREE / MINUTE or move <= 0:
        return "INSUFFICIENT_REMAINING_MOVE"

    def time_to_target(distance):
        volatility_time = minutes * (distance / move) ** 2
        pace_time = distance / spot_pace if spot_pace > 0 else float("inf")
        # Use the volatility estimate within its session horizon. When only
        # sustained price progress supports the target, budget theta through exit.
        feasible = min(volatility_time, pace_time) <= minutes
        cost_time = max(THREE / MINUTE, min(volatility_time, minutes))
        return feasible, cost_time

    _, elapsed = time_to_target(d1)
    fits, elapsed2 = time_to_target(d2)
    if not fits:
        return "INSUFFICIENT_REMAINING_MOVE"
    decay = abs(theta) * elapsed / 375
    decay2 = abs(theta) * elapsed2 / 375
    reward = delta * d1 - decay - spread - fee
    reward2 = delta * d2 - decay2 - spread - fee

    # Size protection from the confirmed spot risk and implied noise for one
    # observation interval. Integrate delta until its adverse value reaches
    # zero. Gamma is material on expiry, where linear loss would overstate it.
    noise = expected_move(spot, max(iv, vix), THREE / MINUTE)
    shock = min(noise, max(0.0, adverse_distance)) if adverse_distance is not None else noise
    distance = min(shock, delta / gamma) if gamma > 0 else shock
    premium_risk = (delta - gamma * distance / 2) * distance
    interval_decay = abs(theta) * (THREE / MINUTE) / 375
    width = round(min(15.0, max(12.0, premium_risk + interval_decay + spread)), 2)
    rr = reward / (width + fee)
    row.update(
        iv=iv,
        delta=delta,
        gamma=gamma,
        expiry_day=expiry_day,
        volume=volume,
        bid=bid,
        ask=ask,
        spread=spread,
        theta_cost=decay,
        theta_cost_t2=decay2,
        minutes_t1=elapsed,
        minutes_t2=elapsed2,
        reward_t2=reward2,
        trail=width,
        reward=reward,
        rr=rr,
    )
    if bid <= width:
        return "PREMIUM_BELOW_RISK"
    if rr < MIN_RR or reward2 <= reward:
        return "NET_RR_OR_T2_DECAY"
    return None


def rank(rows):
    """Rank qualified strikes by OI support first, then by entry quality."""
    return max(
        (r for r in rows if not r["failures"]),
        key=lambda r: (
            r["gap"],
            r["dominance"],
            r["fresh"],
            r["rr"],
            r["premium_change"] / r["ask"],
            -r["spread"] / r["ask"],
            r["volume"],
            r["delta"],
            -r["offset"],
        ),
        default=None,
    )


def protection(p, spot, premium):
    """Stop priority on simultaneous closes. Caller persists and emits alerts."""
    if premium is not None:
        p["peak"] = max(p["peak"], premium)
        p["premium_stop"] = max(p["premium_stop"], round(p["peak"] - p["trail"], 2))
        if premium <= p["premium_stop"]:
            return "PREMIUM_STOP"
    if spot is not None:
        side = p["side"]
        if side * (spot - p["stop"]) <= 0:
            return "STRUCTURAL_STOP"
        if side * (spot - p["target2"]) >= 0:
            return "T2_REACHED"
        if not p["target1_hit"] and side * (spot - p["target"]) >= 0:
            return "T1"
    return "HOLD" if spot is not None and premium is not None else "DATA_GAP"


def manage_closes(state, bars, option_bars, through, now, deadline):
    p = state["position"]
    if now >= deadline or timestamp(p["opened_at"]).date() < now.date():
        return close_position(state, now, "SESSION_EXIT")
    seen = timestamp(p["monitored_through"])
    spot_by_time = {b.start + MINUTE: b.close for b in bars}
    premium_by_time = {b.start + MINUTE: b.close for b in option_bars if b.volume > 0}
    changes = []
    while seen + THREE <= through:
        at = seen + THREE
        spot, premium = spot_by_time.get(at), premium_by_time.get(at)
        previous = p["premium_stop"]
        updated = p.copy()
        outcome = protection(updated, spot, premium)
        info = dict(
            spot=spot,
            observed_at=at.isoformat(),
            option_quote=(
                {"price": premium, "side": "CLOSE", "at": at.isoformat()} if premium else None
            ),
        )
        if outcome == "DATA_GAP":
            # Do not advance over missing history or infer a fill. Still protect
            # against a current stop or spot T2 if an earlier close is missing.
            current = spot_by_time.get(through)
            last = premium_by_time.get(through)
            decision = protection(p.copy(), current, last)
            if decision in ("PREMIUM_STOP", "STRUCTURAL_STOP", "T2_REACHED"):
                return close_position(
                    state,
                    now,
                    decision,
                    spot=current,
                    observed_at=through.isoformat(),
                    pending_interval={"start": at.isoformat()},
                    option_quote=(
                        {"price": last, "side": "CLOSE", "at": through.isoformat()} if last else None
                    ),
                )
            return {
                "action": "DATA_GAP",
                "missing_at": at.isoformat(),
                "spot_missing": spot is None,
                "premium_missing": premium is None,
            }
        p.update(updated)
        p["monitored_through"] = at.isoformat()
        if outcome == "T1":
            p.update(target1_hit=True, fraction=0.5, target2_active_at=at.isoformat())
            changes.append(event_id(state, "T1", "FIRST_OBJECTIVE", p, now, **info))
        elif outcome != "HOLD":
            return close_position(state, now, outcome, **info)
        elif p["premium_stop"] > previous and at == through:
            changes.append(
                event_id(state, "SL_REVISED", "CLOSE_TRAIL", p, now, revision=at.isoformat(), **info)
            )
        seen = at
    return dict(
        action="HOLD",
        fraction=p["fraction"],
        stop=p["premium_stop"],
        alerts=changes,
        observed_at=seen.isoformat(),
        spot=spot_by_time.get(seen),
        premium=premium_by_time.get(seen),
    )


def oi_floors(samples, rows, through, source, expiry):
    """Use this session and the same expiry, provider and strike. No later observations."""
    history = {r["strike"]: [] for r in rows}
    for sample in samples:
        if sample["expiry"] != expiry or sample.get("source", "UPSTOX") != source:
            continue
        at = timestamp(sample["received_at"])
        if at.date() != through.date() or at >= through:
            continue
        for k, values in history.items():
            c, p = (sample["legs"].get(f"{k:.1f}:{leg}", [None, 0])[1] for leg in LEGS)
            if min(c, p) > 0:
                values.append((p - c) / (c + p))
    return {leg: floors(history, rows, side) for leg, side in zip(LEGS, (1, -1))}


def window_evidence(samples, through, expiry, sample, previous, window, changes):
    source = sample["source"]
    older = chain_at(samples, through - 2 * THREE, expiry, source)
    earlier = compare_chain(previous, older, window)
    rows = [strike_oi_evidence(k, sample, previous, changes, earlier) for k in window]
    if older:
        for row in rows:
            prior = strike_oi_evidence(row["strike"], previous, older, earlier, {})
            row["prior_flow"] = prior["indicative_premium_flow"]
            row["prior_oi"] = prior["oi"]
    return rows


# Store only parsed market data in the existing daily audit. Keep the
# rolling OI cache small and never record raw HTTP responses or credentials.
CHAIN_FIELDS = (
    "instrument_key", "strike", "side", "oi", "ltp", "bid", "ask",
    "volume", "iv", "delta", "gamma", "theta",
)


def chain_record(sample, contracts):
    if not sample:
        return None
    lots = {c["instrument_key"]: c["lot_size"] for c in contracts}
    return {
        "source": sample["source"],
        "received_at": sample["received_at"],
        "expiry": sample["expiry"],
        "columns": [*CHAIN_FIELDS, "lot_size"],
        "rows": [
            [*(row.get(field) for field in CHAIN_FIELDS), lots.get(row["instrument_key"])]
            for row in sample["quotes"].values()
        ],
    }


def recorded_quote(quote):
    if not quote:
        return None
    return {k: quote[k] for k in ("timestamp", "last_price", "bid", "ask") if k in quote}


def comparison_quotes(api, contracts, spot, through, expires, clock):
    """Independent snapshot for replay. It never supplies a live entry quote."""
    at = clock()
    if at >= expires:
        return None
    index = quote_value(spot, "last_price", through, at)
    if not index:
        return None
    window = option_window(grid_for(contracts), index[0])
    if len(window) != OI_WINDOW_SIZE:
        return None
    strikes_by_leg = {
        leg: {window[i] for i in itm_indices(len(window), side)}
        for leg, side in (("CE", 1), ("PE", -1))
    }
    keys = [
        c["instrument_key"]
        for c in contracts
        if c["strike_price"] in strikes_by_leg.get(c["instrument_type"], ())
    ]
    if not keys:
        return None
    request = [INDEX, *keys]
    try:
        raw = api.audit_quotes(request)
        quotes = {k: recorded_quote(raw.get(k)) for k in request}
    except FEED_ERRORS as exc:
        return {"requested_at": at.isoformat(), "error": str(exc)}
    received = clock()
    return {
        "requested_at": at.isoformat(),
        "received_at": received.isoformat(),
        "within_slot": received < expires,
        "quotes": quotes,
    }


def scan_record(through, bars, option_bars, position, sample, contracts, spot, vix):
    """Preserve the inputs available at decision time, including skipped scans."""
    record = {
        "through": through.isoformat(),
        "spot": recorded_quote(spot),
        "india_vix": recorded_quote(vix),
        "chain": chain_record(sample, contracts),
        "spot_minutes": [serialize_bar(b) for b in bars if b.start + MINUTE <= through],
        "position_before": position,
    }
    if position and position.get("strategy") == 147:
        seen = timestamp(position["monitored_through"])
        record["position_closes"] = [
            {"at": (b.start + MINUTE).isoformat(), "close": b.close, "volume": b.volume}
            for b in option_bars if seen < b.start + MINUTE <= through
        ]
    return record


def entry_scan(
    state,
    bars,
    opens,
    through,
    deadline,
    contracts,
    expiry,
    sample,
    spot_quote,
    vix_quote,
    get_quotes,
    clock,
    management,
):
    now = clock()
    result = {
        "expected_through": through.isoformat(),
        "entry_checked_at": now.isoformat(),
        "position_action": management,
        "selected_expiry": expiry,
        "setup_checks": [],
    }

    def skip(reason):
        if management["action"] == "EXIT":
            return dict(result, decision="POSITION_CLOSED", next_setup_decision=reason)
        return dict(result, decision=reason)

    if state["position"]:
        return skip(
            "POSITION_EVENT_UNRESOLVED" if management["action"] == "DATA_GAP" else "POSITION_OPEN"
        )
    cutoff = min(deadline, day_time(now, 15, 0))
    if now >= cutoff:
        return skip("ENTRY_CUTOFF")
    if management["action"] == "EXIT" and (
        management.get("pending_interval") or management.get("observed_at") != through.isoformat()
    ):
        return skip("EXIT_RECONCILIATION")
    if management["action"] == "EXIT":
        state["last_exit_slot"] = through.isoformat()
    elif state.get("last_exit_slot") == through.isoformat():
        return skip("EXIT_ALREADY_PROCESSED")
    if state.get("last_entry_slot", "") >= through.isoformat():
        return skip("DUPLICATE_ENTRY_SLOT")
    if through <= opens:
        return skip("COLLECTING_OPENING_BASELINE")
    if not minutes_for(through) <= {b.start for b in bars}:
        return skip("INCOMPLETE_SPOT_BAR")
    if not expiry or not contracts:
        return skip("NO_LISTED_NIFTY_EXPIRY")
    mapping = state["map"]
    if (
        not mapping
        or mapping["expiry"] != expiry
        or not mapping["levels"]
        or mapping["session"] >= now.date().isoformat()
    ):
        return skip("OPENING_MAP_UNAVAILABLE")
    live = quote_value(spot_quote, "last_price", through, now)
    vix = quote_value(vix_quote, "last_price", through, now)
    if not live or not vix or now >= through + THREE:
        return skip("STALE_SPOT_OR_VIX")
    spot = live[0]
    result["spot"] = spot
    grid = grid_for(contracts)
    window = option_window(grid, spot)
    step = mapping["strike_step"]
    if len(window) != OI_WINDOW_SIZE or any(b - a != step for a, b in zip(window, window[1:])):
        return skip("INCOMPLETE_STRIKE_GRID")
    if (
        not sample
        or sample["expiry"] != expiry
        or not snapshot_in_slot(sample, through)
        or timestamp(sample["received_at"]) > now
    ):
        return skip("MISSING_CHAIN")
    source = sample["source"]
    previous = chain_at(state["samples"], through - THREE, expiry, source)
    changes = compare_chain(sample, previous, window)
    if any(len(changes.get(k, {})) != 2 for k in window):
        return skip("NO_COMPARABLE_CHAIN")
    for k in window:
        for leg in LEGS:
            key = f"{k:.1f}:{leg}"
            if sample["legs"][key][1] <= 0 or not all(
                s.get("premiums", {}).get(key) for s in (previous, sample)
            ):
                return skip("INCOMPLETE_PREMIUM_OR_OI")
    rows = window_evidence(state["samples"], through, expiry, sample, previous, window, changes)
    expiry_day = expiry == now.date().isoformat()
    minimum_by_leg = oi_floors(state["samples"], rows, through, source, expiry)
    result["oi_update"] = {
        "source": source,
        "window": rows,
        "writing": writing(rows),
        "barrier_pressure": {
            leg: [row["strike"] for row in rows if side * dominance(row) < 0 and weakening_wall(row, side)]
            for leg, side in (("CE", 1), ("PE", -1))
        },
        "minimum_by_leg": minimum_by_leg,
        "baseline_at": previous["received_at"],
    }
    closed = [b for b in bars if b.start < through]
    context, _ = price_event(closed, opens, through, mapping)
    result["market"] = context
    if (
        context.get("through") != through.isoformat()
        or context.get("conflicting_level_events")
        or context.get("regime") == "DATA_GAP"
    ):
        return skip("CONFLICT_OR_DATA_GAP")
    signals = context.get("price_candidates", [])
    if not signals:
        if context.get("regime") == "SIDEWAYS":
            return skip("SIDEWAYS_INSIDE_RANGE")
        return skip("WATCHING_LEVELS")
    references = [(level.price, level.label) for level in market_levels(mapping)]
    references.append((mapping["prior"][4], "PRIOR_CLOSE"))
    qualified = []
    last = state.get("last_strategy_exit")
    for signal in signals:
        side = signal["side"]
        ev = dict(signal=signal)
        result["setup_checks"].append(ev)
        exited = state.get("direction_exits", {}).get(str(side))
        if last and (
            exited
            and timestamp(signal["structure_at"]) <= timestamp(exited)
            or management["action"] == "EXIT"
            and (last["side"] == side or signal["kind"] not in REVERSAL_KINDS)
        ):
            ev["decision"] = "FRESH_STRUCTURE_REQUIRED"
            continue
        minimum = minimum_by_leg["CE" if side == 1 else "PE"]
        ev.update(
            screen_setup(signal, context, closed[-1], spot, expiry_day, rows, minimum, references, step)
        )
        if ev["decision"] == "AWAITING_QUOTES":
            qualified.append(ev)
    if not qualified:
        return skip(result["setup_checks"][0]["decision"])
    if len({ev["signal"]["side"] for ev in qualified}) > 1:
        return skip("CONFLICTING_DIRECTIONS")
    ev = qualified[0]
    for other in qualified[1:]:
        other["decision"] = "LOWER_PRIORITY_SAME_DIRECTION"
    signal = ev["signal"]
    side = signal["side"]
    movements = [
        *context.get("recent_structure", {}).get("close_changes", ()),
        context["close"] - context["open"],
    ]
    # Credit directional pace only when the existing continuation window
    # confirms sustained progress. Use its slowest move, not the breakout spike.
    pace = (
        max(0.0, min(side * change for change in movements)) / (THREE / MINUTE)
        if len(movements) == 3 and signal["kind"] == "CONTINUATION"
        else 0.0
    )
    kind = "CE" if side == 1 else "PE"
    goals = [k for k, _ in ev["objectives"]]
    checks = ev["strike_checks"]
    listed = {
        c["instrument_key"]: c
        for c in contracts
        if c["expiry"] == expiry and c["instrument_type"] == kind
    }
    keys = []
    for r in checks:
        if r["failures"]:
            continue
        name = f"{r['strike']:.1f}:{kind}"
        key = sample["legs"][name][0]
        if key not in listed or listed[key]["strike_price"] != r["strike"]:
            r["failures"].append("CONTRACT_MISMATCH")
            continue
        r.update(key=key, name=name)
        keys.append(key)
    if not keys:
        ev["decision"] = "NO_ELIGIBLE_STRIKE"
        return skip(ev["decision"])
    try:
        quotes = get_quotes(keys + [INDEX])
    except FEED_ERRORS as exc:
        result["decision_error"] = str(exc)
        result["quote_check"] = {"missing": [INDEX, *keys]}
        return skip("QUOTE_UNAVAILABLE")
    now = clock()
    result["quote_check"] = {
        "at": now.isoformat(),
        "quotes": {key: recorded_quote(quotes.get(key)) for key in [INDEX, *keys]},
    }
    fresh = quote_value(quotes.get(INDEX), "last_price", through, now)
    if now >= min(cutoff, through + THREE) or (
        not fresh
        or fresh[1] < live[1]
        or option_window(grid, fresh[0]) != window
        or price_check(signal, context, closed[-1], fresh[0], expiry_day)
        or levels(side, fresh[0], context, rows, references, step)[:2] != ev["objectives"]
        or any(
            min(spot, fresh[0]) <= price <= max(spot, fresh[0]) and price != spot
            for price, _ in references
        )
    ):
        return skip("ENTRY_MOVED_OR_EXPIRED")
    try:
        fee = read_number(os.getenv("ROUND_TRIP_POINTS", "0.75"), "cost allowance", nonnegative=True)
    except DataError:
        return skip("INVALID_COST_ALLOWANCE")
    result["round_trip_points"] = fee
    for r in checks:
        if r["failures"]:
            continue
        key = r["key"]
        bid, ask = (quote_value(quotes.get(key), field, through, now) for field in ("bid", "ask"))
        if (
            not bid
            or not ask
            or now - bid[1] > MINUTE
            or now - fresh[1] > MINUTE
            or now - vix[1] > MINUTE
            or now - timestamp(sample["received_at"]) > MINUTE
        ):
            r["failures"].append("STALE_QUOTE")
            continue
        if bid[0] <= previous["premiums"][r["name"]] or ask[0] < sample["premiums"][r["name"]]:
            r["failures"].append("PREMIUM_REVERSED")
            continue
        # Retain the inputs that determined acceptance or rejection, so a
        # recorded risk decision can be reproduced without a live data call.
        quote = sample["quotes"][r["name"]]
        inputs = dict(
            side=side,
            spot=fresh[0],
            targets=goals,
            vix=vix[0],
            minutes=(deadline - now) / MINUTE,
            expiry_day=expiry_day,
            bid=bid[0],
            ask=ask[0],
            greeks={field: quote.get(field) for field in ("iv", "delta", "gamma", "theta", "volume")},
            lot=listed[key]["lot_size"],
            fee=fee,
            spot_pace=pace,
            adverse_distance=side * (fresh[0] - signal["invalidation"]),
        )
        r.update(risk_inputs=inputs, quote_at=bid[1].isoformat(), spot_at=fresh[1].isoformat())
        error = risk(r, **inputs)
        if error:
            r["failures"].append(error)
    best = rank(checks)
    if not best:
        ev["decision"] = (
            "INCOMPLETE_ENTRY_FEED"
            if any(
                reason in {"STALE_QUOTE", "MISSING_GREEKS_OR_VOLUME", "INVALID_GREEKS"}
                for r in checks
                for reason in r["failures"]
            )
            else "NO_ELIGIBLE_STRIKE"
        )
        return skip(ev["decision"])
    ev["decision"] = "SELECTED"
    p = dict(
        listed[best["key"]],
        strategy=147,
        id=signal["id"],
        side=side,
        scenario=signal["scenario"],
        level=signal["level"],
        opened_at=now.isoformat(),
        monitored_through=through.isoformat(),
        strike=best["strike"],
        entry_spot=fresh[0],
        entry_ask=best["ask"],
        stop=signal["invalidation"],
        premium_stop=round(best["ask"] - best["trail"], 2),
        peak=best["ask"],
        trail=best["trail"],
        target=goals[0],
        target2=goals[1],
        target1_hit=False,
        fraction=1.0,
        reward_risk=best["rr"],
        vix=vix[0],
        iv=best["iv"],
        remaining_move=best["remaining_move"],
    )
    state.update(position=p, last_entry_slot=through.isoformat())
    identity = event_id(state, "ENTRY", signal["kind"], p, now)
    return dict(result, decision="ENTRY", alert_id=identity, selected_position=p)


def _run_market(
    state: dict,
    api: MarketData,
    preopen: bool,
    clock: Callable = lambda: datetime.now(IST),
) -> dict:
    started = clock()
    today = started.date()
    roll_state(state, today)
    position = state["position"]
    if (
        not preopen
        and position
        and (timestamp(position["opened_at"]).date() < today or started >= day_time(started, 15, 15))
    ):
        if position.get("strategy") == 147:
            return {
                "decision": "POSITION_CLOSED",
                "position_action": close_position(state, started, "SESSION_EXIT"),
            }
        expiry_close = day_time(started, 15, 15)
        try:
            quote_row = api.quotes([INDEX]).get(INDEX)
            reading = quote_value(
                quote_row, "last_price", started.replace(second=0, microsecond=0), clock()
            )
        except FEED_ERRORS:
            reading = None
        # Process completed final-session minutes before the cutoff exit.
        bars = []
        if timestamp(position["opened_at"]).date() == today:
            opens_at = day_time(started, 9, 15)
            try:
                bars = update_prices(state, api, opens_at, expiry_close, expiry_close, clock, {})
            except FEED_ERRORS:
                bars = parse_candles(state["minutes"], clock())
        else:
            opens_at = day_time(started, 9, 15)
        bid_reading = cutoff_bid = None
        if timestamp(position["opened_at"]).date() == today:
            try:
                key = position["instrument_key"]
                observed = quote_value(api.quotes([key]).get(key), "bid", expiry_close - THREE, clock())
                if observed:
                    if observed[1] <= expiry_close:
                        bid_reading = observed
                    else:
                        cutoff_bid = observed
            except FEED_ERRORS:
                pass
        action = manage_live_position(
            state, bars, reading, bid_reading, clock(), expiry_close, opens_at, cutoff_bid=cutoff_bid
        )
        result = {"decision": "POSITION_CLOSED", "position_action": action}
        runner_stop = audit_runner_stop(position, bid_reading)
        if runner_stop is not None:
            result["runner_stop"] = runner_stop
        return result
    errors = {}
    try:
        bounds = api.bounds(today)
    except FEED_ERRORS as exc:
        if not state["session"]:
            raise
        bounds = tuple(timestamp(value) for value in state["session"])
        errors["calendar"] = str(exc)
    if not bounds:
        if position and not preopen:
            raise ProviderError("ACTIVE_POSITION_WITHOUT_VERIFIED_EXCHANGE_SESSION")
        return {"decision": "NO_EXCHANGE_SESSION"}
    opens, closes = bounds
    state["session"] = [opens.isoformat(), closes.isoformat()]
    deadline = min(day_time(started, 15, 15), closes)
    if started >= deadline or (not preopen and started < opens - 25 * MINUTE):
        if position and not preopen:
            return {
                "decision": "POSITION_CLOSED",
                "position_action": close_position(state, started, "SESSION_EXIT"),
            }
        return {"decision": "OUTSIDE_SCAN_WINDOW"}
    try:
        expiry, contracts = api.contracts(today)
    except FEED_ERRORS as exc:
        expiry, contracts = None, []
        errors["contracts"] = str(exc)
    cached_map = state["map"]
    map_missing = not cached_map or cached_map["expiry"] != expiry or not cached_map["levels"]
    refresh_map = bool(
        expiry
        and map_missing
        and (
            preopen
            or not state["map_attempt"]
            or started - timestamp(state["map_attempt"]) >= 15 * MINUTE
        )
    )
    if refresh_map:
        state["map_attempt"] = started.isoformat()
    if state["map"] and expiry and state["map"]["expiry"] != expiry:
        state["map"] = None

    def load_map():
        try:
            return api.prior_map(today, expiry, contracts), None
        except FEED_ERRORS as exc:
            return None, str(exc)

    def store_map(mapping, error):
        if error:
            errors["opening_map"] = error
        elif mapping:
            state["map"] = mapping

    if preopen or started < opens:
        if not expiry and "contracts" not in errors:
            return {"decision": "NO_LISTED_NIFTY_EXPIRY", "selected_expiry": None, "errors": errors}
        if refresh_map:
            store_map(*load_map())
        ready = state["map"] and state["map"]["levels"]
        return {
            "decision": "OPENING_MAP_SAVED" if ready else "OPENING_MAP_UNAVAILABLE",
            "selected_expiry": expiry,
            "opening_map": state["map"],
            "errors": errors,
        }

    through = decision_close(opens, started)

    def chain_snapshot():
        chain = api.chain(expiry, contracts)
        return oi_sample(chain, expiry, clock(), api.source)

    decision_map = state["map"]
    sample = None
    with ThreadPoolExecutor(max_workers=2) as pool:
        map_future = pool.submit(load_map) if refresh_map else None
        future = pool.submit(chain_snapshot) if expiry else None
        bars = update_prices(state, api, opens, closes, through, clock, errors)
        try:
            index_quotes = api.quotes([INDEX, INDIA_VIX])
            spot_quote = index_quotes.get(INDEX)
            vix_quote = index_quotes.get(INDIA_VIX)
        except FEED_ERRORS as exc:
            vix_quote = None
            errors["index_context_quote"] = str(exc)
            try:
                spot_quote = api.quotes([INDEX]).get(INDEX)
            except FEED_ERRORS as spot_error:
                spot_quote = None
                errors["index_quote"] = str(spot_error)
        if future:
            try:
                sample = future.result()
            except FEED_ERRORS as exc:
                errors["upstox_oi"] = str(exc)
        position_before = position.copy() if position else None
        option_bars = []
        management = {"action": "NONE"}
        if position:
            key = position["instrument_key"]
            if position.get("strategy") == 147:
                try:
                    option_bars = parse_candles(api.candles(key), clock())
                except FEED_ERRORS as exc:
                    errors["option_candles"] = str(exc)
                    option_bars = []
                management = manage_closes(state, bars, option_bars, through, clock(), deadline)
            else:
                try:
                    bid = quote_value(api.quotes([key]).get(key), "bid", through, clock())
                except FEED_ERRORS:
                    bid = None
                management = manage_live_position(
                    state,
                    bars,
                    quote_value(spot_quote, "last_price", through, clock()),
                    bid,
                    clock(),
                    deadline,
                    opens,
                )
        entry_history = {
            key: copy.deepcopy(state[key])
            for key in ("last_strategy_exit", "direction_exits", "last_exit_slot", "last_entry_slot")
            if key in state
        }
        if position and position.get("strategy") != 147:
            result = {
                "decision": "POSITION_OPEN" if state["position"] else "POSITION_CLOSED",
                "position_action": management,
            }
        else:
            result = entry_scan(
                state,
                bars,
                opens,
                through,
                deadline,
                contracts,
                expiry,
                sample,
                spot_quote,
                vix_quote,
                api.quotes,
                clock,
                management,
            )
        result["replay"] = scan_record(
            through, bars, option_bars, position_before, sample, contracts, spot_quote, vix_quote
        )
        result["replay"].update(
            opens=opens.isoformat(),
            deadline=deadline.isoformat(),
            opening_map=decision_map,
            entry_history=entry_history,
        )
        if (
            sample
            and (not position_before or management["action"] == "EXIT")
            and through > opens
            and hasattr(api, "audit_quotes")
        ):
            capture = comparison_quotes(
                api,
                contracts,
                spot_quote,
                through,
                min(deadline, through + THREE, day_time(started, 15, 0)),
                clock,
            )
            if capture is not None:
                result["replay"]["comparison_quotes"] = capture
        if sample and snapshot_in_slot(sample, through):
            remember_chain(state, sample)
        if map_future:
            store_map(*map_future.result())
            result["map_recovered_for_next_scan"] = state["map"] is not decision_map
    if state["position"] and clock() >= deadline:
        result.update(
            decision="POSITION_CLOSED", position_action=close_position(state, clock(), "SESSION_EXIT")
        )
    result["selected_expiry"] = expiry
    result["chain_received_at"] = sample["received_at"] if sample else None
    if result["decision"] == "NO_LISTED_NIFTY_EXPIRY" and "contracts" in errors:
        result["decision"] = "CONTRACTS_UNAVAILABLE"
    vix = quote_value(vix_quote, "last_price", through, clock())
    result["india_vix"] = {"value": vix[0], "at": vix[1].isoformat()} if vix else None
    result["map_session"] = decision_map["session"] if decision_map else None
    result["map_status"] = (
        "UNAVAILABLE"
        if not decision_map or not decision_map["levels"]
        else "PARTIAL"
        if decision_map["missing"]
        else "READY"
    )
    result["errors"] = errors
    return result


class LicensedNSE(MarketData):
    """Operator-provided licensed NSE gateway with Upstox-compatible payloads."""

    source = "NSE_LICENSED"

    def __init__(self, endpoint, token):
        from urllib.parse import urlsplit

        url = urlsplit(endpoint)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username
            or url.query
            or url.fragment
            or url.hostname.endswith("nseindia.com")
        ):
            raise ProviderError("INVALID_LICENSED_GATEWAY")
        self.endpoint = endpoint.rstrip("/")
        super().__init__(token)


def run_market(state, api, preopen, clock=lambda: datetime.now(IST), backup=None):
    # Stage mutations per provider. Never publish two sets of alerts on failover.
    primary = copy.deepcopy(state)
    try:
        result = _run_market(primary, api, preopen, clock)
    except FEED_ERRORS as exc:
        if not backup:
            raise
        result = {"decision": "PRIMARY_UNAVAILABLE", "errors": {"primary": str(exc)}}
    result["provider"] = api.source
    retry = result["decision"] in {
        "PRIMARY_UNAVAILABLE",
        "CONTRACTS_UNAVAILABLE",
        "MISSING_CHAIN",
        "STALE_SPOT_OR_VIX",
        "OPENING_MAP_UNAVAILABLE",
        "INCOMPLETE_PREMIUM_OR_OI",
        "POSITION_EVENT_UNRESOLVED",
        "INCOMPLETE_SPOT_BAR",
        "QUOTE_UNAVAILABLE",
        "NO_LISTED_NIFTY_EXPIRY",
        "NO_COMPARABLE_CHAIN",
        "INCOMPLETE_STRIKE_GRID",
    }
    retry = retry or result["decision"] == "INCOMPLETE_ENTRY_FEED"
    if retry and backup and result.get("position_action", {}).get("action") != "EXIT":
        alternate = copy.deepcopy(state)
        try:
            other = _run_market(alternate, backup, preopen, clock)
        except FEED_ERRORS as exc:
            result.setdefault("errors", {})["backup"] = str(exc)
        else:
            if other["decision"] not in (
                "NO_EXCHANGE_SESSION",
                "OUTSIDE_SCAN_WINDOW",
                "MISSING_CHAIN",
                "NO_LISTED_NIFTY_EXPIRY",
                "CONTRACTS_UNAVAILABLE",
                "STALE_SPOT_OR_VIX",
                "INCOMPLETE_SPOT_BAR",
                "INCOMPLETE_PREMIUM_OR_OI",
                "INCOMPLETE_STRIKE_GRID",
            ) and (
                not state["position"]
                or other.get("position_action", {}).get("action") in ("HOLD", "EXIT")
            ):
                for sample in primary["samples"][-1:]:
                    if sample["received_at"].startswith(alternate["day"]):
                        remember_chain(alternate, sample)
                other.update(provider=backup.source, primary_failure=result["decision"])
                if "replay" in result:
                    other["primary_attempt"] = {
                        "replay": result["replay"],
                        "quote_check": result.get("quote_check"),
                    }
                primary, result = alternate, other
    if result["decision"] == "PRIMARY_UNAVAILABLE":
        raise ProviderError("ALL_PROVIDERS_UNAVAILABLE")
    # Keep an independent baseline for one-run provider failures. The gateway
    # must supply the same listed keys but OI deltas never cross providers.
    if (
        backup
        and not preopen
        and result["provider"] == api.source
        and not retry
        and result.get("chain_received_at")
    ):
        try:
            at = timestamp(result["chain_received_at"])
            expiry, contracts = backup.contracts(at.date())
            if expiry and expiry == result.get("selected_expiry"):
                standby = oi_sample(backup.chain(expiry, contracts), expiry, clock(), backup.source)
                if snapshot_in_slot(standby, decision_close(timestamp(primary["session"][0]), at)):
                    remember_chain(primary, standby)
                    result["standby_chain"] = chain_record(standby, contracts)
        except FEED_ERRORS as exc:
            result.setdefault("errors", {})["standby"] = str(exc)
    state.clear()
    state.update(primary)
    return result


def remember_chain(state, sample):
    all_samples = state["samples"]
    source = sample.get("source", "UPSTOX")
    all_samples[:] = [
        row
        for row in all_samples
        if (row.get("source", "UPSTOX"), row["received_at"]) != (source, sample["received_at"])
    ]
    # Full chain fields are persisted once per scan in the audit, outside
    # the rolling cache copied into memory for each provider.
    all_samples.append({key: value for key, value in sample.items() if key != "quotes"})


def save(path: Path, state: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".v145-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(state, stream, allow_nan=False, sort_keys=True, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def load(path: Path, today: date) -> dict:
    if not path.exists():
        for predecessor in (144, 143):
            previous = path.with_name(path.name.replace("v145", f"v{predecessor}"))
            if previous == path or not previous.exists():
                continue
            with previous.open(encoding="utf-8") as stream:
                state = json.load(stream)
            fields = set(new_state(today)) - {"setup_watches"}
            if predecessor == 143:
                fields -= {"last_v144_setup", "last_v144_exit"}
            if (
                not isinstance(state, dict)
                or state.get("version") != f"{predecessor}.0.0"
                or not fields <= state.keys()
            ):
                raise ScannerError(f"INVALID_V{predecessor}_HANDOFF_STATE")
            state["version"] = STATE_VERSION
            state.setdefault("last_v144_setup", None)
            state.setdefault("last_v144_exit", None)
            state.setdefault("setup_watches", {})
            return state
        return new_state(today)
    with path.open(encoding="utf-8") as stream:
        state = json.load(stream)
    if (
        not isinstance(state, dict)
        or state.get("version") != STATE_VERSION
        or not (new_state(today).keys() - {"setup_watches"} <= state.keys())
        or not isinstance(state.get("setup_watches", {}), dict)
    ):
        raise ScannerError("INVALID_V145_STATE")
    state.setdefault("setup_watches", {})
    return state


def claim(state: dict, token: str, now: datetime):
    for item in state["outbox"]:
        if item["status"] not in ("PENDING", "CLAIMED") or item.get("attempted_at"):
            continue
        if item["kind"] == "ENTRY":
            current = state["position"]
            if (
                not current
                or current["id"] != item["position"]["id"]
                or now >= day_time(now, 15, 0)
                or now - timestamp(item["created_at"]) > THREE
            ):
                item["status"] = "EXPIRED"
                continue
        item.update(status="CLAIMED", claim=token)


def format_alert(item):
    position = item["position"]
    contract = f"{position['strike']:g} {position['instrument_type']}"
    event_at = timestamp(item.get("observed_at", item["created_at"]))
    reason = item["reason"]
    kind = item["kind"]
    if reason in {"T2_REACHED", "SECOND_OBJECTIVE"}:
        kind = "T2"
    elif reason in {
        "PREMIUM_STOP",
        "SPOT_STOP",
        "STRUCTURAL_STOP",
        "LATER_VERIFIED_SPOT_STOP",
        "LATER_VERIFIED_PREMIUM_STOP",
    }:
        kind = "SL"
    heading, price_label = {
        "ENTRY": ("ENTRY", "Strike Price"),
        "T1": ("Target T1", "Strike Price at T1"),
        "T2": ("Target T2", "Strike Price at T2"),
        "T2_REVISED": ("T2 Revised", "Strike Price at Revision"),
        "SL_REVISED": ("SL Revised", "Strike Price at Revision"),
        "SL": ("SL HIT", "Strike Price at SL"),
        "EXIT": ("EXIT", "Strike Price at Exit"),
    }[kind]
    quote = item.get("option_quote") or {}
    premium = quote.get("price")
    quote_at = quote.get("at")
    if premium is None and kind == "ENTRY":
        premium = position.get("entry_ask")
    if not quote and kind == "T1" and "option_quote" not in item:
        premium = position.get("premium_anchor")
        quote_at = position.get("premium_anchor_at")

    def level(value):
        return f"{value:,.2f}" if value is not None else "Unavailable"

    spot = position["entry_spot"] if kind == "ENTRY" else item.get("spot")
    subject = f"{heading} | {contract} | {level(premium)} | {event_at:%H:%M}"
    lines = [
        f"Strike Selected: {contract}",
        f"{price_label}: {level(premium)}",
        f"Nifty Spot Level: {level(spot)}",
    ]
    if kind in {"ENTRY", "T1", "T2"}:
        target2 = level(position.get("target2"))
        if (
            position.get("strategy") != 147
            and position.get("target2") is not None
            and not position.get("target2_active_at")
            and kind != "T2"
        ):
            target2 += " (proposed)"
        lines.extend(
            [
                f"Nifty T1 Target Level: {level(position.get('target'))}",
                f"Nifty T2 Target Level: {target2}",
            ]
        )
    if kind in {"ENTRY", "T1"}:
        initial = position.get("initial_spot_stop", position.get("stop"))
        lines.append(f"Initial SL Nifty Level: {level(initial)}")
    if position.get("strategy") == 147:
        if kind in ("ENTRY", "T1", "SL_REVISED"):
            lines.append(
                f"Premium SL {level(position['premium_stop'])} | Trail {position['trail']:.2f} points"
            )
        if kind == "ENTRY":
            lines.append(
                f"India VIX {position['vix']:.2f} | IV {position['iv']:.2f}% | Estimated remaining move ±{position['remaining_move']:.1f} points"
            )
        elif kind == "T1":
            lines.append("Book 50%. T2 active immediately.")
        elif kind == "T2":
            lines.append("Exit entire remaining position.")
        elif kind in ("EXIT", "SL"):
            lines.append(reason.replace("_", " "))
        if item.get("pending_interval"):
            lines.append("Missing earlier close. Verify position manually.")
        return subject, "\n".join(lines)
    if kind == "T1":
        stop = position.get("premium_stop")
        if stop is None:
            adjustment = f"Pending fresh bid. Active NIFTY spot SL {level(position.get('stop'))}."
        else:
            adjustment = f"{level(stop)} option premium"
            if position.get("premium_anchor_at"):
                anchor = timestamp(position["premium_anchor_at"])
                adjustment += f", active from {anchor:%H:%M:%S} IST"
        lines.append(f"Adjust SL Level for T2: {adjustment}")
        lines.append("Position trimmed to 50%.")
        lines.append(
            f"Runner protection: {RUNNER_PREMIUM_RISK:g} points below the highest fresh bid after T1."
        )
    elif kind == "T2":
        lines.append("Adjust SL Nifty Level: Position closed at T2.")
    elif kind == "SL_REVISED":
        adjustment = item["spot_stop_adjustment"]
        lines.extend(
            [
                f"Previous Nifty SL Level: {level(adjustment['previous_stop'])}",
                f"Revised Nifty SL Level: {level(adjustment['stop'])}",
                "Reason for Revision: Tightened after the next completed 3-minute NIFTY candle.",
            ]
        )
    elif kind == "T2_REVISED":
        adjustment = item["target2_adjustment"]
        new_t2 = adjustment["new_t2"]
        side = position["side"]
        boundary = new_t2 - side * TARGET_RADIUS
        comparison = "at or above" if side > 0 else "at or below"
        stop = position.get("premium_stop")
        active_stop = (
            f"{level(stop)} option premium"
            if stop is not None
            else f"{level(position.get('stop'))} NIFTY spot"
        )
        explanation = (
            "Two consecutive supportive OI comparisons"
            if reason == "PERSISTENT_T2_OI"
            else "Nearer spot obstacle with supportive OI"
        )
        lines.extend(
            [
                f"Previous Nifty T2 Target Level: {level(adjustment['previous_t2'])}",
                f"Revised Nifty T2 Target Level: {level(new_t2)}",
                f"T2 Alert Threshold: {comparison} {level(boundary)}",
                f"Active Runner SL: {active_stop}",
                f"Reason for Revision: {explanation}. Remaining spot RR {adjustment['remaining_spot_rr']:.2f}.",
            ]
        )
    elif kind in {"SL", "EXIT"}:
        lines.append(f"REASON FOR EXIT: {reason.replace('_', ' ').title()}")
        if "PREMIUM_STOP" in reason and position.get("premium_stop") is not None:
            lines.append(f"Runner SL Trigger: {level(position['premium_stop'])} option premium.")
        elif reason in {"SPOT_STOP", "LATER_VERIFIED_SPOT_STOP"}:
            lines.append(f"Nifty SL Trigger: {level(position['stop'])}")
    if quote_at and timestamp(quote_at) != event_at:
        lines.append(f"Strike Price Observation Time: {timestamp(quote_at):%H:%M:%S} IST")
    if item.get("spot_observed_at") and item["spot_observed_at"] != item.get("observed_at"):
        lines.append(f"Nifty Spot Observation Time: {timestamp(item['spot_observed_at']):%H:%M:%S} IST")
    if item.get("pending_interval"):
        lines.append("The earlier target and stop order could not be verified.")
    return subject, "\n".join(lines)


def deliver(state: dict, path: Path, token: str) -> int:
    pending = [
        item
        for item in state["outbox"]
        if item["status"] == "DELIVERY_UNCERTAIN"
        and item.get("claim") == token
        and item.get("smtp_stage") == "ARMED_NO_NETWORK"
    ]
    if not pending:
        return 0
    sender, recipient, password = (
        os.environ.get(name) for name in ("EMAIL_SENDER", "EMAIL_RECEIVER", "EMAIL_PASSWORD")
    )
    if not sender or not recipient or not password:
        raise ScannerError("SMTP_CREDENTIALS_MISSING")
    username = os.environ.get("EMAIL_USERNAME") or sender
    uncertain = False
    for item in pending:
        message = EmailMessage()
        message["From"], message["To"] = sender, recipient
        message["Message-ID"] = f"<{item['id']}@{sender.rsplit('@', 1)[-1]}>"
        subject, body = format_alert(item)
        message["Subject"] = subject
        message.set_content(body)
        item["smtp_stage"] = "LOCAL_SEND_STARTED"
        save(path, state)
        try:
            with smtplib.SMTP_SSL(
                "smtp.gmail.com", 465, timeout=20, context=ssl.create_default_context()
            ) as smtp:
                smtp.login(username, password)
                failed = smtp.send_message(message)
                if failed:
                    raise smtplib.SMTPRecipientsRefused(failed)
        except (OSError, smtplib.SMTPException) as exc:
            item["smtp_error_type"] = type(exc).__name__
            uncertain = True
        else:
            item.update(
                status="SENT",
                smtp_stage="ACCEPTED_BY_SMTP",
                sent_at=datetime.now(IST).isoformat(),
            )
        save(path, state)
    return int(uncertain)


def day_review(log, state, now):
    """Post-session diagnostic only. Never feed later outcomes back into selection."""
    from collections import Counter

    reasons = Counter()
    missed = []
    invalid = 0
    if not log.exists():
        return {"status": "NO_AUDIT"}
    closes = [(timestamp(b[0]) + MINUTE, b[4]) for b in state["minutes"]]
    with log.open() as stream:
        for line in stream:
            try:
                record = json.loads(line)
            except ValueError:
                invalid += 1
                continue
            if record.get("end_of_day") or record.get("decision") == "ENTRY":
                continue
            reasons[record.get("next_setup_decision", record["decision"])] += 1
            for check in record.get("setup_checks", []):
                if not check.get("objectives"):
                    continue
                sig = check["signal"]
                target = check["objectives"][0][0]
                start = timestamp(record.get("chain_received_at") or record["at"])
                for at, spot in closes:
                    if at <= start or at > day_time(now, 15, 15):
                        continue
                    if sig["side"] * (spot - sig["invalidation"]) <= 0:
                        break
                    if sig["side"] * (spot - target) >= 0:
                        missed.append(
                            dict(
                                signal=sig["id"],
                                level=sig["level"],
                                target=target,
                                observed=at.isoformat(),
                                reason=check["decision"],
                            )
                        )
                        break
    return {
        "reasons": dict(reasons),
        "invalid_lines": invalid,
        "rejected_then_spot_t1_before_invalidation": missed,
        "scope": "Available later minute closes only. No premium stop or execution inferred.",
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    for name in ("version", "scan", "preopen", "arm-delivery", "deliver-armed"):
        actions.add_argument(f"--{name}", action="store_true")
    actions.add_argument("--reconcile-flat", metavar="POSITION_ID")
    actions.add_argument("--requeue-alert", metavar="ALERT_ID")
    args = parser.parse_args(argv)
    if args.version:
        print(VERSION)
        return 0
    mode = os.environ.get("V146_MODE", "live")
    if mode not in ("shadow", "live"):
        parser.error("V146_MODE must be shadow or live")
    path = Path(os.environ.get("STATE_FILE", f"state/market_state_v145_{mode}.json"))
    token = os.environ.get("NOTIFICATION_CLAIM_TOKEN", "")
    try:
        now = datetime.now(IST)
        log = Path(os.environ.get("AUDIT_DIR", "audit")) / f"market_scan_v147_{mode}_{now.date()}.jsonl"
        with local_lock(path):
            state = load(path, now.date())
            if args.arm_delivery or args.deliver_armed:
                if mode != "live" or not token or not path.exists():
                    raise ScannerError("DELIVERY_REQUIRES_LIVE_STATE_AND_TOKEN")
                if args.deliver_armed:
                    return deliver(state, path, token)
                count = arm_delivery(state, token, now)
                save(path, state)
                print(json.dumps({"decision": "DELIVERY_ARMED", "count": count}))
                return 0
            if args.reconcile_flat:
                position = state["position"]
                if (
                    not position
                    or position["id"] != args.reconcile_flat
                    or os.environ.get("MANUAL_FLAT_CONFIRMED") != "1"
                ):
                    raise ScannerError("OPERATOR_FLAT_CONFIRMATION_AND_POSITION_ID_REQUIRED")
                state["position"] = None
                result = {
                    "decision": "OPERATOR_RECONCILIATION",
                    "position_id": position["id"],
                }
            elif args.requeue_alert:
                event = next(
                    (row for row in state["outbox"] if row["id"] == args.requeue_alert),
                    None,
                )
                if (
                    mode != "live"
                    or not event
                    or event["status"] != "DELIVERY_UNCERTAIN"
                    or os.environ.get("MANUAL_ALERT_UNDELIVERED_CONFIRMED") != "1"
                ):
                    raise ScannerError("OPERATOR_MAILBOX_CONFIRMATION_AND_ALERT_ID_REQUIRED")
                event.update(status="PENDING", claim=None)
                event.pop("attempted_at", None)
                result = {
                    "decision": "OPERATOR_REQUEUED_ALERT",
                    "alert_id": event["id"],
                }
            else:
                if mode == "live" and args.scan and not token:
                    raise ScannerError("NOTIFICATION_CLAIM_TOKEN_MISSING")
                recovered = restore_runner_peak(state["position"], log, now) if args.scan else None
                gateway = os.getenv("NSE_GATEWAY_URL")
                backup = None
                if gateway:
                    try:
                        backup = LicensedNSE(gateway, os.getenv("NSE_GATEWAY_TOKEN", ""))
                    except FEED_ERRORS:
                        print("Licensed backup configuration invalid", file=sys.stderr)
                result = run_market(
                    state,
                    (
                        MarketData(os.environ.get("UPSTOX_ANALYTICS_TOKEN", ""))
                        if os.environ.get("UPSTOX_ANALYTICS_TOKEN") or not backup
                        else backup
                    ),
                    args.preopen,
                    backup=backup if os.environ.get("UPSTOX_ANALYTICS_TOKEN") else None,
                )
                if mode == "live" and args.scan:
                    claim(state, token, datetime.now(IST))
                elif mode == "shadow":
                    state["outbox"].clear()
                if recovered:
                    result["runner_stop_recovery"] = recovered
            if args.scan and now >= day_time(now, 15, 15):
                try:
                    result["end_of_day"] = day_review(log, state, now)
                except FEED_ERRORS:
                    result["end_of_day"] = {"status": "REVIEW_UNAVAILABLE"}
            record = {"version": VERSION, "mode": mode, "at": now.isoformat(), **result}
            save(path, state)
            append_audit(log, record)
            # Do not duplicate the market snapshots in the Actions console.
            console = {
                k: v for k, v in record.items()
                if k not in {"replay", "primary_attempt", "standby_chain", "quote_check"}
            }
            print(json.dumps(console, sort_keys=True, allow_nan=False))
            return int(
                (
                    args.preopen
                    and result["decision"] in {"OPENING_MAP_UNAVAILABLE", "NO_LISTED_NIFTY_EXPIRY"}
                )
                or result["decision"] == "POSITION_EVENT_UNRESOLVED"
            )
    except FEED_ERRORS as exc:
        print(
            json.dumps({"version": VERSION, "decision": "ERROR", "reason": str(exc)}),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
