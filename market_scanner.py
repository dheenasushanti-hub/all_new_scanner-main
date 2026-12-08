#!/usr/bin/env python3
"""NIFTY v142 price-led reference scanner. Python 3.11, standard library only."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import copy
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import smtplib
import ssl
import sys
import tempfile
import time
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

VERSION = "142.0.0"
IST = timezone(timedelta(hours=5, minutes=30))
INDEX = "NSE_INDEX|Nifty 50"
MINUTE = timedelta(minutes=1)
THREE = 3 * MINUTE
ALERT_KINDS = {"ENTRY", "T1", "EXIT"}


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


def bar_end(bar: Candle, duration: int = 1) -> datetime:
    return bar.start + duration * MINUTE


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


@dataclass(frozen=True)
class Swing:
    price: float
    at: datetime
    known_at: datetime


def swings(
    bars: list[Candle], side: int, duration: int = 1, left: int = 2, right: int = 1
) -> list[Swing]:
    result = []
    for index in range(left, len(bars) - right):
        bar = bars[index]
        group = bars[index - left : index + right + 1]
        if any(
            b.start != group[0].start + k * duration * MINUTE
            for k, b in enumerate(group)
        ):
            continue
        values = [side * (b.low if side == 1 else b.high) for b in group]
        # Resolve flat extrema once, at the first occurrence.
        if values.index(min(values)) == left and values[left] < min(values[left + 1 :]):
            result.append(
                Swing(side * values[left], bar.start, bar_end(group[-1], duration))
            )
    return result


class Upstox:

    def __init__(self, token: str):
        if not token or any((c in token for c in "\r\n")):
            raise ProviderError("UPSTOX_ANALYTICS_TOKEN missing or invalid")
        self._token = token

    def get(self, path: str, params: dict | None = None):
        url = (
            "https://api.upstox.com"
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
        for attempt in range(2):
            try:
                with urlopen(req, timeout=7) as r:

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
                if e.code in (429, 500, 502, 503, 504) and attempt < 1:
                    time.sleep(1 + attempt)
                    continue
                raise ProviderError(f"Upstox request failed HTTP {e.code}") from None
            except (URLError, TimeoutError, OSError, ValueError):
                if attempt < 1:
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
            raise ProviderError("No unexpired NIFTY option contracts")
        expiry = min((date.fromisoformat(r["expiry"]) for r in rows)).isoformat()
        return (expiry, [r for r in rows if r["expiry"] == expiry])

    def chain(self, expiry: str, contracts: list[dict]):
        data = self.get(
            "/v2/option/chain", {"instrument_key": INDEX, "expiry_date": expiry}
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
                result[key] = {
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

    def quotes(self, keys: list[str]):
        if not keys:
            return {}
        data = self.get(
            "/v2/market-quote/quotes", {"instrument_key": ",".join(dict.fromkeys(keys))}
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
                if key == INDEX:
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


def checked_quote(
    q: dict | None, now: datetime, max_age: float, field="last_price"
) -> float:
    if not isinstance(q, dict):
        raise DataError("Missing live quote")
    price = read_number(q.get(field), field, positive=True)
    age = (now - timestamp(q.get("timestamp"))).total_seconds()
    if not -2 <= age <= max_age:
        raise DataError("STALE_OR_FUTURE_DATED_QUOTE")
    return price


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


FEED_ERRORS = (ScannerError, OSError, ValueError, KeyError, TypeError, AttributeError)


def grid_for(contracts: list[dict]) -> list[float]:
    return sorted({c["strike_price"] for c in contracts})


def atm_index(grid: list[float], spot: float) -> int:
    return min(range(len(grid)), key=lambda i: abs(grid[i] - spot))


def opening_band(grid: list[float], close: float) -> list[float]:
    if not grid:
        return []
    index = atm_index(grid, close)
    return grid[max(0, index - 10) : index + 11]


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
    return {
        "session": prior.start.date().isoformat(),
        "expiry": expiry,
        "source_at": source_at.isoformat(),
        "prior": serialize_bar(prior),
        "levels": levels,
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


def price_event(
    bars: list[Candle], opens: datetime, through: datetime, mapping: dict | None
) -> tuple[dict, dict | None]:
    """Walk completed candles in event time, using only swings known before each bar."""
    threes = aggregate(bars, 3, opens)
    highs = swings(threes, -1, duration=3, left=1)
    lows = swings(threes, 1, duration=3, left=1)
    fixed = market_levels(mapping)
    bias, protected, bias_started = 0, None, None
    context, event = {"state": "COLLECTING_OPENING_BASELINE"}, None
    session_high = session_low = None
    broken_levels = {1: set(), -1: set()}
    for i, bar in enumerate(threes):
        closed_at = bar.start + THREE
        if closed_at > through:
            break
        previous = threes[i - 1] if i else None
        prior_high, prior_low = session_high, session_low
        session_high = max(bar.high, session_high) if session_high is not None else bar.high
        session_low = min(bar.low, session_low) if session_low is not None else bar.low
        if (previous and previous.start + THREE != bar.start) or (
            not previous and bar.start != opens
        ):
            bias, protected, bias_started = 0, None, None
            context, event = {
                "state": "DATA_GAP",
                "through": closed_at.isoformat(),
            }, None
            continue
        known_highs = [s.price for s in highs if s.known_at <= bar.start]
        known_lows = [s.price for s in lows if s.known_at <= bar.start]
        if bias:
            pivots = lows if bias == 1 else highs
            protected = max(
                [protected] + [
                    swing.price for swing in pivots
                    if bias_started <= swing.at and swing.known_at <= bar.start
                    and bias * (previous.close - swing.price) > 0
                ],
                key=lambda price: bias * price,
            )
        structural_break = None
        if bias and bias * (bar.close - protected) < 0:
            structural_break = Level(
                protected, "SUPPORT" if bias == 1 else "RESISTANCE", "PROTECTED_SWING"
            )
        levels = list(fixed)
        if prior_high is not None:
            levels.extend((
                Level(prior_high, "RESISTANCE", "SESSION_HIGH_SO_FAR"),
                Level(prior_low, "SUPPORT", "SESSION_LOW_SO_FAR"),
            ))
        for prices, role, label in (
            (known_highs, "RESISTANCE", "SWING_HIGH"),
            (known_lows, "SUPPORT", "SWING_LOW"),
        ):
            if prices:
                levels.append(Level(prices[-1], role, label))
                extreme = max(prices) if role == "RESISTANCE" else min(prices)
                if extreme != prices[-1]:
                    levels.append(Level(extreme, role, "CONFIRMED_SESSION_EXTREME"))
        previous_close = (
            previous.close
            if previous
            else (mapping["prior"][4] if mapping else bar.open)
        )
        market_moves = {1: [], -1: []}
        for level in levels:
            price = level.price
            side = 1 if level.role == "RESISTANCE" else -1
            adverse = bar.low if side == 1 else bar.high
            adverse_reversal = bar.high if side == 1 else bar.low
            opposite = -side
            if side * (previous_close - price) <= 0 < side * (bar.close - price) and (
                previous or side * (adverse - price) >= 0
            ):
                market_moves[side].append((level, "BREAK", None))
            elif previous and level.label not in ("SESSION_HIGH_SO_FAR", "SESSION_LOW_SO_FAR") and (
                opposite * (bar.close - price) > 0
                and (
                    opposite * (previous_close - price) <= 0
                    or opposite * (adverse_reversal - price) < 0
                )
            ):
                # When the preceding candle was outside the level, include its
                # extreme as part of the failed break.
                if opposite * (previous_close - price) <= 0:
                    adverse_reversal = (
                        max(previous.high, bar.high)
                        if side == 1
                        else min(previous.low, bar.low)
                    )
                market_moves[opposite].append((level, "REVERSAL", adverse_reversal))

        if structural_break:
            probe = max(previous.high, bar.high) if bias == 1 else min(previous.low, bar.low)
            market_moves = {bias: [], -bias: [(structural_break, "REVERSAL", probe)]}
        sides = [side for side in (1, -1) if market_moves[side]]
        context = {
            "state": (
                "BULLISH" if bias == 1 else "BEARISH" if bias == -1 else "SIDEWAYS"
            ),
            "through": closed_at.isoformat(),
            "protected_swing": protected,
            "attempted_levels": sorted(
                {
                    level.price
                    for level in levels
                    if (
                        level.role == "RESISTANCE"
                        and bar.high > level.price >= bar.close
                    )
                    or (level.role == "SUPPORT" and bar.low < level.price <= bar.close)
                }
            ),
        }
        event = None
        if bias and not structural_break and market_moves[-bias]:
            context["reversal_watch"] = {
                "side": -bias,
                "protected_swing": protected,
                "levels": sorted({item[0].price for item in market_moves[-bias]}),
            }
            sides = [side for side in sides if side == bias]
        if len(sides) > 1:
            context["state"] = "WHIPSAW"
            continue
        if not sides:
            continue
        side = sides[0]
        items = market_moves[side]
        # A close through several levels is one move. Use the last crossed
        # level in that direction, preferring a mapped level on a price tie.
        level, kind, probe = max(
            items,
            key=lambda item: (
                side * item[0].price,
                item[1] == "REVERSAL",
                item[0] in fixed,
            ),
        )
        if kind == "REVERSAL":
            stop = probe
            if bias == side:
                scenario = "CONTINUOUS_BULLISH" if side == 1 else "CONTINUOUS_BEARISH"
            else:
                scenario = "BEARISH_TO_BULLISH" if side == 1 else "BULLISH_TO_BEARISH"
        else:
            swings_for_stop = known_lows if side == 1 else known_highs
            adverse = bar.low if side == 1 else bar.high
            anchors = [adverse, *swings_for_stop[-1:]]
            stop = max(
                (p for p in anchors if side * (level.price - p) > 0),
                key=lambda p: side * p,
                default=level.price,
            )
            if side * (bar.close - stop) <= 0:
                continue
            if bias and bias != side:
                scenario = "BEARISH_TO_BULLISH" if side == 1 else "BULLISH_TO_BEARISH"
            else:
                scenario = "CONTINUOUS_BULLISH" if side == 1 else "CONTINUOUS_BEARISH"
        opposite_role = "RESISTANCE" if side == 1 else "SUPPORT"
        swing_prices = known_highs if side == 1 else known_lows
        obstacles = {price: "SWING_HIGH" if side == 1 else "SWING_LOW" for price in swing_prices}
        obstacles.update({price: "PRIOR_BREAK_LEVEL" for price in broken_levels[-side]})
        obstacles.update({x.price: x.label for x in fixed if x.role == opposite_role})
        targets = [
            {"price": price, "label": obstacles[price]}
            for price in sorted(obstacles, key=lambda price: side * price)
            if side * (price - bar.close) > 0
        ]
        for crossed, move, _ in items:
            if move == "BREAK":
                broken_levels[side].add(crossed.price)
        if bias != side:
            bias_started = bar.start
        if bias == side and side * (bar.close - protected) > 0:
            stop = max((stop, protected), key=lambda price: side * price)
        bias, protected = side, stop
        context.update(state=scenario, protected_swing=stop)
        event = {
            "id": f"{closed_at.isoformat()}:{side}",
            "at": closed_at.isoformat(),
            "scenario": scenario,
            "side": side,
            "level": level.price,
            "level_label": level.label,
            "close": bar.close,
            "crossed_levels": sorted({item[0].price for item in items}),
            "invalidation": stop,
            "target": targets[0]["price"] if targets else None,
            "target_label": targets[0]["label"] if targets else None,
            "objectives": targets,
        }
    if not event or timestamp(event["at"]) != through:
        event = None
    return context, event


def oi_sample(chain: list[dict], expiry: str, now: datetime) -> dict:
    legs = {
        f'{float(row["strike"])}:{row["side"]}': [row["instrument_key"], int(row["oi"])]
        for row in chain
        if row["expiry"] == expiry and row["oi"] is not None
    }
    return {"received_at": now.isoformat(), "expiry": expiry, "legs": legs}


def oi_strikes(grid: list[float], level: float, side: int) -> list[float]:
    return sorted(
        (x for x in grid if side * (x - level) > 0), key=lambda x: abs(x - level)
    )[:2]


def oi_context(
    samples: list[dict], expiry: str, side: int, strikes: list[float], now: datetime
) -> dict:
    def received(sample):
        return timestamp(sample["received_at"])

    eligible = [s for s in samples if s["expiry"] == expiry and received(s) <= now]
    if not eligible or not strikes:
        return {"status": "UNAVAILABLE", "reason": "NO_CHAIN_OR_OBSERVATION_STRIKES"}
    latest = max(eligible, key=received)
    latest_at = received(latest)
    if now - latest_at > timedelta(seconds=90):
        return {
            "status": "UNAVAILABLE",
            "reason": "CHAIN_STALE",
            "received_at": latest["received_at"],
        }

    def comparison(current, earlier):
        changes = []
        for strike in strikes:
            entry = {"strike": strike}
            for kind in ("CE", "PE"):
                key = f"{float(strike)}:{kind}"
                old, new = earlier["legs"].get(key), current["legs"].get(key)
                if not old or not new or old[0] != new[0]:
                    return None
                entry[kind] = new[1] - old[1]
            changes.append(entry)
        return changes

    def match(current):
        current_at = received(current)
        candidates = [
            ((current_at - received(s)).total_seconds(), s)
            for s in eligible
            if timedelta(seconds=150)
            <= current_at - received(s)
            <= timedelta(seconds=240)
        ]
        for gap, s in sorted(candidates, key=lambda item: abs(item[0] - 180)):
            changes = comparison(current, s)
            if changes is not None:
                return s, changes, gap
        return None

    matched = match(latest)
    if not matched:
        return {
            "status": "UNAVAILABLE",
            "reason": "NO_COMPARABLE_OI_PAIR",
            "received_at": latest["received_at"],
            "strikes": strikes,
        }
    prior, changes, interval = matched

    def classify(deltas):
        if all(side * d["CE"] < 0 < side * d["PE"] for d in deltas):
            return "SUPPORTING"
        if all(side * d["PE"] < 0 < side * d["CE"] for d in deltas):
            return "OPPOSING"
        return "MIXED"

    status = classify(changes)
    votes = [
        (change > 0) - (change < 0)
        for row in changes
        for change in (-side * row["CE"], side * row["PE"])
    ]
    prior_match = match(prior)
    return {
        "status": status,
        "received_at": latest["received_at"],
        "baseline_at": prior["received_at"],
        "interval_seconds": interval,
        "changes": changes,
        "directional_balance": sum(votes),
        "support_persisted": bool(
            status == "SUPPORTING"
            and prior_match
            and classify(prior_match[1]) == "SUPPORTING"
        ),
    }


def strike_candidates(contracts: list[dict], side: int, spot: float) -> list[dict]:
    grid = grid_for(contracts)
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    index = atm_index(grid, spot)
    kind = "CE" if side == 1 else "PE"
    available = {
        c["strike_price"]: c for c in contracts if c["instrument_type"] == kind
    }
    in_the_money = sorted(
        (strike for strike in grid if side * (spot - strike) > 0),
        key=lambda strike: abs(spot - strike),
    )[:2]
    return [
        {"strike": strike, "step": step, "atm": grid[index], "contract": available.get(strike)}
        for step, strike in enumerate(in_the_money, start=1)
    ]


def select_strike(candidates: list[dict], quotes: dict, now: datetime):
    evaluated = []
    for candidate in candidates:
        row = dict(candidate)
        evaluated.append(row)
        contract = row["contract"]
        if not contract:
            row["reason"] = "CONTRACT_NOT_LISTED"
            continue
        q = quotes.get(contract["instrument_key"])
        try:
            bid = checked_quote(q, now, 30, "bid")
            ask = checked_quote(q, now, 30, "ask")
        except ScannerError:
            row["reason"] = "MISSING_OR_STALE_TWO_SIDED_QUOTE"
            continue
        spread = (ask - bid) / ((ask + bid) / 2)
        row.update(
            bid=bid,
            ask=ask,
            quote_at=q["timestamp"],
            spread=spread,
            reason="ELIGIBLE" if 0 <= spread <= 0.03 else "SPREAD_OUTSIDE_LIMIT",
        )
    selected = min(
        (row for row in evaluated if row["reason"] == "ELIGIBLE"),
        key=lambda row: (row["step"], row["spread"]),
        default=None,
    )
    return selected, evaluated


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
    }


def new_state(day: date) -> dict:
    return {"version": VERSION, "position": None, "outbox": [], **day_state(day)}


def roll_state(state: dict, day: date):
    if state["day"] != day.isoformat():
        state.update(day_state(day))
        state["outbox"] = [
            event
            for event in state["outbox"]
            if event["status"] not in ("SENT", "EXPIRED")
        ]


def event_id(
    state: dict, kind: str, reason: str, position: dict, now: datetime, **info
) -> str:
    digest = sha256(f'{kind}:{position["id"]}'.encode()).hexdigest()[:24]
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
    identity = event_id(state, "EXIT", reason, position, now, **info)
    state["position"] = None
    return {
        "action": "EXIT",
        "reason": reason,
        "position_id": position["id"],
        "alert_id": identity,
        **info,
    }


def manage_position(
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
    side, stop, target = position["side"], position["stop"], position["target"]
    target2 = position.get("target2")

    def observe_targets(price, **info):
        if target2 is None:
            if target is not None and side * (price - target) >= 0:
                return close_position(state, now, "FIRST_OBJECTIVE", spot=price, **info)
            return None
        if not position.get("target1_hit") and side * (price - target) >= 0:
            position["target1_hit"] = True
            event_id(state, "T1", "FIRST_OBJECTIVE", position, now, spot=price, **info)
        if side * (price - target2) >= 0:
            return close_position(state, now, "SECOND_OBJECTIVE", spot=price, **info)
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
        if side * (adverse - stop) <= 0:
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
        if side * (spot - stop) <= 0:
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


def evaluate(
    state: dict,
    bars: list[Candle],
    opens: datetime,
    through: datetime,
    deadline: datetime,
    contracts: list[dict],
    expiry: str | None,
    spot_quote: dict | None,
    get_quotes: Callable,
    clock: Callable,
) -> dict:
    now = clock()
    context, signal = price_event(bars, opens, through, state["map"])
    try:
        spot = checked_quote(spot_quote, now, 30)
    except ScannerError:
        spot = None
    management = manage_position(state, bars, spot, now, deadline, opens)
    missing = (
        minutes_for(through) - {bar.start for bar in bars} if through > opens else set()
    )
    position = state["position"]
    if (
        position and "target2" in position and not missing and signal
        and signal["level_label"] == "PROTECTED_SWING"
        and signal["side"] != position["side"]
        and timestamp(signal["at"]) > timestamp(position["opened_at"])
    ):
        management = close_position(
            state, now, "CONFIRMED_STRUCTURE_REVERSAL",
            spot=signal["close"], candle_at=signal["at"],
        )
    result = {
        "at": now.isoformat(),
        "market": context,
        "price_event": signal,
        "spot": spot,
        "expected_through": through.isoformat(),
        "missing_candle_starts": [x.isoformat() for x in sorted(missing)],
        "position_action": management,
    }
    if signal:
        saved = state["last_signal"]
        if (
            not saved
            or saved["id"] != signal["id"]
            or (saved["expiry"] is None and expiry is not None)
        ):
            state["last_signal"] = {
                **signal,
                "expiry": expiry,
                "observation_strikes": oi_strikes(
                    grid_for(contracts), signal["level"], signal["side"]
                ),
            }
    saved = state["last_signal"]
    if (
        not signal and saved and "objectives" in saved and saved["expiry"] == expiry
        and 0 < through - timestamp(saved["at"]) <= THREE
        and not context.get("reversal_watch")
        and context["state"] in (
            ("BULLISH", "CONTINUOUS_BULLISH") if saved["side"] == 1
            else ("BEARISH", "CONTINUOUS_BEARISH")
        )
    ):
        signal = saved
        result["pending_price_event"] = signal
    if saved and expiry and saved["expiry"] == expiry:
        result["oi_update"] = {
            "signal_id": saved["id"],
            **oi_context(state["samples"], expiry, saved["side"], saved["observation_strikes"], now),
        }
    else:
        result["oi_update"] = {"status": "UNAVAILABLE", "reason": "NO_ACTIVE_PRICE_EVENT"}
    if management["action"] == "EXIT":
        result["decision"] = "POSITION_CLOSED"
    elif state["position"]:
        result["decision"] = (
            "POSITION_MONITORING_DEGRADED"
            if management["candle_gap"] or spot is None
            else "POSITION_OPEN"
        )
    elif now >= deadline:
        result["decision"] = "OUTSIDE_ENTRY_WINDOW"
    elif through == opens:
        result["decision"] = "COLLECTING_OPENING_BASELINE"
    elif missing:
        result["decision"] = "DATA_LATE"
    elif not signal:
        result["decision"] = "WATCHING_LEVELS"
    elif signal["id"] in state["consumed"]:
        result["decision"] = "SIGNAL_ALREADY_SELECTED"
    elif spot is None or timestamp(spot_quote["timestamp"]) < through:
        result["decision"] = "FRESH_POST_TRIGGER_INDEX_QUOTE_REQUIRED"
    else:
        # Quotes and the OI comparison must belong to this decision window.
        if decision_close(opens, now) > through:
            result["decision"] = "PRICE_EVENT_EXPIRED"
            return result
        side, stop, target = signal["side"], signal["invalidation"], signal["target"]
        risk = side * (spot - stop)
        reward = side * (target - spot) if target is not None else None
        result["risk"] = {
            "stop": stop,
            "target": target,
            "risk_points": risk,
            "room_points": reward,
            "reward_risk": reward / risk if reward is not None and risk > 0 else None,
        }
        if risk <= 0 or side * (spot - signal["level"]) <= 0:
            result["decision"] = "PRICE_EVENT_FAILED"
            return result
        if reward is not None and reward <= 0:
            result["decision"] = "FIRST_OBJECTIVE_ALREADY_REACHED"
            return result
        oi = result["oi_update"]
        if oi["status"] == "UNAVAILABLE" or timestamp(oi["received_at"]) < through:
            result["decision"] = "WAITING_FOR_COMPARABLE_OI"
            return result
        if oi["directional_balance"] <= 0:
            result["decision"] = "OI_DOES_NOT_CONFIRM"
            return result
        objectives = signal["objectives"]
        target_source = objectives[0]["label"] if objectives else "1R_PROJECTION"
        if target is None:
            target = round(spot + side * risk, 2)
        # Closely clustered levels are one objective area, not separate exits.
        second = next(
            (item for item in objectives if side * (item["price"] - target) >= risk / 2),
            None,
        )
        if second:
            target2, target2_source = second["price"], second["label"]
        else:
            target2 = round(target + side * risk, 2)
            target2_source = "T1_PLUS_1R_PROJECTION"
        result["risk"].update(
            target=target, target2=target2, target_source=target_source,
            target2_source=target2_source, room_points=side * (target - spot),
            reward_risk=side * (target - spot) / risk,
        )
        candidates = strike_candidates(contracts, side, spot)
        keys = [
            row["contract"]["instrument_key"] for row in candidates if row["contract"]
        ]
        try:
            quotes = get_quotes(keys)
        except FEED_ERRORS as exc:
            result["option_quote_error"] = str(exc)
            quotes = {}
        now = clock()
        selected, result["strike_checks"] = select_strike(candidates, quotes, now)
        if now >= deadline or decision_close(opens, now) > through:
            result["decision"] = "PRICE_EVENT_EXPIRED"
            return result
        try:
            checked_quote(spot_quote, now, 30)
        except ScannerError:
            result["decision"] = "INDEX_QUOTE_EXPIRED_DURING_STRIKE_CHECK"
            return result
        if not selected:
            result["decision"] = "NO_ELIGIBLE_CONTRACT"
            return result
        # Start at the first minute wholly after selection, to avoid treating
        # pre-entry movement in the current minute as a post-entry exit.
        first_minute = now.replace(second=0, microsecond=0)
        if first_minute < now:
            first_minute += MINUTE
        position = {
            **selected["contract"],
            "id": signal["id"],
            "strike": selected["strike"],
            "side": side,
            "entry_spot": spot,
            "entry_ask": selected["ask"],
            "stop": stop,
            "target": target,
            "target2": target2,
            "target_source": target_source,
            "target2_source": target2_source,
            "target1_hit": False,
            "level": signal["level"],
            "opened_at": now.isoformat(),
            "monitored_through": first_minute.isoformat(),
            "scenario": signal["scenario"],
            "reward_risk": result["risk"]["reward_risk"],
        }
        state["position"] = position
        state["consumed"].append(signal["id"])
        result.update(
            decision="ENTRY",
            selected_position=position,
            alert_id=event_id(state, "ENTRY", signal["scenario"], position, now, oi=oi),
        )
    return result


def run_market(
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
        and (
            timestamp(position["opened_at"]).date() < today
            or started >= day_time(started, 15, 15)
        )
    ):
        return {
            "decision": "POSITION_CLOSED",
            "position_action": close_position(state, started, "SESSION_EXIT"),
        }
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
    map_missing = (
        not cached_map or cached_map["expiry"] != expiry or not cached_map["levels"]
    )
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
        if refresh_map:
            store_map(*load_map())
        ready = state["map"] and state["map"]["levels"]
        return {
            "decision": "OPENING_MAP_SAVED" if ready else "OPENING_MAP_UNAVAILABLE",
            "opening_map": state["map"],
            "errors": errors,
        }

    through = decision_close(opens, started)

    def chain_snapshot():
        chain = api.chain(expiry, contracts)
        return oi_sample(chain, expiry, clock())

    # Fetch price data and OI concurrently, then evaluate using both feeds.
    decision_map = state["map"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        map_future = pool.submit(load_map) if refresh_map else None
        future = pool.submit(chain_snapshot) if expiry else None
        bars = update_prices(state, api, opens, closes, through, clock, errors)
        sample = None
        if future:
            try:
                sample = future.result()
            except FEED_ERRORS as exc:
                errors["live_oi"] = str(exc)
        if sample:
            now = clock()
            cutoff = now - 15 * MINUTE
            state["samples"] = [
                item for item in state["samples"]
                if timestamp(item["received_at"]) >= cutoff
                and item["received_at"] != sample["received_at"]
            ] + [sample]
        try:
            spot_quote = api.quotes([INDEX]).get(INDEX)
        except FEED_ERRORS as exc:
            spot_quote = None
            errors["index_quote"] = str(exc)
        result = evaluate(
            state, bars, opens, through, deadline, contracts, expiry,
            spot_quote, api.quotes, clock,
        )
        if map_future:
            store_map(*map_future.result())
            result["map_recovered_for_next_scan"] = state["map"] is not decision_map
    result["chain_received_at"] = sample["received_at"] if sample else None
    result["map_session"] = decision_map["session"] if decision_map else None
    result["map_status"] = (
        "UNAVAILABLE"
        if not decision_map or not decision_map["levels"]
        else "PARTIAL" if decision_map["missing"] else "READY"
    )
    result["errors"] = errors
    return result


def save(path: Path, state: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".v142-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(
                state, stream, allow_nan=False, sort_keys=True, separators=(",", ":")
            )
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
        return new_state(today)
    with path.open(encoding="utf-8") as stream:
        state = json.load(stream)
    if (
        not isinstance(state, dict)
        or state.get("version") != VERSION
        or not (new_state(today).keys() <= state.keys())
    ):
        raise ScannerError("INVALID_V142_STATE")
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
                or now - timestamp(item["created_at"]) > THREE
            ):
                item["status"] = "EXPIRED"
                continue
        item.update(status="CLAIMED", claim=token)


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
        os.environ.get(name)
        for name in ("EMAIL_SENDER", "EMAIL_RECEIVER", "EMAIL_PASSWORD")
    )
    if not sender or not recipient or not password:
        raise ScannerError("SMTP_CREDENTIALS_MISSING")
    username = os.environ.get("EMAIL_USERNAME") or sender
    uncertain = False
    for item in pending:
        p = item["position"]
        contract = f'{p["strike"]:g} {p["instrument_type"]}'
        message = EmailMessage()
        message["From"], message["To"] = sender, recipient
        message["Subject"] = (
            f'v142 {item["kind"]} | NIFTY {contract} | {item["reason"]}'
        )
        message["Message-ID"] = f'<{item["id"]}@{sender.rsplit("@", 1)[-1]}>'
        target, target2, rr = p["target"], p.get("target2"), p["reward_risk"]
        lines = [
            f'Reference alert {item["created_at"]}',
            f'Strike {contract} expiring {p["expiry"]}',
            f'Index trigger level {p["level"]:.2f}',
            f'Strike entry price (option ask) {p["entry_ask"]:.2f}',
            f'NIFTY spot entry {p["entry_spot"]:.2f}',
            f'NIFTY spot SL {p["stop"]:.2f}',
            (
                f'NIFTY spot T1 {target:.2f} ({p.get("target_source", "legacy level")})'
                if target is not None else "NIFTY spot T1 unavailable"
            ),
            (
                f'NIFTY spot T2 {target2:.2f} ({p["target2_source"]})'
                if target2 is not None else "NIFTY spot T2 unavailable"
            ),
            (
                f"Underlying reward-to-risk {rr:.2f}R"
                if rr is not None
                else "Reward-to-risk unavailable"
            ),
        ]
        if "oi" in item:
            oi = item["oi"]
            lines.append(
                f'Live OI {oi["status"]} ({oi.get("received_at", "no comparable timestamp")})'
            )
        if item.get("spot") is not None:
            lines.append(f'NIFTY spot at alert observation {item["spot"]:.2f}')
        message.set_content("\n".join(lines))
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
    mode = os.environ.get("V142_MODE", "shadow")
    if mode not in ("shadow", "live"):
        parser.error("V142_MODE must be shadow or live")
    path = Path(os.environ.get("STATE_FILE", f"state/market_state_v142_{mode}.json"))
    token = os.environ.get("NOTIFICATION_CLAIM_TOKEN", "")
    try:
        now = datetime.now(IST)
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
                    raise ScannerError(
                        "OPERATOR_FLAT_CONFIRMATION_AND_POSITION_ID_REQUIRED"
                    )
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
                    raise ScannerError(
                        "OPERATOR_MAILBOX_CONFIRMATION_AND_ALERT_ID_REQUIRED"
                    )
                event.update(status="PENDING", claim=None)
                event.pop("attempted_at", None)
                result = {
                    "decision": "OPERATOR_REQUEUED_ALERT",
                    "alert_id": event["id"],
                }
            else:
                if mode == "live" and args.scan and not token:
                    raise ScannerError("NOTIFICATION_CLAIM_TOKEN_MISSING")
                result = run_market(
                    state,
                    MarketData(os.environ.get("UPSTOX_ANALYTICS_TOKEN", "")),
                    args.preopen,
                )
                if mode == "live" and args.scan:
                    claim(state, token, datetime.now(IST))
                elif mode == "shadow":
                    state["outbox"].clear()
            record = {"version": VERSION, "mode": mode, "at": now.isoformat(), **result}
            save(path, state)
            log = (
                Path(os.environ.get("AUDIT_DIR", "audit"))
                / f"market_scan_v142_{mode}_{now.date()}.jsonl"
            )
            append_audit(log, record)
            print(json.dumps(record, sort_keys=True, allow_nan=False))
            return int(args.preopen and result["decision"] == "OPENING_MAP_UNAVAILABLE")
    except FEED_ERRORS as exc:
        print(
            json.dumps({"version": VERSION, "decision": "ERROR", "reason": str(exc)}),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
