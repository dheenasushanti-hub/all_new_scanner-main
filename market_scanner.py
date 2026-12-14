#!/usr/bin/env python3
"""NIFTY v146 price and open-interest scanner. Python 3.11, standard library only."""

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
from http.cookiejar import CookieJar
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
from urllib.request import HTTPCookieProcessor, Request, build_opener, urlopen

VERSION = "146.1.6"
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

    def get(
        self, path: str, params: dict | None = None, *, timeout: int = 7, attempts: int = 2
    ):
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

    def nse_chain(self, expiry: str, contracts: list[dict], session: date):
        """Read public NSE OI using an ordinary, cookie-aware HTTPS session."""
        host = "https://www.nseindia.com"
        opener = build_opener(HTTPCookieProcessor(CookieJar()))
        headers = {"Accept": "application/json", "Referer": host + "/option-chain"}
        expiry_date = date.fromisoformat(expiry)
        query_expiry = expiry_date.strftime("%d-%b-%Y")
        accepted_expiries = {query_expiry, expiry_date.strftime("%d-%m-%Y"), expiry}
        suffix = urlencode({"type": "Indices", "symbol": "NIFTY", "expiry": query_expiry})
        # NSE's option-chain page can establish the standard session cookie.
        with opener.open(Request(host + "/option-chain"), timeout=3):
            pass
        with opener.open(Request(host + "/api/option-chain-v3?" + suffix, headers=headers),
                         timeout=3) as response:
            payload = json.load(response, parse_float=finite_json_float)
        records = payload.get("records", payload)
        at = datetime.strptime(records["timestamp"], "%d-%b-%Y %H:%M:%S").replace(tzinfo=IST)
        if at.date() != session:
            raise ProviderError("NSE_CHAIN_TIMESTAMP_INVALID_FOR_SESSION")
        listed = {(c["strike_price"], c["instrument_type"]): c["instrument_key"] for c in contracts}
        rows = []
        for row in records["data"]:
            strike = read_number(row["strikePrice"], "NSE strike", positive=True)
            for kind in ("CE", "PE"):
                leg = row.get(kind)
                key = listed.get((strike, kind))
                if not leg or not key:
                    continue
                if (leg.get("expiryDate") or row.get("expiryDate")) not in accepted_expiries:
                    continue
                oi = read_number(leg["openInterest"], "NSE open interest", nonnegative=True)
                if oi.is_integer():
                    try:
                        ltp = read_number(leg.get("lastPrice"), "NSE premium", positive=True)
                    except DataError:
                        ltp = None
                    rows.append({"expiry": expiry, "strike": strike, "side": kind,
                                 "instrument_key": key, "oi": int(oi), "ltp": ltp})
        if not rows:
            raise ProviderError("NSE_CHAIN_HAS_NO_VERIFIED_CONTRACTS")
        return oi_sample(rows, expiry, at, source="NSE")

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


def nearby_oi_pivots(grid, close, closing):
    """Keep nearby paired concentrations on either side of the prior close."""
    pivots = []
    for strike in option_window(grid, close):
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
    context, signal = {"state": "COLLECTING_OPENING_BASELINE"}, None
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
            context, signal = {"state": "DATA_GAP", "through": at.isoformat()}, None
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
        signal = signals[0] if signals else None
        before_previous = previous
        previous = bar
    return context, signal if signal and timestamp(signal["at"]) == through else None


def side_key(move: tuple, close: float) -> float:
    side, level, _, kind, _ = move
    return -abs(level.price - close) if kind == "DOUBLE_REJECTION" else side * level.price


def option_window(grid: list[float], spot: float) -> list[float]:
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    atm = atm_index(grid, spot)
    return grid[max(0, atm - 2):atm + 3]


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
                "instrument_key": row["instrument_key"], "bid": row.get("bid"), "ask": row.get("ask")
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
OI_THRESHOLD = 1.9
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
        if change > 0:
            flow = "BUYING_BUILDUP" if price_change > 0 else "WRITING_BUILDUP" if price_change < 0 else None
        elif change < 0:
            flow = "WRITING_UNWIND" if price_change > 0 else "BUYING_UNWIND" if price_change < 0 else None
        else:
            flow = None
        if flow:
            premium_flow[leg] = {"inference": flow, "premium_change": price_change}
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


def option_candidates(contracts, grid, spot, side):
    if len(option_window(grid, spot)) != 5:
        return []
    index = atm_index(grid, spot)
    option_type = "CE" if side == 1 else "PE"
    listed = {c["strike_price"]: c for c in contracts if c["instrument_type"] == option_type}
    return [(grid[index - side * offset], grid[index - side * (offset - 1)],
             listed.get(grid[index - side * offset])) for offset in (1, 2)]


def directional_oi(row, side):
    return side * row.get("CE", 0) < 0 < side * row.get("PE", 0)


def paired_oi(sample, strike):
    legs = (sample or {}).get("legs", {})
    return {leg: legs[f"{strike:.1f}:{leg}"][1] for leg in ("CE", "PE") if f"{strike:.1f}:{leg}" in legs}


def oi_boundary_breaks(context, through, spot, grid, window, previous, changes, mapping=None):
    close, before = context.get("close"), context.get("previous_close")
    if close is None or before is None:
        return []
    mapping = mapping or {}
    pivots = mapping.get("nearby_pivots")
    if pivots is None and mapping.get("prior"):
        closing = {(row["price"], row["side"]): row["closing_oi"] for row in mapping.get("scores", [])}
        pivots = nearby_oi_pivots(grid, mapping["prior"][4], closing)
    known = {row["price"]: row for row in pivots or ()}
    setups = []
    for strike in window:
        side = 1 if before <= strike < min(spot, close) else -1 if max(spot, close) < strike <= before else 0
        if not side:
            continue
        wall, opposite = ("CE", "PE") if side > 0 else ("PE", "CE")
        oi = paired_oi(previous, strike)
        live_barrier = len(oi) == 2 and oi[wall] > oi[opposite]
        pivot = known.get(strike)
        # A close across an established pivot can fail from either side. Require
        # a prior close strictly on the other side for this additional route.
        first_break = len(oi) == 2 and pivot and side * (before - strike) < 0
        if not live_barrier and not first_break:
            continue
        setup = {"id": f"{through.isoformat()}:{side}", "at": through.isoformat(),
                 "side": side, "kind": "CONTINUATION", "level": strike,
                 "level_label": "LIVE_OI_BOUNDARY" if live_barrier else "PREOPEN_OI_PIVOT",
                 "scenario": "CONTINUOUS_BULLISH" if side > 0 else "CONTINUOUS_BEARISH",
                 "structure_at": (through - THREE).isoformat()}
        if not live_barrier:
            setup["preopen_pivot"] = pivot
            ahead = [price for price in known if side * (price - strike) > 0]
            if ahead:
                setup["next_preopen_pivot"] = min(ahead, key=lambda value: side * value)
        if breached_level_oi(setup, grid, window, changes):
            setups.append(setup)
    return setups


def entry_oi(changes, strike, adjacent, side, reversal):
    key, near = changes.get(strike, {}), changes.get(adjacent, {})
    if reversal:
        leg = "PE" if side == 1 else "CE"
        return key.get(leg, 0) >= OI_THRESHOLD and near.get(leg, 0) > 0
    unwind = "CE" if side == 1 else "PE"
    return (directional_oi(key, side) and directional_oi(near, side)
            and key[unwind] <= -OI_THRESHOLD)


def breached_level_oi(signal, grid, window, changes):
    """Qualify continuation at the breached spot level before choosing a contract."""
    if signal["kind"] not in {"CONTINUATION", "OI_LED_CONTINUATION"}:
        return None
    side = signal["side"]
    key = min(grid, key=lambda value: (abs(value - signal["level"]), value))
    if key not in window:
        return None
    at = window.index(key)
    adjacent = window[max(0, at - 1):at] + window[at + 1:at + 2]
    for strike in adjacent:
        if entry_oi(changes, key, strike, side, reversal=False):
            return {"key_strike": key, "key_change_pct": changes[key],
                    "adjacent_strike": strike, "adjacent_change_pct": changes[strike]}
    return None


def reversal_price_evidence(signal, context, spot, grid, changes, layered_oi):
    side = signal["side"]
    # Measure the recovery against the excursion from this candle's open
    # to its rejection extreme. Use the live spot to include the latest move.
    opened = signal.get("retest_open", context["open"])
    midpoint = (opened + signal["retest_extreme"]) / 2
    evidence = {"retest_open": opened, "retest_midpoint": midpoint, "live_spot": spot}
    close = context.get("close", spot)
    distance = min(side * (close - signal["level"]), side * (spot - signal["level"]))
    zone_width = context.get("level_zone_width")
    clear_rejection = layered_oi and zone_width is not None and distance > zone_width
    levels = [candidate["level"] for candidate in context.get("price_candidates", ())
              if candidate["kind"] == "CONTINUATION" and candidate["side"] == -side]
    if "recovery_level" in signal:
        levels.append(signal["recovery_level"])
    level = max(levels, key=lambda value: side * value, default=None)
    if (level is not None and min(side * (close - level), side * (spot - level)) <= 0
            and not clear_rejection):
        evidence["unreclaimed_break"] = level
        return "OPPOSING_BREAK_NOT_RECLAIMED", evidence
    # If the live recovery is still short of the midpoint, require independently
    # observed price rejection: a failed probe through the edge and a fresh move
    # away from the completed close. Layered OI can confirm that price evidence.
    extreme = signal.get("invalidation", signal["retest_extreme"])
    failed_probe = side * (extreme - signal["level"]) < 0 and side * (spot - close) > 0
    if side * (spot - midpoint) < 0 and not (clear_rejection or (layered_oi and failed_probe)):
        return "RETEST_HAS_NOT_RECOVERED", evidence

    # A candle can bounce off one level and reject the level in its path.
    # Require that opposing test to clear, or its OI to support the reversal.
    facing = "RESISTANCE" if side > 0 else "SUPPORT"
    for test in context["tests"]:
        level, extreme = test["level"], test["extreme"]
        if (test["role"] != facing or side * (extreme - level) < 0
                or side * (spot - extreme) > 0):
            continue
        strike = min(grid, key=lambda value: abs(value - level))
        change = changes.get(strike, {})
        if not directional_oi(change, side):
            evidence.update(opposing_level=level, opposing_extreme=extreme,
                            opposing_strike=strike, opposing_change_pct=change)
            return "OPPOSING_REJECTION_STILL_ACTIVE", evidence
    return None, evidence


def wick_retest_oi(side, spot, level_strike, window, changes, between):
    """Read OI at the retest, its neighbor, and the first strike in the path."""
    defending = "PE" if side > 0 else "CE"
    opposing = "CE" if side > 0 else "PE"
    current = changes.get(level_strike, {})
    paired = between.get(level_strike, {})
    if (paired.get(defending, 0) < OI_THRESHOLD or not directional_oi(paired, side)
            or current.get(opposing, 0) >= 0 or current.get(defending, 0) <= current[opposing]):
        return None
    behind = [strike for strike in window if side * (strike - level_strike) < 0]
    ahead = [strike for strike in window if side * (strike - spot) > 0]
    if not behind or not ahead:
        return None
    adjacent = min(behind, key=lambda strike: abs(strike - level_strike))
    forward = min(ahead, key=lambda strike: abs(strike - spot))
    if not directional_oi(between.get(adjacent, {}), side) or not directional_oi(changes[forward], side):
        return None
    return {"defense_at_key": paired, "adjacent_strike": adjacent,
            "adjacent_between_tests_pct": between[adjacent], "path_strike": forward,
            "path_change_pct": changes[forward]}


def layered_continuation(side, spot, window, grid, mapping, sample, changes, earlier):
    """Look for defense behind spot and persistent easing at the nearest obstacle."""
    defending = "PE" if side > 0 else "CE"
    opposing = "CE" if side > 0 else "PE"

    def oi(strike, leg):
        return sample["legs"][f"{strike:.1f}:{leg}"][1]

    behind = sorted((k for k in window if side * (spot - k) >= 0),
                    key=lambda k: abs(spot - k))
    support = next((k for k in behind if oi(k, defending) > oi(k, opposing)
                    and changes[k][defending] >= 0), None)
    ahead = sorted((k for k in window if side * (k - spot) > 0),
                   key=lambda k: abs(k - spot))
    role = "RESISTANCE" if side > 0 else "SUPPORT"
    mapped = {min(grid, key=lambda k: abs(k - level.price))
              for level in market_levels(mapping)
              if level.role == role and side * (level.price - spot) > 0}
    obstacle = next((k for k in ahead if k in mapped or oi(k, opposing) > oi(k, defending)),
                    ahead[0] if ahead else None)
    if (support is None or obstacle is None
            or not directional_oi(changes[obstacle], side)
            or not directional_oi(earlier.get(obstacle, {}), side)):
        return None
    return {"defense_strike": support, "obstacle_strike": obstacle,
            "defense_oi": {leg: oi(support, leg) for leg in ("CE", "PE")},
            "obstacle_change_pct": changes[obstacle],
            "prior_obstacle_change_pct": earlier[obstacle]}


def watch_key(side, family, level):
    return f"{side}:{family}:{level:g}"


def watch_identity(sample, strike):
    legs = sample.get("legs", {})
    return [(legs.get(f"{strike:.1f}:{side}") or [None])[0] for side in ("CE", "PE")]


def watch_record(through, expiry, sample, spot_at, level, strike, side, evidence,
                 *, signal=None, confirmed=False):
    return {
        "side": side, "level": level, "strike": strike, "expiry": expiry,
        "source": sample.get("source", "UPSTOX"), "instruments": watch_identity(sample, strike),
        "armed_at": through.isoformat(), "last_seen": through.isoformat(),
        "last_supported": through.isoformat(), "seen_at": spot_at.isoformat(),
        "confirmed_at": through.isoformat() if confirmed else None,
        "oi": evidence, "signal": signal,
    }


def migrate_legacy_watches(watches):
    """Keep the evidence and age of watches persisted by v146.1.4."""
    for side in ("1", "-1"):
        old = watches.pop(side, None)
        if old:
            strike = old["oi"]["obstacle_strike"]
            watches.setdefault(watch_key(int(side), "BREAK", strike), {
                "side": int(side), "level": strike, "strike": strike, "oi": old["oi"],
                "armed_at": old["armed_at"], "last_seen": old["slot"], "last_supported": old["slot"],
                "expiry": old["expiry"], "source": old["source"], "seen_at": old["seen_at"],
                "confirmed_at": None, "signal": None,
            })


def advance_directional_watches(state, context, opens, through, expiry, spot_reading,
                                grid, window, sample, changes, earlier):
    """Retain comparable setup evidence until execution or explicit invalidation."""
    if through <= opens:
        return [], {}
    watches = state.setdefault("setup_watches", {})
    migrate_legacy_watches(watches)
    source = sample.get("source", "UPSTOX")
    triggers, audit = [], {}
    full_pair = len(window) == 5 and all(len(changes.get(k, {})) == 2 for k in window)
    if spot_reading:
        spot, spot_at = spot_reading
    for key, watch in list(watches.items()):
        if through < timestamp(watch["last_seen"]):
            continue
        side, level, strike = watch["side"], watch["level"], watch["strike"]
        signal = watch["signal"]
        confirmed = watch["confirmed_at"]
        close = context.get("close")
        delta = changes.get(strike, {})
        aligned = directional_oi(delta, side)
        cancellation = None
        if expiry != watch["expiry"] or (sample and source != watch["source"]):
            cancellation = "EXPIRY_OR_SOURCE_CHANGED"
        elif full_pair and strike in window and "instruments" in watch and (
                watch["instruments"] != watch_identity(sample, strike)):
            cancellation = "WATCH_INSTRUMENTS_CHANGED"
        elif through > timestamp(watch["last_seen"]) + THREE or context.get("state") == "DATA_GAP":
            cancellation = "SCAN_OR_CANDLE_GAP"
        elif confirmed and through > timestamp(confirmed) + THREE:
            cancellation = "CONFIRMED_ENTRY_WINDOW_ENDED"
        elif directional_oi(delta, -side):
            cancellation = "OPPOSING_OI"
        elif confirmed and close is not None and side * (close - level) <= 0:
            cancellation = "CONFIRMED_LEVEL_RECLAIMED"
        elif spot_reading and not signal and side * (spot - watch["oi"]["defense_strike"]) < 0:
            cancellation = "DEFENSE_BROKEN"
        elif signal and signal["kind"] in REVERSAL_KINDS and close is not None and (
                side * (close - signal["invalidation"]) < 0):
            cancellation = "REJECTION_INVALIDATED"
        elif not aligned and through > timestamp(watch["last_supported"]) + 2 * THREE:
            cancellation = "OI_EVIDENCE_EXPIRED"
        if cancellation:
            audit[key] = {"status": "INVALIDATED", "reason": cancellation, "watch": watch}
            del watches[key]
            continue
        if not spot_reading or not full_pair or close is None or strike not in window:
            audit[key] = {"status": "WAITING_FOR_COMPARABLE_INPUTS", "watch": watch}
            continue
        watch.setdefault("instruments", watch_identity(sample, strike))
        index = grid.index(strike)
        neighbors = grid[max(0, index - 1):index] + grid[index + 1:index + 2]
        adjacent = next((n for n in neighbors if directional_oi(changes.get(n, {}), side)), None)
        relative = side * (delta["PE"] - delta["CE"])
        mixed = relative > 0 and adjacent is not None
        neutral = delta["PE"] == delta["CE"] == 0
        supportive = aligned or mixed or (neutral and through <= timestamp(watch["last_supported"]) + THREE)
        if aligned:
            watch["last_supported"] = through.isoformat()
        watch["last_seen"] = through.isoformat()
        if not supportive:
            audit[key] = {"status": "WAITING_FOR_OI_CONFIRMATION", "watch": watch}
            continue
        if side * (spot - level) <= 0 or side * (close - level) <= 0:
            audit[key] = {"status": "WATCHING", "watch": watch}
            continue
        if signal and signal["kind"] in REVERSAL_KINDS:
            blocked, evidence = reversal_price_evidence(signal, context, spot, grid, changes, None)
            if blocked == "OPPOSING_BREAK_NOT_RECLAIMED":
                signal["recovery_level"] = evidence["unreclaimed_break"]
            price_ready = not blocked and side * (spot - signal["retest_extreme"]) > 0
        else:
            adverse = context["low" if side > 0 else "high"]
            before = context.get("previous_close")
            price_ready = side * (spot - adverse) >= 0 and (
                confirmed or (before is not None and side * (before - level) <= 0)
                or side * (adverse - level) <= 0)
        if not price_ready:
            audit[key] = {"status": "WAITING_FOR_PRICE_CONFIRMATION", "watch": watch}
            continue
        if not confirmed and spot_at <= timestamp(watch["seen_at"]):
            continue
        watch["confirmed_at"] = confirmed or through.isoformat()
        candidate = dict(signal) if signal else {
            "side": side, "kind": "WATCHED_LEVEL_BREAK", "level": level,
            "level_label": "CONFIRMED_OI_WATCH", "structure_at": watch["armed_at"],
            "scenario": "CONTINUOUS_BULLISH" if side > 0 else "CONTINUOUS_BEARISH",
        }
        candidate.update(id=f"{through.isoformat()}:{side}", at=through.isoformat(),
                         watch_key=key, watch_oi=watch["oi"], retained_price=bool(confirmed))
        triggers.append(candidate)
        audit[key] = {"status": "TRIGGERED", "watch": watch,
                      "oi_confirmation": "DIRECTIONAL" if aligned else "RELATIVE" if mixed else "NEUTRAL",
                      "confirming_adjacent_strike": adjacent, "current_change_pct": delta}

    if full_pair and spot_reading and context.get("state") != "DATA_GAP":
        for side in (1, -1):
            evidence = layered_continuation(side, spot, window, grid, state["map"], sample, changes, earlier)
            if not evidence:
                continue
            level = evidence["obstacle_strike"]
            key = watch_key(side, "BREAK", level)
            if key not in watches:
                watches[key] = watch_record(through, expiry, sample, spot_at, level, level, side, evidence)
                audit.setdefault(key, {"status": "WATCHING", "watch": watches[key]})
    return triggers, audit


def remember_qualified_setup(state, signal, evidence, grid, window, through, expiry, sample, spot_at,
                              *, confirmed):
    side, level = signal["side"], signal["level"]
    family = "RETEST" if signal["kind"] in REVERSAL_KINDS else "BREAK"
    key = signal.get("watch_key") or watch_key(side, family, level)
    strike = min(grid, key=lambda k: abs(k - level))
    if strike not in window:
        return None
    watches = state["setup_watches"]
    old = watches.get(key)
    if old is None:
        watches[key] = watch_record(through, expiry, sample, spot_at, level, strike, side,
                                    evidence, signal=dict(signal), confirmed=confirmed)
    else:
        if confirmed and old["confirmed_at"] is None:
            old["confirmed_at"] = through.isoformat()
        original = old["signal"]
        if (original and "recovery_level" in signal and original["structure_at"] == signal["structure_at"]):
            level = signal["recovery_level"]
            original["recovery_level"] = max(level, original.get("recovery_level", level),
                                             key=lambda value: side * value)
    return key


def opening_continuation(context, bars, through, mapping, spot):
    side = context.get("trend_side", 0)
    recent = [bar for bar in bars if through - THREE <= bar.start < through]
    if not side or context["state"] == "SIDEWAYS" or not recent or not mapping:
        return None
    low, high = min(b.low for b in recent), max(b.high for b in recent)
    levels = [level for level in market_levels(mapping) if low <= level.price <= high]
    if not levels:
        return None
    level = min(levels, key=lambda item: abs(item.price - spot))
    if any(test["level"] == level.price and
           test["role"] == ("SUPPORT" if side < 0 else "RESISTANCE")
           for test in context.get("tests", [])):
        return None
    return {
        "id": f"{through.isoformat()}:{side}", "at": through.isoformat(),
        "side": side, "scenario": "CONTINUOUS_BULLISH" if side > 0 else "CONTINUOUS_BEARISH",
        "kind": "OI_LED_CONTINUATION", "level": level.price, "level_label": level.label,
        "invalidation": low if side > 0 else high,
        "structure_at": recent[0].start.isoformat(),
    }


def spot_objectives(side, spot, bars, mapping, window, changes, tested=(), sample=None):
    """Return known barriers in travel order, retaining the actual spot level."""
    role = "RESISTANCE" if side > 0 else "SUPPORT"
    levels = {level.price: level.label for level in market_levels(mapping) if level.role == role}
    # A mapped level cleared during this session can act as the opposite
    # barrier on a retest; one incidental one-minute wick does not set a target.
    if bars:
        extreme = min(bar.low for bar in bars) if side > 0 else max(bar.high for bar in bars)
        for level in market_levels(mapping):
            if level.role != role and side * (extreme - level.price) > 0:
                continue
            if level.role != role and side * (bars[-1].close - level.price) < 0:
                levels.setdefault(level.price, "RETEST_OF_MAPPED_" + level.label)
    barrier_leg = "CE" if side > 0 else "PE"
    opposing_leg = "PE" if side > 0 else "CE"
    for strike in window:
        if changes.get(strike, {}).get(barrier_leg, 0) >= OI_THRESHOLD:
            levels.setdefault(strike, "LIVE_OI_BARRIER")
    for test in tested:
        level = test["level"]
        if (test["role"] != role or side * (test["extreme"] - level) < 0
                or side * (level - spot) <= 0 or not window):
            continue
        strike = min(window, key=lambda value: abs(value - level))
        if abs(strike - level) > (mapping or {}).get("strike_step", 50) / 2:
            continue
        legs = (sample or {}).get("legs", {})
        defense = legs.get(f"{strike:.1f}:{barrier_leg}")
        opposite = legs.get(f"{strike:.1f}:{opposing_leg}")
        if defense and opposite and defense[1] > opposite[1] and not directional_oi(
                changes.get(strike, {}), side):
            levels.setdefault(level, "OI_DEFENDED_INTRADAY_TEST")
    result = []
    for level in sorted(levels, key=lambda value: side * value):
        distance = side * (level - spot)
        if distance <= 0:
            continue
        if result and abs(level - result[-1][0]) <= 2 * TARGET_RADIUS:
            continue
        result.append((level, levels[level]))
    return result


def defended_entry_objectives(side, spot, context, window, changes, earlier, sample, retest_oi):
    """Audit retested intraday edges and any price/OI evidence that weakens them."""
    role, defense, opposite = ("RESISTANCE", "CE", "PE") if side > 0 else ("SUPPORT", "PE", "CE")
    legs = sample.get("legs", {})
    extending = side * (spot - context.get("close", spot)) > 0
    objectives = []
    for test in context.get("defended_intraday", []):
        level = test["level"]
        if test["role"] != role or side * (level - spot) <= 0:
            continue
        strike = min(window, key=lambda value: abs(value - level))
        if abs(strike - level) > context["level_zone_width"]:
            continue
        defending = legs.get(f"{strike:.1f}:{defense}")
        opposing = legs.get(f"{strike:.1f}:{opposite}")
        if not defending or not opposing or defending[1] <= opposing[1]:
            continue
        latest_pct = changes.get(strike, {})
        previous_pct = earlier.get(strike, {})
        weakening = None
        if extending and directional_oi(latest_pct, side):
            if directional_oi(previous_pct, side):
                weakening = "PRICE_EXTENSION_AND_PERSISTENT_OI"
            elif retest_oi and retest_oi["path_strike"] == strike:
                weakening = "PRICE_EXTENSION_AND_OI_ALONG_RETEST_PATH"
        objectives.append({**test, "oi_strike": strike, "weakening": weakening,
                           "defending_oi": defending[1], "opposing_oi": opposing[1],
                           "latest_pct": latest_pct, "previous_pct": previous_pct})
    return sorted(objectives, key=lambda row: side * row["level"])


def entry_objectives(side, spot, goals, window, sample, changes, earlier, mapping):
    """Use paired OI to keep the first barrier, including a large wall with flat OI."""
    wall, opposite = ("CE", "PE") if side > 0 else ("PE", "CE")
    levels = dict(goals)
    preopen = {level["price"] for level in (mapping or {}).get("nearby_levels", []) if level["side"] == wall}
    for strike in window:
        oi = paired_oi(sample, strike)
        if side * (strike - spot) > 0 and opposite in oi and oi.get(wall, 0) > oi[opposite]:
            levels.setdefault(strike, "PREOPEN_CONFIRMED_BY_LIVE_OI" if strike in preopen else "LIVE_OI_DOMINANCE")
    if not levels:
        return []
    ordered = sorted(levels, key=lambda level: side * level)
    first = ordered[0]
    rest = []
    for level in ordered[1:]:
        if side * (level - first) <= 2 * TARGET_RADIUS:
            continue
        strike = min(window, key=lambda value: abs(value - level))
        easing = directional_oi(changes.get(strike, {}), side) and directional_oi(earlier.get(strike, {}), side)
        if not easing or abs(strike - level) > TARGET_RADIUS:
            rest.append((level, levels[level]))
    return [(first, levels[first]), *rest]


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


def quote_entry(evidence, get_quotes, clock, through):
    for row in evidence["strike_checks"]:
        if row["reason"] != "AWAITING_FRESH_QUOTE":
            continue
        key = row["contract"]["instrument_key"]
        try:
            quote_result = get_quotes([key]).get(key)
        except FEED_ERRORS as exc:
            row.update(reason="QUOTE_FETCH_FAILED", error=str(exc))
            continue
        captured = clock()
        bid = quote_value(quote_result, "bid", through, captured)
        ask = quote_value(quote_result, "ask", through, captured)
        if not bid or not ask or bid[0] > ask[0]:
            row["reason"] = "QUOTE_INVALID_FOR_THIS_SCAN"
            continue
        row.update(reason="ELIGIBLE", bid=bid[0], ask=ask[0], quote_at=ask[1].isoformat())
        evidence["decision"] = "ELIGIBLE"
        return row
    evidence["decision"] = "NO_ELIGIBLE_STRIKE"
    return None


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


def evaluate(state, bars, opens, through, deadline, contracts, expiry, spot_quote,
             get_quotes, clock, chain_sample=None):
    now = clock()
    grid = grid_for(contracts)
    position = state["position"]
    spot_reading = quote_value(spot_quote, "last_price", through, now)
    spot = spot_reading[0] if spot_reading else None
    bid_reading = None
    errors = {}
    if position:
        key = position["instrument_key"]
        try:
            bid_reading = quote_value(get_quotes([key]).get(key), "bid", through, clock())
        except FEED_ERRORS as exc:
            errors["position_quote"] = str(exc)
    management = manage_live_position(state, bars, spot_reading, bid_reading, clock(), deadline, opens)
    runner_stop = audit_runner_stop(position, bid_reading)
    context, signal = price_event(bars, opens, through, state["map"])
    window = option_window(grid, spot) if spot is not None else []
    sample = chain_sample or {}
    source = sample.get("source", "UPSTOX")
    if sample and (sample["expiry"] != expiry or timestamp(sample["received_at"]) > now
                   or not snapshot_in_slot(sample, through)):
        errors["oi_snapshot"] = "SNAPSHOT_OUTSIDE_CURRENT_SCAN_OR_EXPIRY"
        sample = {}
    previous = chain_at(state["samples"], through - THREE, expiry, source)
    older = chain_at(state["samples"], through - 2 * THREE, expiry, source)
    changes = compare_chain(sample, previous, grid) if sample else {}
    earlier = compare_chain(previous, older, grid)
    oi = {"source": source if sample else None, "chain_received_at": sample.get("received_at"),
          "baseline_at": previous["received_at"] if previous else None,
          "older_at": older["received_at"] if older else None, "window": [
              strike_oi_evidence(strike, sample, previous, changes, earlier) for strike in window]}
    result = {"at": now.isoformat(), "spot": spot, "market": context, "price_event": signal,
              "selected_expiry": expiry,
              "expected_through": through.isoformat(), "oi_update": oi,
              "position_action": management, "decision_errors": errors}
    if runner_stop is not None:
        result["runner_stop"] = runner_stop
    missing = through > opens and bool(minutes_for(through) - {bar.start for bar in bars})
    exited = management["action"] == "EXIT"
    if exited:
        state["setup_watches"].clear()
    watch_triggers, watch_audit = advance_directional_watches(
        state, context, opens, through, expiry, None if missing else spot_reading,
        grid, window, sample, changes, earlier,
    ) if now < deadline else ([], {})
    if watch_audit:
        result["setup_watch"] = watch_audit
    reverse_after_exit = (
        exited and spot_reading and management.get("observed_at")
        and timestamp(management["observed_at"]) <= through <= spot_reading[1]
        and management["reason"] not in ("SESSION_EXIT", "SESSION_EXIT_UNRESOLVED_INTERVAL")
    )
    if exited and not reverse_after_exit:
        return {**result, "decision": "POSITION_CLOSED"}
    held = state["position"]
    if held:
        if management["action"] != "HOLD":
            return {**result, "decision": "POSITION_EVENT_UNRESOLVED"}
        if not held.get("target1_hit"):
            return {**result, "decision": "POSITION_OPEN"}
        if held["expiry"] == expiry:
            revision_bid = None
            if runner_stop and runner_stop["bid_at"]:
                revision_bid = (runner_stop["observed_bid"], timestamp(runner_stop["bid_at"]))
            result["runner_adjustment"] = adjust_runner(state, bars, through, grid, spot,
                                                         changes, earlier, clock(), context, sample,
                                                         bid_reading=revision_bid)

    def skip_entry(reason):
        if held:
            return {**result, "decision": "POSITION_OPEN", "opposing_setup_status": reason}
        return {**result, "decision": reason}

    if now >= deadline or through == opens or missing or spot is None:
        return skip_entry("ENTRY_INPUTS_NOT_READY")
    if expiry is None or expiry < through.date().isoformat():
        return skip_entry("NO_LISTED_NIFTY_EXPIRY")
    if len(window) != 5 or any(len(changes.get(strike, {})) != 2 for strike in window):
        return skip_entry("COMPLETE_FIVE_STRIKE_OI_PAIR_REQUIRED")
    candidates = context.get("price_candidates", [])
    early = opening_continuation(context, bars, through, state["map"], spot)
    ordered_setups = [row for row in candidates if row["kind"] == "DOUBLE_REJECTION"]
    ordered_setups.extend(row for row in candidates if row["kind"] == "CONTINUATION")
    ordered_setups.extend(oi_boundary_breaks(context, through, spot, grid, window, previous, changes, state["map"]))
    trend = context.get("trend_side", 0)
    layered = (layered_continuation(trend, spot, window, grid, state["map"], sample, changes, earlier)
               if trend and context["state"] != "SIDEWAYS" else None)
    if early and not any(row["side"] == early["side"] for row in ordered_setups):
        ordered_setups.append(early)
    if layered and not any(row["side"] == trend for row in ordered_setups):
        recent = [bar for bar in bars if through - THREE <= bar.start < through]
        facing = "RESISTANCE" if trend > 0 else "SUPPORT"
        if not any(test["role"] == facing for test in context["tests"]):
            ordered_setups.append({
                "id": f"{through.isoformat()}:{trend}", "at": through.isoformat(),
                "side": trend, "scenario": "CONTINUOUS_BULLISH" if trend > 0 else "CONTINUOUS_BEARISH",
                "kind": "LAYERED_OI_CONTINUATION", "level": layered["obstacle_strike"],
                "level_label": "NEAREST_OI_OBSTACLE",
                "invalidation": min(b.low for b in recent) if trend > 0 else max(b.high for b in recent),
                "structure_at": (through - THREE).isoformat(),
            })
    ordered_setups.extend(row for row in candidates if row["kind"] == "WICK_RETEST")
    ordered_setups.extend(watch_triggers)
    if exited:
        # A same-scan flip needs its own completed opposite rejection and a
        # spot quote observed after the exit. A position exit is never a signal.
        ordered_setups = [row for row in ordered_setups if row["kind"] in REVERSAL_KINDS
                          and row["side"] == -position["side"]]
    if held:
        ordered_setups = [row for row in ordered_setups if row["side"] == -held["side"]]
    if not ordered_setups:
        if held:
            return skip_entry("NO_OPPOSING_PRICE_SETUP")
        return {**result, "decision": "POSITION_CLOSED" if exited else "WATCHING_LEVELS"}
    closed = [bar for bar in bars if bar.start + MINUTE <= through]
    evaluated = []
    qualified = []
    for signal in ordered_setups:
        side = signal["side"]
        stop = round(spot - side * INITIAL_SPOT_RISK, 2)
        structure = signal["structure_at"]
        last = state.get("last_v144_setup")
        last_exit = state.get("last_v144_exit")
        rejection = signal["kind"] in REVERSAL_KINDS
        if rejection and "recovery_level" not in signal:
            watch = state["setup_watches"].get(watch_key(side, "RETEST", signal["level"]))
            saved = watch["signal"] if watch else None
            if saved and saved["structure_at"] == structure and "recovery_level" in saved:
                signal = {**signal, "recovery_level": saved["recovery_level"]}
        evidence = {"signal": signal, "strike_checks": []}
        evaluated.append(evidence)
        same_level = last and last["side"] == side and last["level"] == signal["level"]
        reused = same_level and (
            structure <= last["structure"]
            or (last_exit and last_exit["side"] == side
                and timestamp(structure) <= timestamp(last_exit["at"]))
        )
        if signal["id"] in state["consumed"] or reused:
            evidence["decision"] = "SETUP_ALREADY_TRADED"
            continue
        if not rejection and "close" in context:
            level = signal["level"]
            adverse = context["low" if side > 0 else "high"]
            if side * (spot - level) <= 0 or side * (spot - adverse) < 0:
                evidence["decision"] = "INTRADAY_BREAK_RECLAIMED"
                continue
            boundary_confirmed = (signal["kind"] == "CONTINUATION" or signal.get("watch_key")
                                  or side * (adverse - level) <= 0)
            if side * (context["close"] - level) <= 0 or not boundary_confirmed:
                evidence["decision"] = "WAITING_FOR_COMPLETED_BOUNDARY_BREAK"
                continue
        if rejection and (side * (spot - signal["level"]) <= 0
                          or side * (spot - signal["retest_extreme"]) <= 0):
            evidence["decision"] = "REJECTION_RECLAIMED"
            continue
        retest_oi = None
        if rejection:
            key = min(grid, key=lambda strike: abs(strike - signal["level"]))
            defending_leg = "PE" if side > 0 else "CE"
            first = chain_at(state["samples"], timestamp(signal["first_test"]), expiry, source)
            between_tests = compare_chain(sample, first, window)
            retest_oi = wick_retest_oi(side, spot, key, window, changes, between_tests)
            evidence["rejection_oi"] = {
                "first_test_snapshot": first["received_at"] if first else None,
                "key_strike": key, "between_tests_pct": between_tests.get(key, {}),
                "latest_pct": changes.get(key, {}),
                "indicative_premium_flow": strike_oi_evidence(
                    key, sample, previous, changes, earlier)["indicative_premium_flow"],
                "support_across_levels": retest_oi,
            }
            blocked, price_evidence = reversal_price_evidence(
                signal, context, spot, grid, changes, retest_oi)
            evidence["reversal_price"] = price_evidence
            if blocked:
                evidence["decision"] = blocked
                index = grid.index(key)
                nearest = grid[max(0, index - 1):index] + grid[index + 1:index + 2]
                key_oi = paired_oi(sample, key)
                opposite = "CE" if side > 0 else "PE"
                local_defense = (abs(signal["retest_extreme"] - signal["level"]) <= TARGET_RADIUS
                        and key_oi.get(defending_leg, 0) > key_oi.get(opposite, 0)
                        and between_tests.get(key, {}).get(defending_leg, 0) > 0
                        and any(entry_oi(changes, key, k, side, False) for k in nearest))
                if (blocked in {"RETEST_HAS_NOT_RECOVERED", "OPPOSING_BREAK_NOT_RECLAIMED"}
                        and not held and not exited and (local_defense or retest_oi)):
                    pending = {**signal, "retest_open": context["open"]}
                    if "unreclaimed_break" in price_evidence:
                        pending["recovery_level"] = price_evidence["unreclaimed_break"]
                    watch = remember_qualified_setup(state, pending, {"retest_key": key}, grid, window,
                                                     through, expiry, sample, spot_reading[1], confirmed=False)
                    if watch:
                        trace = result.setdefault("setup_watch", {}).setdefault(watch, {})
                        trace.update(status="WATCHING_REJECTION", watch=state["setup_watches"][watch])
                continue
            if not retest_oi and not signal.get("watch_oi") and (changes.get(key, {}).get(defending_leg, 0) <= 0
                    or between_tests.get(key, {}).get(defending_leg, 0) <= 0):
                evidence["decision"] = "RETEST_LEVEL_OI_NOT_DEFENDING"
                continue
        goals = spot_objectives(side, spot, closed, state["map"], window, changes,
                                context["tests"], sample)
        if retest_oi:
            path = retest_oi["path_strike"]
            if not goals or side * (path - goals[0][0]) < 0:
                goals = [(path, "FIRST_RETEST_PATH_STRIKE"), *[
                    goal for goal in goals if abs(path - goal[0]) > 2 * TARGET_RADIUS
                ]]
        goals = entry_objectives(side, spot, goals, window, sample, changes, earlier, state["map"])
        checkpoint = signal.get("next_preopen_pivot")
        if checkpoint is not None and (not goals or side * (checkpoint - goals[0][0]) < 0):
            # The next known checkpoint bounds a first break of a pre-open pivot.
            # Keep it for entry RR even if price has already run past it.
            goals = [(checkpoint, "NEXT_PREOPEN_PIVOT"), *[
                goal for goal in goals if side * (goal[0] - checkpoint) > 2 * TARGET_RADIUS
            ]]
        defended = defended_entry_objectives(side, spot, context, window, changes, earlier, sample, retest_oi)
        if defended:
            evidence["defended_intraday_objectives"] = defended
            edge = next((row["level"] for row in defended if not row["weakening"]), None)
            if edge is not None and (not goals or side * (edge - goals[0][0]) <= 0):
                goals = [(edge, "OI_DEFENDED_INTRADAY_RANGE"), *[
                    goal for goal in goals if side * (goal[0] - edge) > 2 * TARGET_RADIUS
                ]]
        if not goals:
            evidence["decision"] = "NO_VERIFIED_SPOT_OBJECTIVE"
            continue
        target, target_source = goals[0]
        target2, target2_source = goals[1] if len(goals) > 1 else (None, None)
        evidence["objectives"] = [{"spot": level, "source": label} for level, label in goals[:2]]
        # A growing wall makes T1 nearer. When that pressure also appears at
        # the next distinct level ahead, a reversal lacks an open path.
        barrier = "CE" if side > 0 else "PE"
        if rejection and len(goals) > 1:
            first_ahead = [min(grid, key=lambda strike: abs(strike - price))
                           for price, _ in goals[:2]]
            if all(directional_oi(changes.get(k, {}), -side)
                   and changes[k][barrier] >= OI_THRESHOLD for k in first_ahead):
                evidence["decision"] = "OPPOSING_OI_AT_SUCCESSIVE_OBJECTIVES"
                continue
        risk = INITIAL_SPOT_RISK
        reward = side * (target - spot)
        rr = reward / risk if risk > 0 else None
        evidence["risk"] = {"stop": stop, "target": target, "target2": target2,
                            "risk_points": risk, "room_points": reward, "reward_risk": rr}
        if rr is None or rr < ENTRY_RR:
            evidence["decision"] = "ENTRY_RR_BELOW_MINIMUM"
            continue
        if rejection and not retest_oi:
            key_oi = paired_oi(sample, key)
            other = "CE" if side > 0 else "PE"
            close = context.get("close", spot)
            distance = side * (signal["retest_extreme"] - signal["level"])
            if distance > TARGET_RADIUS or side * (close - signal["level"]) <= 0:
                evidence["decision"] = "RETEST_DID_NOT_REACH_DEFENDED_EDGE"
                continue
            if key_oi.get(defending_leg, 0) <= key_oi.get(other, 0):
                evidence["decision"] = "RETEST_DEFENSE_NOT_DOMINANT"
                continue
        elif not rejection and "previous_close" in context and context["previous_close"] is not None:
            prior = (state["map"] or {}).get("prior")
            reclaim = prior[3 if side > 0 else 2] if prior else None
            wall, other = ("CE", "PE") if side > 0 else ("PE", "CE")
            key = min(window, key=lambda value: abs(value - target))
            oi = paired_oi(sample, key)
            if (reclaim is not None and side * (context["previous_close"] - reclaim) < 0
                    and side * (context["close"] - reclaim) > 0 and abs(key - target) <= TARGET_RADIUS
                    and oi.get(wall, 0) > oi.get(other, 0)
                    and changes.get(key, {}).get(wall, 0) > 0 and earlier.get(key, {}).get(wall, 0) > 0):
                evidence["decision"] = "RECLAIM_FACING_STRENGTHENING_BARRIER"
                continue
        level_oi = breached_level_oi(signal, grid, window, changes)
        if level_oi:
            evidence["breached_level_oi"] = level_oi
        for strike, adjacent, contract in option_candidates(contracts, grid, spot, side):
            row = {"strike": strike, "adjacent": adjacent, "contract": contract}
            evidence["strike_checks"].append(row)
            direct = entry_oi(changes, strike, adjacent, side, rejection)
            supported = signal.get("watch_oi") or (layered if side == trend and not rejection else None)
            if not contract or not (direct or supported or level_oi or retest_oi):
                row["reason"] = "CONTRACT_OR_OI_DID_NOT_QUALIFY"
                continue
            row["oi_confirmation"] = (
                "RETEST_OI_ACROSS_LEVELS" if retest_oi else "DOUBLE_REJECTION" if rejection
                else "BREACHED_LEVEL_OI" if level_oi else "KEY_AND_ADJACENT" if direct else "LAYERED_OI")
            if supported:
                evidence["layered_oi"] = supported
            row["reason"] = "AWAITING_FRESH_QUOTE"
        if any(row["reason"] == "AWAITING_FRESH_QUOTE" for row in evidence["strike_checks"]):
            evidence["decision"] = "SETUP_QUALIFIED"
            qualified.append((evidence, target_source, target2_source))
        else:
            evidence["decision"] = "NO_ELIGIBLE_STRIKE"
    result["setup_checks"] = evaluated
    if held:
        if qualified:
            for evidence, _, _ in qualified:
                for strike in evidence["strike_checks"]:
                    if strike["reason"] == "AWAITING_FRESH_QUOTE":
                        strike["reason"] = "QUOTE_SKIPPED_WHILE_POSITION_OPEN"
            return skip_entry("QUALIFIED_SETUP_BLOCKED_BY_OPEN_RUNNER")
        return skip_entry("OPPOSING_SETUP_NOT_QUALIFIED")
    if len({row["signal"]["side"] for row, _, _ in qualified}) > 1:
        return {**result, "decision": "CONFLICTING_ELIGIBLE_DIRECTIONS"}
    selected = None
    for evidence, target_source, target2_source in qualified:
        selected = quote_entry(evidence, get_quotes, clock, through)
        if selected:
            break
    if selected is None:
        for attempt, _, _ in qualified:
            candidate = dict(attempt["signal"])
            if candidate["kind"] in REVERSAL_KINDS:
                candidate.setdefault("retest_open", context.get("open", spot))
            retained = remember_qualified_setup(state, candidate, {"quote_pending": True}, grid, window,
                                                through, expiry, sample, spot_reading[1], confirmed=True)
            if retained:
                trace = result.setdefault("setup_watch", {}).setdefault(retained, {})
                trace.update(status="WAITING_FOR_FRESH_QUOTE", watch=state["setup_watches"][retained])
        best = next((row for row in evaluated if row["strike_checks"]), None)
        if best is None:
            best = next((row for row in evaluated if row["decision"] == "ENTRY_RR_BELOW_MINIMUM"
                         and row["objectives"][0]["source"] == "OI_DEFENDED_INTRADAY_RANGE"), evaluated[0])
        result.update(price_event=best["signal"], risk=best.get("risk"), strike_checks=best["strike_checks"])
        if exited:
            return {**result, "decision": "POSITION_CLOSED", "next_setup_decision": best["decision"]}
        return {**result, "decision": best["decision"]}
    signal = evidence["signal"]
    target, target2 = evidence["risk"]["target"], evidence["risk"]["target2"]
    stop, rr = evidence["risk"]["stop"], evidence["risk"]["reward_risk"]
    side, structure = signal["side"], signal["structure_at"]
    result.update(price_event=signal, risk=evidence["risk"], strike_checks=evidence["strike_checks"])
    now = clock()
    if now >= deadline or decision_close(opens, now) != through:
        return {**result, "decision": "SIGNAL_WINDOW_ENDED"}
    cursor = now.replace(second=0, microsecond=0)
    if now > cursor:
        cursor += MINUTE
    position = {
        **selected["contract"], "id": signal["id"], "strike": selected["strike"], "side": side,
        "entry_spot": spot, "entry_ask": selected["ask"], "stop": stop,
        "initial_spot_stop": stop, "spot_stop_anchor_due": (through + THREE).isoformat(),
        "target": target, "target2": target2, "target_source": target_source,
        "target2_source": target2_source, "level": signal["level"], "scenario": signal["scenario"],
        "opened_at": now.isoformat(), "trigger_at": signal["at"],
        "monitored_through": cursor.isoformat(), "reward_risk": rr, "v144_plan": True, "fraction": 1.0,
    }
    state["position"] = position
    state["setup_watches"].clear()
    state["last_v144_setup"] = {"side": side, "level": signal["level"], "structure": structure}
    state["consumed"].append(signal["id"])
    alert = event_id(
        state, "ENTRY", signal["scenario"], position, now, spot=spot,
        option_quote=event_option_quote((selected["ask"], timestamp(selected["quote_at"])), "ASK"),
    )
    if signal.get("watch_key"):
        trace = result.setdefault("setup_watch", {}).setdefault(signal["watch_key"], {})
        trace.update(status="CONSUMED", position_id=position["id"], alert_id=alert)
    return {**result, "decision": "ENTRY", "selected_position": position, "alert_id": alert}


def adjust_runner(state, bars, through, grid, spot, changes, earlier, observed_at,
                  context=None, sample=None, *, bid_reading=None):
    position = state["position"]
    if spot is None or not changes or not earlier or not grid:
        return None
    side = position["side"]
    available = [b for b in bars if b.start in minutes_for(through)]
    if {bar.start for bar in available} != minutes_for(through):
        return None
    structure = min(b.low for b in available) if side > 0 else max(b.high for b in available)
    risk = side * (spot - structure)
    if risk <= 0:
        return None
    current = position.get("target2")
    active = position.get("target2_active_at")
    window = option_window(grid, spot)
    if len(window) != 5 or any(len(changes.get(strike, {})) != 2 for strike in window):
        return None

    def supports(target, comparison):
        strike = min(grid, key=lambda value: abs(value - target))
        return strike in window and directional_oi(comparison.get(strike, {}), side)

    if (current is not None and not active and side * (current - spot) > TARGET_RADIUS
            and supports(current, changes) and supports(current, earlier)):
        position["target2_active_at"] = observed_at.isoformat()
        strike = min(grid, key=lambda value: abs(value - current))
        return {"previous_t2": current, "new_t2": current, "reason": "T2_ACTIVATED",
                "oi_strike": strike, "oi_change_pct": changes[strike],
                "previous_oi_change_pct": earlier[strike],
                "active_at": position["target2_active_at"]}
    goals = spot_objectives(side, spot, available, state["map"], window, changes,
                            (context or {}).get("tests", ()), sample)
    blocked_extension = None
    for target, label in goals:
        if side * (target - position["target"]) <= TARGET_RADIUS:
            continue
        reward = side * (target - spot) - TARGET_RADIUS
        if reward <= 0 or target == current:
            continue
        farther = current is None or side * (target - current) > 0
        if not (supports(target, changes) and supports(target, earlier)):
            continue
        if farther and reward / risk < ENTRY_RR:
            continue
        if not farther and supports(current, changes):
            continue
        if farther and current is not None:
            # Require confirmation at the existing target before replacing it. Approach
            # within its strike's half-step, while the original alert can still fire.
            strike = min(grid, key=lambda value: abs(value - current))
            approach = [level for level in grid if side * (strike - level) > 0]
            approach_width = min((abs(strike - level) for level in approach), default=0) / 2
            distance = side * (current - spot)
            previous_close = (context or {}).get("previous_close")
            progress = previous_close is not None and side * (spot - previous_close) > 0
            original_oi = supports(current, changes) and supports(current, earlier)
            if not (TARGET_RADIUS < distance <= approach_width and progress and original_oi):
                if blocked_extension is None:
                    blocked_extension = {"reason": "T2_EXTENSION_WAITING_FOR_ORIGINAL_TARGET",
                                         "current_t2": current, "candidate_t2": target,
                                         "distance_to_original": distance, "approach_width": approach_width,
                                         "price_progress": progress, "original_oi_confirmed": original_oi}
                continue
        position.update(target2=target, target2_source=label, target2_active_at=observed_at.isoformat())
        position.pop("proposed_t2_touch", None)
        strike = min(grid, key=lambda value: abs(value - target))
        adjustment = {
            "previous_t2": current, "new_t2": target, "remaining_spot_rr": reward / risk,
            "remaining_spot_risk": risk, "remaining_spot_reward": reward,
            "oi_strike": strike, "oi_change_pct": changes[strike],
            "previous_oi_change_pct": earlier[strike], "active_at": position["target2_active_at"],
            "reason": "PERSISTENT_T2_OI" if farther else "NEARER_SPOT_OBSTACLE",
        }
        if current is not None:
            revision = position.get("target2_revision", 0) + 1
            position["target2_revision"] = revision
            adjustment["alert_id"] = event_id(
                state, "T2_REVISED", adjustment["reason"], position, observed_at, revision=revision,
                observed_at=observed_at.isoformat(), spot=spot, target2_adjustment=adjustment.copy(),
                option_quote=event_option_quote(bid_reading, "BID"),
            )
        return adjustment
    return blocked_extension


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
    if not preopen and position and (
        timestamp(position["opened_at"]).date() < today or started >= day_time(started, 15, 15)
    ):
        expiry_close = day_time(started, 15, 15)
        try:
            quote_row = api.quotes([INDEX]).get(INDEX)
            reading = quote_value(quote_row, "last_price", started.replace(second=0, microsecond=0), clock())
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
        action = manage_live_position(state, bars, reading, bid_reading, clock(), expiry_close, opens_at,
                                      cutoff_bid=cutoff_bid)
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
        return oi_sample(chain, expiry, clock())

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
            reading = quote_value(spot_quote, "last_price", through, clock())
            window = option_window(grid_for(contracts), reading[0]) if reading else []
            needed = {f"{strike:.1f}:{leg}" for strike in window for leg in ("CE", "PE")}
            current_incomplete = (not sample or bool(needed.difference(sample["legs"]))
                                  or not snapshot_in_slot(sample, through))
            primary_baseline = chain_at(state["samples"], through - THREE, expiry, "UPSTOX")
            primary_pair = compare_chain(sample, primary_baseline, window)
            baseline_incomplete = any(len(primary_pair.get(k, {})) != 2 for k in window)
            if current_incomplete or baseline_incomplete:
                primary_sample = sample
                try:
                    fallback = api.nse_chain(expiry, contracts, today)
                    received_at = timestamp(fallback["received_at"])
                    if received_at > clock() or not snapshot_in_slot(fallback, through):
                        raise ProviderError("NSE_CHAIN_NOT_FROM_CURRENT_SCAN")
                    if needed.difference(fallback["legs"]):
                        raise ProviderError("NSE_CHAIN_MISSING_OBSERVATION_LEGS")
                    baseline = chain_at(state["samples"], through - THREE, expiry, "NSE")
                    fallback_pair = compare_chain(fallback, baseline, window)
                    if baseline and all(len(fallback_pair.get(k, {})) == 2 for k in window):
                        sample = fallback
                    else:
                        remember_chain(state, fallback)
                        errors["nse_oi_baseline"] = "PREVIOUS_COMPARABLE_NSE_SNAPSHOT_MISSING"
                    if sample is fallback and primary_sample:
                        remember_chain(state, primary_sample)
                except FEED_ERRORS as exc:
                    errors["nse_oi"] = str(exc)
        result = evaluate(
            state, bars, opens, through, deadline, contracts, expiry,
            spot_quote, api.quotes, clock, sample,
        )
        if sample:
            remember_chain(state, sample)
        if map_future:
            store_map(*map_future.result())
            result["map_recovered_for_next_scan"] = state["map"] is not decision_map
    result["chain_received_at"] = sample["received_at"] if sample else None
    if result["decision"] == "NO_LISTED_NIFTY_EXPIRY" and "contracts" in errors:
        result["decision"] = "CONTRACTS_UNAVAILABLE"
    vix = quote_value(vix_quote, "last_price", through, clock())
    result["india_vix"] = {"value": vix[0], "at": vix[1].isoformat()} if vix else None
    result["map_session"] = decision_map["session"] if decision_map else None
    result["map_status"] = (
        "UNAVAILABLE" if not decision_map or not decision_map["levels"]
        else "PARTIAL" if decision_map["missing"] else "READY"
    )
    result["errors"] = errors
    return result


def remember_chain(state, sample):
    all_samples = state["samples"]
    source = sample.get("source", "UPSTOX")
    all_samples[:] = [row for row in all_samples if
                      (row.get("source", "UPSTOX"), row["received_at"])
                      != (source, sample["received_at"])]
    all_samples.append({key: value for key, value in sample.items() if key != "quotes"})


def save(path: Path, state: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".v145-", dir=path.parent)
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
        for predecessor in (144, 143):
            previous = path.with_name(path.name.replace("v145", f"v{predecessor}"))
            if previous == path or not previous.exists():
                continue
            with previous.open(encoding="utf-8") as stream:
                state = json.load(stream)
            fields = set(new_state(today)) - {"setup_watches"}
            if predecessor == 143:
                fields -= {"last_v144_setup", "last_v144_exit"}
            if (not isinstance(state, dict) or state.get("version") != f"{predecessor}.0.0"
                    or not fields <= state.keys()):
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
                or now - timestamp(item["created_at"]) > THREE
            ):
                item["status"] = "EXPIRED"
                continue
        item.update(status="CLAIMED", claim=token)


def format_alert(item):
    position = item["position"]
    contract = f'{position["strike"]:g} {position["instrument_type"]}'
    event_at = timestamp(item.get("observed_at", item["created_at"]))
    reason = item["reason"]
    kind = item["kind"]
    if reason in {"T2_REACHED", "SECOND_OBJECTIVE"}:
        kind = "T2"
    elif reason in {"PREMIUM_STOP", "SPOT_STOP", "STRUCTURAL_STOP",
                    "LATER_VERIFIED_SPOT_STOP", "LATER_VERIFIED_PREMIUM_STOP"}:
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
        if position.get("target2") is not None and not position.get("target2_active_at") and kind != "T2":
            target2 += " (proposed)"
        lines.extend([f"Nifty T1 Target Level: {level(position.get('target'))}",
                      f"Nifty T2 Target Level: {target2}"])
    if kind in {"ENTRY", "T1"}:
        initial = position.get("initial_spot_stop", position.get("stop"))
        lines.append(f"Initial SL Nifty Level: {level(initial)}")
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
        lines.append(f"Runner protection: {RUNNER_PREMIUM_RISK:g} points below the highest fresh bid after T1.")
    elif kind == "T2":
        lines.append("Adjust SL Nifty Level: Position closed at T2.")
    elif kind == "SL_REVISED":
        adjustment = item["spot_stop_adjustment"]
        lines.extend([
            f"Previous Nifty SL Level: {level(adjustment['previous_stop'])}",
            f"Revised Nifty SL Level: {level(adjustment['stop'])}",
            "Reason for Revision: Tightened after the next completed 3-minute NIFTY candle.",
        ])
    elif kind == "T2_REVISED":
        adjustment = item["target2_adjustment"]
        new_t2 = adjustment["new_t2"]
        side = position["side"]
        boundary = new_t2 - side * TARGET_RADIUS
        comparison = "at or above" if side > 0 else "at or below"
        stop = position.get("premium_stop")
        active_stop = (f"{level(stop)} option premium" if stop is not None
                       else f"{level(position.get('stop'))} NIFTY spot")
        explanation = ("Two consecutive supportive OI comparisons"
                       if reason == "PERSISTENT_T2_OI" else "Nearer spot obstacle with supportive OI")
        lines.extend([
            f"Previous Nifty T2 Target Level: {level(adjustment['previous_t2'])}",
            f"Revised Nifty T2 Target Level: {level(new_t2)}",
            f"T2 Alert Threshold: {comparison} {level(boundary)}",
            f"Active Runner SL: {active_stop}",
            f"Reason for Revision: {explanation}. Remaining spot RR {adjustment['remaining_spot_rr']:.2f}.",
        ])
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
        os.environ.get(name)
        for name in ("EMAIL_SENDER", "EMAIL_RECEIVER", "EMAIL_PASSWORD")
    )
    if not sender or not recipient or not password:
        raise ScannerError("SMTP_CREDENTIALS_MISSING")
    username = os.environ.get("EMAIL_USERNAME") or sender
    uncertain = False
    for item in pending:
        message = EmailMessage()
        message["From"], message["To"] = sender, recipient
        message["Message-ID"] = f'<{item["id"]}@{sender.rsplit("@", 1)[-1]}>'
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
        log = Path(os.environ.get("AUDIT_DIR", "audit")) / f"market_scan_v146_{mode}_{now.date()}.jsonl"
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
                recovered = restore_runner_peak(state["position"], log, now) if args.scan else None
                result = run_market(
                    state,
                    MarketData(os.environ.get("UPSTOX_ANALYTICS_TOKEN", "")),
                    args.preopen,
                )
                if mode == "live" and args.scan:
                    claim(state, token, datetime.now(IST))
                elif mode == "shadow":
                    state["outbox"].clear()
                if recovered:
                    result["runner_stop_recovery"] = recovered
            record = {"version": VERSION, "mode": mode, "at": now.isoformat(), **result}
            save(path, state)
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
