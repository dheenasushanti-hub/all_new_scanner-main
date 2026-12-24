"""NIFTY option alerts and timestamped replay. The decision engine has no I/O."""

from __future__ import annotations

import argparse
import copy
import json
import math
import os
import smtplib
import ssl
import sys
import tempfile
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from hashlib import sha256
from itertools import pairwise
from pathlib import Path
from statistics import median
from time import perf_counter
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

VERSION = "3.3.0-rc1"
STATE_SCHEMA = "145.0.0"
IST = timezone(timedelta(hours=5, minutes=30))
MINUTE = timedelta(minutes=1)
INTERVAL = 3 * MINUTE
INDEX = "NSE_INDEX|Nifty 50"
LEGS = ("CE", "PE")
V2_SCHEMA = 2
OPENING_REFERENCE_WING = 10


class ScannerError(RuntimeError):
    """An input, provider, or state dependency was unavailable."""


def timestamp(value: str | float) -> datetime:
    if isinstance(value, bool):
        raise TypeError("Invalid timestamp")
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, IST)
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return datetime.fromtimestamp(int(value) / 1000, IST)
    value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        raise ValueError("Timestamp requires a time zone")
    return value.astimezone(IST)


def instant(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=IST)


def number(value, *, minimum=None) -> float:
    if isinstance(value, bool):
        raise TypeError("Expected a number")
    result = float(value)
    if not math.isfinite(result) or minimum is not None and result < minimum:
        raise ValueError("Number is outside its valid range")
    return result


def optional(value, *, minimum=None) -> float | None:
    try:
        return number(value, minimum=minimum)
    except (TypeError, ValueError, OverflowError):
        return None


def open_interest_units(value, lot):
    units = optional(value, minimum=0)
    return int(units) if units is not None and units % lot == 0 else None


def fresh_greeks(row, slot, at):
    if not row.get("iv") or row.get("delta") is None or row.get("gamma") is None:
        return False
    if not (observed := row.get("greeks_at")):
        return True
    try:
        return max(slot, at - timedelta(seconds=Rules().fresh)) <= timestamp(observed) <= at
    except INPUT_ERRORS:
        return False


@dataclass(frozen=True)
class Bar:
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float

    def serialize(self) -> list:
        return [self.start.isoformat(), self.open, self.high, self.low, self.close, self.volume]


@dataclass(frozen=True)
class Reading:
    at: datetime
    price: float


def parse_bars(raw: list, before: datetime, since: datetime | None = None) -> list[Bar]:
    candles = {}
    for row in raw:
        at = timestamp(row[0])
        if at >= before or since is not None and at < since:
            continue
        o, h, low, c = (number(value, minimum=0.01) for value in row[1:5])
        volume = number(row[5], minimum=0) if len(row) > 5 else 0.0
        if low > min(o, c) or h < max(o, c):
            raise ScannerError("INVALID_CANDLE")
        bar = Bar(at, o, h, low, c, volume)
        if at in candles and candles[at] != bar:
            raise ScannerError("CONFLICTING_CANDLES")
        candles[at] = bar
    return [candles[t] for t in sorted(candles)]


def read_quote(raw: dict | None, field: str, lo: datetime, hi: datetime) -> Reading | None:
    try:
        at = timestamp(raw["timestamp"])
        price = number(raw[field], minimum=0.01)
    except (TypeError, KeyError, ValueError, OverflowError):
        return None
    return Reading(at, price) if lo <= at <= hi else None


def nearest(grid: list[float], spot: float) -> float:
    return min(grid, key=lambda k: (abs(k - spot), k))


INPUT_ERRORS = (ScannerError, ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError)


@dataclass(frozen=True)
class Option:
    key: str
    strike: float
    leg: str
    lot: int
    oi: float | None
    last: float | None
    bid: float | None
    ask: float | None
    volume: float | None
    iv: float | None
    delta: float | None
    gamma: float | None
    theta: float | None

    @classmethod
    def read(cls, row: dict) -> Option:
        key, leg = row["instrument_key"], row["side"]
        lot = number(row["lot_size"], minimum=1)
        if not isinstance(key, str) or not key or leg not in LEGS or not lot.is_integer():
            raise ScannerError("INVALID_CONTRACT")
        return cls(
            key,
            number(row["strike"], minimum=0.01),
            leg,
            int(lot),
            optional(row.get("oi"), minimum=0),
            optional(row.get("ltp"), minimum=0.01),
            optional(row.get("bid"), minimum=0.01),
            optional(row.get("ask"), minimum=0.01),
            optional(row.get("volume"), minimum=0),
            optional(row.get("iv"), minimum=0),
            optional(row.get("delta")),
            optional(row.get("gamma")),
            optional(row.get("theta")),
        )


@dataclass(frozen=True)
class Chain:
    at: datetime
    source: str
    expiry: str
    legs: dict[tuple[float, str], Option]

    @classmethod
    def read(cls, record: dict) -> Chain:
        legs = {}
        for item in record["rows"]:
            row = dict(zip(record["columns"], item, strict=True)) if isinstance(item, list) else item
            option = Option.read(row)
            identity = (option.strike, option.leg)
            if identity in legs:
                raise ScannerError("DUPLICATE_CHAIN_LEG")
            legs[identity] = option

        keys = [option.key for option in legs.values()]
        if len(set(keys)) != len(keys):
            raise ScannerError("DUPLICATE_INSTRUMENT_KEY")
        expiry = date.fromisoformat(record["expiry"]).isoformat()
        return cls(timestamp(record["received_at"]), record["source"], expiry, legs)

    @property
    def grid(self) -> list[float]:
        calls = {strike for strike, leg in self.legs if leg == "CE"}
        puts = {strike for strike, leg in self.legs if leg == "PE"}
        return sorted(calls & puts)


CHAIN_COLUMNS = (
    "instrument_key",
    "strike",
    "side",
    "lot_size",
    "oi",
    "ltp",
    "bid",
    "ask",
    "volume",
    "iv",
    "delta",
    "gamma",
    "theta",
    "tick_size",
    "raw_tick_size",
    "tick_unit",
    "greeks_at",
    "market_at",
    "vega",
    "theta_per_minute",
    "vega_per_pp",
)


def quote_fields(row: dict) -> dict:
    return {k: row[k] for k in ("timestamp", "last_price", "bid", "ask", "bid_size", "ask_size") if k in row}


class Feed:
    """Verified contract directory, option chain, candle and level-one reads."""

    def __init__(self, endpoint: str, token: str, source: str):
        location = urlsplit(endpoint)
        if (
            location.scheme != "https"
            or not location.hostname
            or location.username
            or location.password
            or location.query
            or location.fragment
            or not token
            or any(c in token for c in "\r\n")
        ):
            raise ScannerError(f"{source}_CONFIGURATION_INVALID")
        self.endpoint = endpoint.rstrip("/")
        self.token = token
        self.source = source

    def get(self, path: str, params: dict | None = None):
        return self.response(path, params)[0]

    def response(self, path: str, params: dict | None = None):
        address = self.endpoint + path + (f"?{urlencode(params)}" if params else "")
        request = Request(
            address,
            headers={
                "Accept": "application/json",
                "Cache-Control": "no-cache",
                "Authorization": f"Bearer {self.token}",
                "User-Agent": f"nifty-scanner/{VERSION}",
            },
        )

        class NoRedirect(HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None

        try:
            with build_opener(NoRedirect()).open(request, timeout=7) as response:
                age = response.headers.get("Age")
                data = json.load(response)
        except HTTPError as error:
            raise ScannerError(f"{self.source}_HTTP_{error.code}") from None
        except (URLError, OSError, ValueError):
            raise ScannerError(f"{self.source}_RESPONSE_UNAVAILABLE") from None
        if not isinstance(data, dict) or data.get("status") != "success" or "data" not in data:
            raise ScannerError(f"{self.source}_INVALID_RESPONSE")
        return data["data"], age

    def session(self, day: date) -> tuple[datetime, datetime] | None:
        sessions = self.get(f"/v2/market/timings/{day}")
        matches = set()
        for row in sessions:
            if row.get("exchange") == "NFO":
                opens, closes = map(timestamp, (row["start_time"], row["end_time"]))
                if opens.date() == day and opens < closes:
                    matches.add((opens, closes))
        if len(matches) > 1:
            raise ScannerError("MULTIPLE_NFO_SESSIONS")
        return next(iter(matches), None)

    def contracts(self, day: date) -> tuple[str, list[dict]]:
        data = self.get("/v2/option/contract", {"instrument_key": INDEX})
        rows = []
        for row in data:
            if row.get("underlying_key") != INDEX or row.get("instrument_type") not in LEGS:
                continue
            expiry = date.fromisoformat(row["expiry"])
            strike, lot = (
                optional(row.get("strike_price"), minimum=0.01),
                optional(row.get("lot_size"), minimum=1),
            )
            if expiry >= day and strike and lot and lot.is_integer() and row.get("instrument_key"):
                rows.append(
                    {
                        "expiry": expiry.isoformat(),
                        "side": row["instrument_type"],
                        "strike": strike,
                        "lot_size": int(lot),
                        "instrument_key": row["instrument_key"],
                        "tick_size": normalized_provider_tick(row),
                        "raw_tick_size": optional(row.get("tick_size"), minimum=0.000001),
                        "tick_unit": row.get("tick_size_unit"),
                    }
                )
        if not rows:
            raise ScannerError("NO_LISTED_NIFTY_EXPIRY")
        expiry = min(r["expiry"] for r in rows)
        return expiry, [r for r in rows if r["expiry"] == expiry]

    def chain(self, expiry: str, contracts: list[dict], clock: Callable[[], datetime]) -> dict:
        listed = {r["instrument_key"]: r for r in contracts}
        payload, cache_age = self.response("/v2/option/chain", {"instrument_key": INDEX, "expiry_date": expiry})
        received = clock()
        age = 0 if cache_age is None else optional(cache_age, minimum=0)
        if age is None:
            raise ScannerError("CHAIN_HTTP_AGE_INVALID")
        rows, duplicates = {}, set()
        for strike in payload:
            if strike.get("underlying_key") != INDEX or strike.get("expiry") != expiry:
                continue
            for leg, field in (("CE", "call_options"), ("PE", "put_options")):
                item = strike.get(field) or {}
                key = item.get("instrument_key")
                contract = listed.get(key)
                if not contract or contract["side"] != leg or contract["strike"] != strike.get("strike_price"):
                    continue
                if key in rows:
                    duplicates.add(key)
                market, greeks = item.get("market_data") or {}, item.get("option_greeks") or {}
                rows[key] = {
                    **contract,
                    "oi": open_interest_units(market.get("oi"), contract["lot_size"]),
                    "ltp": optional(market.get("ltp"), minimum=0.01),
                    "bid": optional(market.get("bid_price"), minimum=0.01),
                    "ask": optional(market.get("ask_price"), minimum=0.01),
                    "volume": optional(market.get("volume"), minimum=0),
                    "market_at": market.get("timestamp"),
                    "greeks_at": greeks.get("timestamp"),
                    "theta_per_minute": normalize_theta(greeks),
                    "vega_per_pp": normalize_vega(greeks),
                    **{k: optional(greeks.get(k)) for k in ("iv", "delta", "theta", "gamma", "vega")},
                }
        rows = [row for key, row in rows.items() if key not in duplicates]
        if not rows:
            raise ScannerError("EMPTY_CHAIN")
        fresh = []
        window_start = received - timedelta(seconds=Rules().fresh)
        for row in rows:
            value = row["market_at"]
            if value is None:
                if not age:
                    fresh.append(row)
                continue
            try:
                if window_start <= timestamp(value) <= received:
                    fresh.append(row)
            except INPUT_ERRORS:
                continue
        if not fresh:
            reason = "CACHED_CHAIN_MARKET_TIME_UNVERIFIED" if age else "STALE_OR_FUTURE_CHAIN_FIELDS"
            raise ScannerError(reason)
        rows = fresh
        dated = [timestamp(row["market_at"]) for row in rows if row["market_at"] is not None]
        return {
            "source": self.source,
            "expiry": expiry,
            "received_at": iso(received),
            **({"event_at": iso(min(dated))} if len(dated) == len(rows) else {}),
            "time_basis": "market_timestamp" if len(dated) == len(rows) else "receipt",
            "oi_basis": "OPTION_CHAIN",
            "http_age_seconds": age,
            "request_ok": True,
            "columns": list(CHAIN_COLUMNS),
            "rows": [[row[k] for k in CHAIN_COLUMNS] for row in rows],
        }

    def chain_from_quotes(self, expiry, contracts, clock, slot):
        quotes = self.quotes([row["instrument_key"] for row in contracts])
        at = clock()
        rows = []
        for contract in contracts:
            q = quotes.get(contract["instrument_key"])
            bid, ask = (fresh_read(q, key, slot, at, Rules()) for key in ("bid", "ask"))
            if not bid or not ask or ask.price < bid.price:
                continue
            oi = open_interest_units(q.get("oi"), contract["lot_size"])
            if oi is None:
                continue
            rows.append({
                **contract, "oi": oi, "volume": q.get("volume"), "ltp": q.get("last_price"),
                "bid": bid.price, "ask": ask.price, "market_at": iso(bid.at),
            })
        if not rows:
            raise ScannerError("NO_FRESH_FULL_QUOTE_OI")
        return {"source": self.source, "expiry": expiry, "received_at": iso(at),
                "event_at": min(row["market_at"] for row in rows), "time_basis": "market_timestamp",
                "oi_basis": "FULL_MARKET_QUOTES", "request_ok": True, "rows": rows}

    def option_greeks(self, keys, clock):
        data, header = self.response("/v3/market-quote/option-greek", {"instrument_key": ",".join(keys)})
        if header is not None and optional(header, minimum=0) != 0:
            raise ScannerError("GREEKS_CACHE_FRESHNESS_UNVERIFIED")
        received = clock()
        selected = {}
        for row in data.values():
            key = row.get("instrument_token")
            if key not in keys:
                continue
            if key in selected:
                raise ScannerError("DUPLICATE_GREEKS_INSTRUMENT")
            selected[key] = {
                **{field: optional(row.get(field)) for field in ("iv", "delta", "theta", "gamma", "vega")},
                "greeks_at": row.get("timestamp"),
                "greeks_received_at": iso(received),
                "theta_per_minute": normalize_theta(row), "vega_per_pp": normalize_vega(row),
            }
        return selected

    def quotes(self, keys: list[str]) -> dict:
        data = self.get("/v2/market-quote/quotes", {"instrument_key": ",".join(dict.fromkeys(keys))})
        result, duplicates = {}, set()
        for row in data.values():
            key = row.get("instrument_token")
            if key not in keys or row.get("timestamp") is None:
                continue
            if key in result:
                duplicates.add(key)
            if key == INDEX:
                price = optional(row.get("last_price"), minimum=0.01)
                quote_data = {"last_price": price}
            else:
                depth = row.get("depth") or {}
                quote_data = {
                    label: optional(entries[0].get("price"), minimum=0.01) if entries else None
                    for label, entries in (("bid", depth.get("buy")), ("ask", depth.get("sell")))
                }
                quote_data.update(
                    {
                        label: optional(entries[0].get("quantity"), minimum=0) if entries else None
                        for label, entries in (("bid_size", depth.get("buy")), ("ask_size", depth.get("sell")))
                    }
                )
                quote_data.update(last_price=optional(row.get("last_price"), minimum=0.01),
                                  oi=optional(row.get("oi"), minimum=0), volume=optional(row.get("volume"), minimum=0))
            result[key] = {
                name: value
                for name, value in {"timestamp": row["timestamp"], **quote_data}.items()
                if value is not None
            }
        return {key: item for key, item in result.items() if key not in duplicates}

    def candles(self, key: str = INDEX) -> list:
        data = self.get(f"/v3/historical-candle/intraday/{quote(key, safe='')}/minutes/1")
        return data["candles"]

    def historical(self, key: str, interval: str, first: date, last: date) -> list:
        data = self.get(f"/v3/historical-candle/{quote(key, safe='')}/{interval}/{last}/{first}")
        return data["candles"]

    def previous_session(self, today: date) -> tuple[date, tuple[datetime, datetime]]:
        # Search back through exchange-calendar observations. A week-long
        # outage is treated as unavailable, not silently replaced by a date.
        for offset in range(1, 8):
            day = today - timedelta(days=offset)
            if session := self.session(day):
                return day, session
        raise ScannerError("PRIOR_SESSION_UNAVAILABLE")

    def opening_map(self, today: date, expiry: str, listed: list[dict]) -> dict:
        prior_day, prior_session = self.previous_session(today)
        candles = parse_bars(
            self.historical(INDEX, "days/1", prior_day, prior_day),
            instant(today, 0, 0),
        )
        if not candles or candles[-1].start.date() != prior_day:
            raise ScannerError("LATEST_PRIOR_INDEX_CANDLE_MISSING")
        prior = candles[-1]
        opens, closes = prior_session
        grid = sorted({r["strike"] for r in listed})
        step = min((b - a for a, b in pairwise(grid)), default=0)
        if not step:
            raise ScannerError("NO_STRIKE_INCREMENT")
        center = grid.index(nearest(grid, prior.close))
        # Keep the same pre-open strike coverage used in the recorded maps.
        # The seven-strike window applies separately to intraday decisions.
        reach = OPENING_REFERENCE_WING
        band = set(grid[max(0, center - reach) : center + reach + 1])

        def prior_oi(row: dict) -> tuple[dict, dict]:
            points = {}
            try:
                candles = self.historical(row["instrument_key"], "minutes/1", prior_day, prior_day)
                for bar in candles:
                    at = timestamp(bar[0])
                    if at in (opens, closes - MINUTE) and len(bar) > 6:
                        oi = optional(bar[6], minimum=0)
                        if oi is not None:
                            if at in points and oi != points[at]:
                                raise ScannerError("INCONSISTENT_PRIOR_OI")
                            points[at] = oi
            except (ScannerError, ValueError, KeyError, TypeError, IndexError, AttributeError):
                return row, {}
            return row, points

        with ThreadPoolExecutor(max_workers=4) as workers:
            data = list(workers.map(prior_oi, [r for r in listed if r["strike"] in band]))
        levels, missing = [], []
        closing_oi = {
            (row["strike"], row["side"]): values[closes - MINUTE]
            for row, values in data
            if closes - MINUTE in values
        }
        for leg, role in (("CE", "RESISTANCE"), ("PE", "SUPPORT")):
            available = []
            for row, values in data:
                if row["side"] != leg:
                    continue
                end, start = values.get(closes - MINUTE), values.get(opens)
                if end is None:
                    missing.append({"strike": row["strike"], "side": leg})
                elif end > 0:
                    available.append(
                        {
                            "price": row["strike"],
                            "side": leg,
                            "role": role,
                            "opening_oi": start,
                            "closing_oi": end,
                            "change": end - start if start is not None else None,
                        }
                    )
            if not available:
                raise ScannerError("PRIOR_OPTION_OI_UNAVAILABLE")
            primary = sorted(
                available, key=lambda x: (-x["closing_oi"], abs(x["price"] - prior.close), x["price"])
            )[:2]
            for level in available:
                neighbor = any(abs(grid.index(level["price"]) - grid.index(p["price"])) == 1 for p in primary)
                if level in primary or neighbor and (level["change"] or 0) > 0:
                    levels.append(dict(level, label=f"{leg}_{level['price']:g}"))
        nearby = []
        for price in grid[max(0, center - 2) : center + 3]:
            call, put = (closing_oi.get((price, leg)) for leg in LEGS)
            if call is None or put is None or call == put:
                continue
            support = put > call
            if (support and price < prior.close) or (not support and price > prior.close):
                nearby.append(
                    {
                        "price": price,
                        "role": "SUPPORT" if support else "RESISTANCE",
                        "side": "PE" if support else "CE",
                        "closing_oi": max(call, put),
                        "opposite_closing_oi": min(call, put),
                    }
                )
        return {
            "session": prior_day.isoformat(),
            "expiry": expiry,
            "prior": prior.serialize(),
            "strike_step": step,
            "levels": levels,
            "nearby_levels": nearby,
            "missing": missing,
        }


def save(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(state, separators=(",", ":"), allow_nan=False)
    path_temp = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", dir=path.parent, prefix=f".{path.name}.", delete=False
        ) as file:
            path_temp = Path(file.name)
            file.write(encoded)
            file.flush()
            os.fsync(file.fileno())
        path_temp.replace(path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if path_temp is not None:
            path_temp.unlink(missing_ok=True)


def quote_snapshot(feed: Feed, keys: list[str], clock: Callable[[], datetime]) -> tuple[dict, datetime]:
    try:
        raw = feed.quotes(keys)
    except (ScannerError, ValueError, KeyError, TypeError, IndexError, AttributeError):
        raise ScannerError("PROVIDER_REFRESH_UNAVAILABLE") from None
    return {key: quote_fields(row) for key, row in raw.items()}, clock()


def select_provider_map(state, feed, day, expiry, listed):
    mapping = state.get("map")
    if mapping and mapping.get("levels") and mapping.get("expiry") == expiry:
        prepared_for = state.get("redesign_map_for")
        if prepared_for == day.isoformat():
            return mapping
        if prepared_for is None and mapping.get("session") == feed.previous_session(day)[0].isoformat():
            state["redesign_map_for"] = day.isoformat()
            return mapping
    mapping = feed.opening_map(day, expiry, listed)
    state.update(map=mapping, redesign_map_for=day.isoformat())
    return mapping


def get_feeds() -> list[Feed]:
    token = os.environ.get("UPSTOX_ANALYTICS_TOKEN")
    if not token:
        raise ScannerError("MARKET_DATA_PROVIDER_NOT_CONFIGURED")
    return [Feed("https://api.upstox.com", token, "UPSTOX")]


def stage_alerts(state: dict, token: str, now: datetime, arm: bool) -> int:
    count = 0
    for item in state["outbox"]:
        if arm:
            if item.get("status") == "CLAIMED" and item.get("claim") == token:
                if entry_delivery_expired(item, now):
                    expire_unattempted_entry(state, item, now)
                    continue
                item.update(
                    status="DELIVERY_UNCERTAIN",
                    attempted_at=now.isoformat(),
                    smtp_stage="ARMED_NO_NETWORK",
                )
                count += 1
            continue
        if item.get("status") not in ("PENDING", "CLAIMED") or item.get("attempted_at"):
            continue
        if item.get("kind") == "ENTRY" and (
            not state["position"]
            or state["position"]["id"] != item["position"]["id"]
            or now >= instant(now.date(), 15, 0)
            or entry_delivery_expired(item, now)
        ):
            expire_unattempted_entry(state, item, now)
            continue
        item.update(status="CLAIMED", claim=token)
        count += 1
    return count


def delivery_message(item: dict, sender: str, recipient: str) -> EmailMessage:
    p = item["position"]
    fields = (
        ("Spot at entry", "entry_spot"), ("Entry ask", "entry_ask"),
        ("Spot stop", "stop"), ("Premium stop", "premium_stop"),
        ("Spot T1", "target"), ("Spot T2", "target2"), ("Premium T1/T2", "premium_targets"),
        ("Net reward to risk", "reward_risk"),
        ("India VIX", "vix"), ("Option IV", "iv"), ("Remaining fraction", "fraction"),
    )
    lines = [item["kind"], item["reason"], f"Position {p['id']}", f"Expiry {p.get('expiry', 'unavailable')}"]
    lines.extend(f"{label} {p[field]}" for label, field in fields if field in p)
    lines.extend(f"{name} {item[name]}" for name in ("observed_at", "spot", "premium", "old_stop", "new_stop", "exit_fraction") if name in item)
    message = EmailMessage()
    message["From"], message["To"] = sender, recipient
    message["Message-ID"] = f"<{item['id']}@{sender.rsplit('@', 1)[-1]}>"
    message["Subject"] = f"NIFTY {p['strike']:g} {p['instrument_type']} {item['kind']}"
    message.set_content("\n".join(lines))
    return message


def defer_unsent(state, item, now):
    if entry_delivery_expired(item, now):
        expire_unattempted_entry(state, item, now)
        return
    for field in ("claim", "attempted_at", "smtp_stage"):
        item.pop(field, None)
    item["status"] = "PENDING"


def deliver(state: dict, path: Path, token: str) -> int:
    outbox = state["outbox"]
    ready = [item for item in outbox if item.get("claim") == token
             and item.get("status") == "DELIVERY_UNCERTAIN"
             and item.get("smtp_stage") == "ARMED_NO_NETWORK"]
    if not ready:
        return 0
    sender, recipient, secret = (
        os.environ.get(name) for name in ("EMAIL_SENDER", "EMAIL_RECEIVER", "EMAIL_PASSWORD")
    )
    if not all((sender, recipient, secret)):
        for item in ready:
            defer_unsent(state, item, datetime.now(IST))
        save(path, state)
        raise ScannerError("SMTP_CONFIGURATION_MISSING")
    failed = False
    for item in ready:
        now = datetime.now(IST)
        if item.get("status") != "DELIVERY_UNCERTAIN":
            continue
        if entry_delivery_expired(item, now):
            expire_unattempted_entry(state, item, now)
            save(path, state)
            continue
        index = outbox.index(item)
        earlier = [event for event in outbox[:index] if event["position"]["id"] == item["position"]["id"]]
        if any(event["kind"] == "ENTRY" and event.get("status") == "EXPIRED" for event in earlier):
            item.update(status="EXPIRED", expired_at=iso(now), smtp_stage="ENTRY_NEVER_SUBMITTED")
            save(path, state)
            continue
        if any(event.get("status") in ("PENDING", "CLAIMED", "DELIVERY_UNCERTAIN") for event in earlier):
            defer_unsent(state, item, now)
            save(path, state)
            continue
        message = delivery_message(item, sender, recipient)
        submitted = False
        try:
            with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=20, context=ssl.create_default_context()) as smtp:
                smtp.login(os.environ.get("EMAIL_USERNAME") or sender, secret)
                item["smtp_stage"] = "LOCAL_SEND_STARTED"
                save(path, state)
                submitted = True
                if smtp.send_message(message):
                    raise ScannerError("SMTP_RECIPIENT_REJECTED")
        except (smtplib.SMTPException, OSError, ScannerError) as error:
            if not submitted:
                defer_unsent(state, item, datetime.now(IST))
            item["smtp_error_type"] = type(error).__name__
            failed = True
        else:
            item.update(status="SENT", smtp_stage="ACCEPTED_BY_SMTP", sent_at=iso(datetime.now(IST)))
            item.pop("smtp_error_type", None)
        save(path, state)
    return int(failed)


def check_handoff(path: Path) -> None:
    for name in (
        "market_state_v120_3.json",
        "market_state_v141_live.json",
        "market_state_v142_live.json",
        "market_state_v144_live.json",
    ):
        other = path.with_name(name)
        if not other.exists():
            continue
        old = json.loads(other.read_text())
        if old.get("position") or any(
            event.get("status") in {"PENDING", "CLAIMED", "DELIVERY_UNCERTAIN"}
            for event in old.get("outbox", [])
        ):
            raise ScannerError(f"UNRESOLVED_LEGACY_STATE {name}")


AUDIT_PREFIXES = ("spot_minutes", "option_minutes")
AUDIT_SHARED = ("opening_map", "prior_session")


def audit_tail(path):
    if not path.exists():
        return {}
    with path.open("rb") as stream:
        end = stream.seek(0, os.SEEK_END)
        start = end
        parts = []
        while start:
            count = min(start, 8192)
            start -= count
            stream.seek(start)
            part = stream.read(count)
            # Ignore the final newline while finding the previous record.
            scan = part[:-1] if start + count == end and part.endswith(b"\n") else part
            if b"\n" in scan:
                parts.append(part[scan.rfind(b"\n") + 1 :])
                break
            parts.append(part)
    return json.loads(b"".join(reversed(parts))) if parts else {}


def pack_audit_record(record, previous):
    frame = record.get("replay")
    if not frame or "through" not in frame:
        return record
    prior = previous.get("replay") or {}
    slot = timestamp(frame["through"])
    checkpoint = (
        (prior.get("through") is None or timestamp(prior["through"]).date() != slot.date())
        or prior.get("source") != frame.get("source")
        or slot.minute % 15 == 0
    )
    stored = dict(frame)
    hashes, references = {}, {}
    for field in (*AUDIT_PREFIXES, *AUDIT_SHARED):
        if field not in frame:
            continue
        value = frame[field]
        prior_hash, same_value = (previous.get("replay_hashes") or {}).get(field), False
        if field in AUDIT_PREFIXES and isinstance(value, list):
            count = (previous.get("replay_counts") or {}).get(field, 0)
            prefix = value[:count]
            if not checkpoint and prior_hash and count <= len(value) and fingerprint(prefix) == prior_hash:
                stored[field] = value[count:]
                same_value = True
        elif not checkpoint and prior_hash == fingerprint(value):
            stored.pop(field)
            same_value = True
        hashes[field] = fingerprint(value)
        if same_value:
            references[field] = prior_hash
    return {
        **record, "replay": stored, "replay_hashes": hashes, "replay_references": references,
        "replay_counts": {field: len(frame[field]) for field in AUDIT_PREFIXES if isinstance(frame.get(field), list)},
    }


def iter_audit_rows(lines):
    previous = {}
    for line in lines:
        if not line.strip():
            continue
        row = json.loads(line)
        if "replay_hashes" not in row:
            previous = {}
            yield row
            continue
        frame = row["replay"]
        for field, reference in row["replay_references"].items():
            if field not in previous or fingerprint(previous[field]) != reference:
                raise ScannerError("AUDIT_BASE_SNAPSHOT_MISSING_OR_CHANGED")
            frame[field] = previous[field] + frame[field] if field in AUDIT_PREFIXES else previous[field]
        for field, expected in row["replay_hashes"].items():
            if fingerprint(frame[field]) != expected:
                raise ScannerError("AUDIT_SNAPSHOT_HASH_MISMATCH")
        previous = frame
        yield row


def record_audit(log: Path, record: dict) -> None:
    log.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(pack_audit_record(record, audit_tail(log)), separators=(",", ":"), allow_nan=False)
    with log.open("a", encoding="utf-8") as stream:
        stream.write(encoded + "\n")
        stream.flush()
        os.fsync(stream.fileno())


# Frozen strategy configuration and causal price structure.


@dataclass(frozen=True)
class Rules:
    version: str = "nifty-structure-and-option-alerts"
    fresh: int = 60
    oi_min_seconds: int = 150
    oi_max_seconds: int = 210
    atr3: int = 10
    atr10: int = 6
    ref3: int = 20
    ref10: int = 12
    spread_max: float = 3
    spread_fraction: float = 0.025


def fingerprint(*values) -> str:
    return sha256(
        json.dumps(values, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


@dataclass(frozen=True)
class ScanConfig:
    rules: Rules = Rules()
    mode: str = "shadow"


def slot_at(opens, at):
    return opens + ((at - opens) // INTERVAL) * INTERVAL


def iso(at):
    return at.isoformat()


def clip_bars(rows, opens, cutoff, width=1):
    result = parse_bars(rows, cutoff - (width - 1) * MINUTE, opens)
    if any((b.start - opens) % (width * MINUTE) for b in result):
        raise ScannerError("UNALIGNED_CANDLE")
    return result


def aggregate(bars, opens, width):
    interval = width * MINUTE
    groups = {}
    for bar in bars:
        start = opens + ((bar.start - opens) // interval) * interval
        groups.setdefault(start, []).append(bar)
    return [
        Bar(
            start,
            group[0].open,
            max(b.high for b in group),
            min(b.low for b in group),
            group[-1].close,
            sum(b.volume for b in group),
        )
        for start, group in groups.items()
        if [bar.start for bar in group] == [start + i * MINUTE for i in range(width)]
    ]


def normalize_snapshot(raw):
    opens, closes, dispatch = map(timestamp, (raw["opens"], raw["closes"], raw["dispatch_at"]))
    decision = timestamp(raw["decision_at"])
    if not opens < closes or opens.date() != closes.date() or not opens <= dispatch <= decision:
        raise ScannerError("INVALID_SESSION_OR_CLOCK")
    slot = min(slot_at(opens, dispatch), slot_at(opens, closes))
    if "through" in raw and timestamp(raw["through"]) != slot:
        raise ScannerError("INVALID_DISPATCH_SLOT")
    price_issue = None
    try:
        bars = clip_bars(raw.get("spot_minutes", []), opens, slot)
    except INPUT_ERRORS:
        bars, price_issue = [], "INVALID_SPOT_CANDLES"
    try:
        option = clip_bars(raw.get("option_minutes", []), opens, slot)
    except INPUT_ERRORS:
        option = []
    warmup = {}
    prior = raw.get("prior_session")
    if prior:
        a, b = timestamp(prior["opens"]), timestamp(prior["closes"])
        if not a < b <= opens or a.date() == opens.date():
            raise ScannerError("INVALID_PRIOR_SESSION")
        if "bars_by_width" in prior:
            warmup = {w: clip_bars(prior["bars_by_width"][str(w)], a, b, w) for w in (3, 10)}
        else:
            past = clip_bars(prior.get("bars", []), a, b)
            warmup = {w: aggregate(past, a, w) for w in (3, 10)}
    return {
        **raw,
        "open": opens,
        "close": closes,
        "scan": slot,
        "now": decision,
        "dispatch": dispatch,
        "exit": min(closes, instant(opens.date(), 15, 15)),
        "entry_end": min(closes, instant(opens.date(), 15, 0)),
        "bars": bars,
        "options": option,
        "warmup": warmup,
        "price_issue": price_issue,
    }


# Unified causal price, contract and position decision engine.
# All detection scores are heuristics, not probabilities.
FULL_TIER = "timestamped_level1_chain_and_candles"
STOP_POINTS = 12.0
ENTRY_APPROVAL_ENV = "NIFTY_V3_APPROVE_ENTRIES"
ENGINE_SCHEMA = 4


def fresh_read(raw, key, slot, at, rules):
    return read_quote(raw, key, max(slot, at - timedelta(seconds=rules.fresh)), at)


def midpoint(option):
    return (option.bid + option.ask) / 2 if option.bid and option.ask and option.ask >= option.bid else None


def record_rows(record):
    return {row["instrument_key"]: row for item in record["rows"]
            for row in [dict(zip(record["columns"], item, strict=True)) if isinstance(item, list) else item]}


def capture_time(record):
    return timestamp(record.get("event_at") or record["received_at"])


def window_for(grid, spot):
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    i = grid.index(nearest(grid, spot))
    return grid[max(0, i - 3):i + 4]


def strike_candidates(grid, spot, side):
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    i = grid.index(nearest(grid, spot))
    return [grid[j] for j in (i-side, i-2*side) if 0 <= j < len(grid)]


def premium_stop_reference(premium, points):
    return round(number(premium, minimum=0.01) - points, 8)


def position_event(state, events, kind, position, now, reason, observed, **details):
    identity = fingerprint(position["id"], kind)[:24]
    if identity in position.setdefault("event_ids", []):
        return
    position["event_ids"].append(identity)
    event = dict(id=identity, kind=kind, reason=reason, created_at=iso(now),
                 detected_at=iso(now), observed_at=iso(observed), position=copy.deepcopy(position),
                 status="PENDING", **details)
    events.append(event)
    if position.get("delivery") == "live" and not any(x["id"] == identity for x in state["outbox"]):
        state["outbox"].append(copy.deepcopy(event))


def directional_extent(bar, side):
    return bar.high if side == 1 else -bar.low


def local_pivots(bars, side, radius=1):
    """Use only pivots whose right-side candles were observed closed."""
    result = []
    for i in range(radius, len(bars) - radius):
        value = directional_extent(bars[i], side)
        if (value > max(directional_extent(b, side) for b in bars[i-radius:i])
                and value >= max(directional_extent(b, side) for b in bars[i+1:i+radius+1])):
            result.append((i, side * value))
    return result


def level_zone(scale):
    return min(20.0, max(10.0, 0.5 * scale))


def scales(bars, prior, opens):
    one = [max(b.high - b.low, abs(b.high - a.close), abs(b.low - a.close))
           for a, b in pairwise(bars[-24:]) if b.start - a.start == MINUTE]
    minute_range = max(1.0, median(one)) if one else 1.0
    ranges = {}
    for width, warm, fallback in ((3, 8, 1.8), (10, 5, 3.5)):
        current = aggregate(bars[-40:], opens, width)
        source = (prior.get(width, [])[-warm:] + current)[-warm:]
        ranges[width] = median([b.high - b.low for b in source]) if source else minute_range * fallback
    return max(minute_range, ranges[3]), minute_range, max(ranges.values())


def paired_oi(chain, prior, snapshot, rules):
    current = record_rows(chain)
    previous = record_rows(prior) if prior else {}
    grouped = {}
    for row in current.values():
        if not timely_chain_row(row, chain, snapshot["open"], rules):
            continue
        oi = optional(row.get("oi"), minimum=0)
        if oi is None:
            continue
        key = row["instrument_key"]
        old = previous.get(key)
        mid = midpoint(Option.read(row))
        part = None
        if mid is not None and comparable_rows(row, chain, old, prior, snapshot, rules):
            part = row_participation(row, old, mid)
        grouped.setdefault(row["strike"], {})[row["side"]] = dict(oi=oi, flow=part)
    return {strike: pair for strike, pair in grouped.items() if all(leg in pair for leg in LEGS)}


def opening_levels(mapping, snapshot, expiry):
    day = snapshot["open"].date().isoformat()
    if not mapping or not isinstance(mapping.get("session"), str) or mapping["session"] >= day:
        return [], []
    try:
        if mapping.get("source_at") and timestamp(mapping["source_at"]) > snapshot["open"]:
            return [], []
    except INPUT_ERRORS:
        return [], []
    prior = mapping.get("prior") or []
    levels = [(level, -side, "PRIOR_SESSION") for value, side in zip(prior[2:4], (1, -1))
              if (level := optional(value, minimum=.01)) is not None]
    if not expiry or mapping.get("expiry") != expiry:
        return levels, []
    by_strike = {}
    for row in [*mapping.get("levels", []), *mapping.get("nearby_levels", [])]:
        level = optional(row.get("price"), minimum=.01)
        oi = optional(row.get("closing_oi"), minimum=0)
        leg = row.get("side")
        if level is None or not oi or leg not in LEGS:
            continue
        values = by_strike.setdefault(level, {})
        values[leg] = oi
        opposite = optional(row.get("opposite_closing_oi"), minimum=0)
        if opposite is not None:
            values.setdefault("PE" if leg == "CE" else "CE", opposite)
    return levels, list(by_strike.items())


def new_oi_level(level, opened=None):
    return dict(level=level, opened=opened, interest=None, last_observed=None, interaction="UNTESTED",
                accepted=0, tests=0, last_test=None)


def preferred_role(values):
    calls, puts = values.get("CE"), values.get("PE")
    if calls is None or puts is None:
        return 1 if puts is not None else -1 if calls is not None else 0
    if abs(calls - puts) <= 0.12 * max(calls, puts):
        return 0
    return 1 if puts > calls else -1


def observe_oi(book, pairs, at, spot):
    """Retain nearby concentrations and the strongest deeper walls on both sides."""
    if not pairs:
        return
    selected = set()
    for leg in LEGS:
        strikes = sorted(pairs, key=lambda strike: pairs[strike][leg]["oi"], reverse=True)
        selected.update(sorted(strikes, key=lambda strike: abs(strike - spot))[:5])
        for side in (1, -1):
            candidates = [strike for strike in strikes if side * (strike - spot) >= 0]
            selected.update(candidates[:3])
    for strike, pair in pairs.items():
        key = str(float(strike))
        if strike not in selected and key not in book:
            continue
        item = book.setdefault(key, new_oi_level(strike))
        item.update(interest=pair, last_observed=iso(at), concentration=strike in selected)
    movable = sorted((k for k, v in book.items() if v["opened"] is None),
                     key=lambda k: (not book[k].get("concentration"), abs(book[k]["level"] - spot)))
    for key in movable[24:]:
        del book[key]


def track_oi_level(item, bars, scale):
    last, prior = bars[-1], bars[-2]
    level = item["level"]
    error = level_zone(scale)
    at = last.start + MINUTE
    if last.low <= level + error and last.high >= level - error:
        last_test = item["last_test"]
        if last_test is None or at - timestamp(last_test) >= 3 * MINUTE:
            item["tests"] += 1
        item["last_test"] = iso(at)
    closes = (prior.close - level, last.close - level)
    beyond = 1 if min(closes) > 0.3 * error else -1 if max(closes) < -0.3 * error else 0
    accepted = item["accepted"]
    if beyond and accepted != beyond:
        # Two closes, a fresh transition through the zone, and no distant inferred cross.
        before = bars[-3].close if len(bars) >= 3 else prior.open
        crossed = beyond * (before - level) <= .30 * error and abs(prior.close - level) <= 2 * error
        if crossed:
            item["accepted"] = beyond
            item["interaction"] = "RECLAIMED" if accepted else "ACCEPTED"
    elif last.low <= level + error and last.high >= level - error:
        side = 1 if closes[1] > 0 else -1
        if side * (last.close - prior.close) > 0.35 * scale and abs(closes[1]) >= 0.35 * error:
            item["interaction"] = "RETEST_HELD" if accepted == side else "DEFENDED"
        elif item["interaction"] not in ("DEFENDED", "RETEST_HELD"):
            item["interaction"] = "TESTING"
    elif item["interaction"] == "TESTING" and abs(closes[1]) > 2 * error:
        item["interaction"] = "INACTIVE"


def structural_levels(bars, warmup, opens, opening):
    levels = list(opening)
    for width in (3, 10):
        series = aggregate(bars[-90:], opens, width)
        reference = warmup.get(width, [])
        for side in (1, -1):
            role = -side
            if reference:
                value = side * max(directional_extent(b, side) for b in reference)
                levels.append((value, role, f"PRIOR_{width}M"))
            for _, value in local_pivots(series[-18:], side):
                levels.append((value, role, f"SWING_{width}M"))
            if len(series) >= 3:
                earlier = series[-9:-2]
                value = side * max(directional_extent(b, side) for b in earlier)
                levels.append((value, role, f"RANGE_{width}M"))
    return levels


def market_structure(bars, opens, scale, previous):
    protected, boundary = previous.get("side", 0), previous.get("boundary")
    recent = bars[-25:]
    grouped = aggregate(bars[-60:], opens, 3)
    lows = local_pivots(grouped, -1)
    highs = local_pivots(grouped, 1)
    shift = median(b.close for b in recent[-5:]) - median(b.close for b in recent[:5])
    displacement = recent[-1].close - recent[0].open
    travel = sum(abs(b.close - a.close) for a, b in pairwise(recent))
    efficiency = abs(displacement) / max(travel, scale)
    proposed = 0
    if len(recent) >= 7:
        for side, favorable, adverse in ((1, highs, lows), (-1, lows, highs)):
            swing_ladder = (len(favorable) >= 2 and len(adverse) >= 2
                            and all(side * (series[-1][1] - series[-2][1]) >= .15 * scale
                                    for series in (favorable, adverse)))
            initial = recent[:-2]
            edge = max(directional_extent(b, side) for b in initial)
            accepted = min(side * b.close for b in recent[-2:]) > edge - .12 * scale
            if side * shift >= .65 * scale and (swing_ladder or (accepted and efficiency >= .35)):
                proposed = side
                break
    if protected and proposed == -protected:
        reference = boundary
        if reference is None:
            established = lows if protected == 1 else highs
            reference = established[-2][1] if len(established) >= 2 else None
        if reference is None or not all(protected * (b.close - reference) < -.2 * scale for b in grouped[-2:]):
            proposed = 0
    if proposed and proposed != protected:
        protected, boundary = proposed, None
    if protected:
        swings = lows if protected == 1 else highs
        if swings:
            next_boundary = swings[-1][1]
            if boundary is None or protected * (next_boundary - boundary) > 0:
                if protected * (recent[-1].close - next_boundary) > .65 * scale:
                    boundary = next_boundary
    regime = "SIDEWAYS"
    if proposed or (protected and protected * shift > .45 * scale and efficiency >= .26):
        regime = "BULLISH" if protected == 1 else "BEARISH"
    box = grouped[-4:]
    overlap = min((bar.high for bar in box), default=0) - max((bar.low for bar in box), default=0)
    boxed = len(box) == 4 and overlap >= .22 * scale and abs(shift) < .90 * scale
    return dict(side=protected, boundary=boundary, regime=regime, efficiency=efficiency, boxed=boxed)


def reaction_at(bars, side, level, width, a, m):
    last = bars[-1]
    close = side * last.close
    for i in range(len(bars) - 2, max(-1, len(bars) - 6), -1):
        test = bars[i]
        extreme = -directional_extent(test, -side)
        offset = extreme - side * level
        if not -width - .4 * a <= offset <= width * .55:
            continue
        if any(side * b.close < side * level - width for b in bars[i+1:]):
            continue
        advance = close - extreme
        crossed = close > directional_extent(bars[-2], side) + .08 * m
        followed = (len(bars) >= 3 and close > side * bars[-2].close > side * bars[-3].close
                    and close - side * bars[-3].close >= .45 * a)
        if (crossed or followed) and max(.43 * a, .8 * m) <= advance <= 1.55 * a:
            return i, advance, offset
    return None


def minute_setups(bars, levels, structure, a, m, a10):
    if len(bars) < 3:
        return []
    last = bars[-1]
    width = level_zone(a)
    recent = bars[-24:-2]
    setups = []
    for side in (1, -1):
        protected = structure["side"]
        goal = side * last.close
        edge = max((directional_extent(b, side) for b in recent), default=goal)
        directional_pause = protected == side and structure["regime"] != "SIDEWAYS"
        # Explicit structural breaks and opening expansion use the same completed-candle test.
        barriers = [(side * level, source) for level, role, source in levels if role in (0, -side)]
        if recent:
            barriers.append((edge, "INTRADAY_RANGE"))
        else:
            barriers.append((directional_extent(bars[0], side), "OPENING_RANGE"))
        for boundary, source in barriers:
            prior = side * bars[-2].close
            if not .12 * m <= goal - boundary <= .90 * a:
                continue
            prior2 = side * bars[-3].close
            accepted = prior > boundary and prior2 <= boundary + .10 * m and goal >= prior - .20 * m
            decisive = (prior <= boundary and goal - prior >= .55 * a
                        and goal - side * last.open >= .35 * a
                        and directional_extent(last, side) - goal < .35 * a)
            if not (accepted or decisive) or min(prior, prior2) < boundary - 1.25 * a:
                continue
            near_edge = boundary >= edge - (1.10 if directional_pause else .48) * a
            if not near_edge or (protected == -side and not accepted and goal < edge + .25 * a):
                continue
            if structure.get("boxed") and (not accepted or goal <= edge + .08 * m):
                continue
            if not accepted and not directional_pause and goal < edge + .10 * m and len(bars) >= 5:
                continue
            pattern = "OPENING_EXPANSION" if len(bars) < 5 else "RANGE_BREAKOUT"
            anchor = side * min(boundary, -directional_extent(last, -side), -directional_extent(bars[-2], -side))
            score = 1.20 + .23 * accepted + .15 * directional_pause + .08 * (boundary >= edge)
            setups.append((side, pattern, anchor, side * boundary, bars[-2], score, source, side * boundary, False, False))
        for level, role, source in levels:
            if role not in (0, side):
                continue
            reaction = reaction_at(bars, side, level, width, a, m)
            if reaction is None:
                continue
            i, advance, offset = reaction
            test = bars[i]
            local_edge = min(-directional_extent(b, -side) for b in bars[-min(24, len(bars)):])
            at_edge = side * level <= local_edge + .65 * a
            start = max(0, i-24)
            repeated = any(
                abs(-directional_extent(bars[j], -side) - side * level) <= .60 * width
                and max(side * (bar.close - level) for bar in bars[j+1:i]) >= .65 * a
                for j in range(start, max(start, i-2))
            )
            sweep = offset < -.16 * m and side * test.close > side * level
            against = protected == -side
            if against and not (at_edge and (repeated or sweep) and (repeated or advance >= .75 * a)):
                continue
            if protected == 0 and not (at_edge and (repeated or sweep or advance >= .8 * a)):
                continue
            if protected == side and not (at_edge or repeated or source.startswith("SWING_")):
                continue
            if protected == side and structure["regime"] == "SIDEWAYS" and not at_edge and not repeated:
                continue
            if structure.get("boxed") and not (at_edge and repeated):
                continue
            pattern = ("FAILED_BREAKOUT" if sweep and repeated else "LOCAL_REVERSAL" if against
                       else "CONTINUATION" if protected == side else "RANGE_EDGE")
            score = (.80 + .25 * repeated + .14 * at_edge + .16 * sweep
                     + .12 * (protected == side) + .08 * min(advance / a, 1.0)
                     + .08 * source.startswith("OI"))
            anchor = side * min(side * level, -directional_extent(test, -side))
            setups.append((side, pattern, anchor, bars[-2].close, test, score, source, level, repeated, sweep))
    selected = {}
    for side, pattern, anchor, trigger, test, score, source, level, repeated, sweep in setups:
        episode = f"{side}:{iso(test.start)}"
        row = dict(id=fingerprint(episode, pattern, level, iso(last.start))[:20], episode=episode, side=side,
                   pattern=pattern, anchor=anchor, trigger_level=trigger, test_at=iso(test.start + MINUTE),
                   trigger_at=iso(last.start + MINUTE), score=score, source=source, a=a, a10=a10, level=level, repeated=repeated, sweep=sweep)
        key = (episode, pattern, round(level, 2))
        if key not in selected or score > selected[key]["score"]:
            selected[key] = row
    return list(selected.values())


def oi_structure(book):
    result = []
    for item in book.values():
        current = {leg: value["oi"] for leg, value in (item["interest"] or {}).items()}
        opening = item["opened"] or {}
        if current and not item.get("concentration") and not opening and item["interaction"] == "INACTIVE":
            continue
        role = item["accepted"] or preferred_role(current or opening)
        if current or opening:
            result.append((item["level"], role, "OI_INTRADAY" if current else "OI_PREOPEN"))
    return result


def protected_oi_migration(structure, book, bars, scale):
    """A move through successive OI zones can confirm an existing price break."""
    for side in (1, -1):
        accepted = [item["level"] for item in book.values() if item["accepted"] == side
                    and item["interaction"] in ("ACCEPTED", "RECLAIMED", "RETEST_HELD")
                    and item["last_test"]
                    and bars[-1].start + MINUTE - timestamp(item["last_test"]) <= 12 * MINUTE]
        if len(accepted) < 2:
            continue
        boundary = max(accepted, key=lambda level: side * level)
        if not all(side * (bar.close - boundary) > .18 * scale for bar in bars[-2:]):
            continue
        previous = structure.get("boundary")
        if structure["side"] != side:
            if structure["side"] and (previous is None or not all(
                    side * (bar.close - previous) > .25 * scale for bar in bars[-3:])):
                continue
            structure.update(side=side, boundary=boundary)
        elif previous is None or side * (boundary - previous) > 0:
            structure["boundary"] = boundary


REVERSAL_PATTERNS = frozenset(("LOCAL_REVERSAL", "FAILED_BREAKOUT", "RANGE_EDGE"))
BREAK_PATTERNS = frozenset(("OPENING_EXPANSION", "RANGE_BREAKOUT"))


def accepted_break(bars, level, side, a):
    """Two actual, contiguous completed closes; wick or live quote alone is not acceptance."""
    if len(bars) < 2 or gaps_at(bars[-2:]):
        return False
    distance = [side * (bar.close - level) for bar in bars[-2:]]
    return min(distance) > .10 * level_zone(a) and distance[-1] > .30 * level_zone(a)


def repeated_defence(bars, side, level, a, m):
    """Distinct visits separated by a meaningful move away, followed by a fresh rejection."""
    # The owner-defined 10–20 point OI zone is a tolerance, not a requirement
    # that spot trade exactly at the strike. Use the wider end when volatile.
    width=min(20.0,max(15.0,.75*a))
    tail=bars[-40:]
    if len(tail)<5:
        return None
    def extreme(bar):
        return side*(bar.low if side==1 else bar.high)
    tests=[i for i,b in enumerate(tail)
           if -width<=extreme(b)-side*level<=width and side*(b.close-level)>=-.25*width]
    for j in reversed(tests):
        if len(tail)-j>6:break
        test=tail[j]
        for i in reversed(tests):
            if i>j-2:continue
            # A genuine separate visit must have a rebound between the two lows/highs.
            rebound=max(side*b.close for b in tail[i+1:j])-max(extreme(tail[i]),extreme(test))
            if rebound<max(.30*a,.50*m):continue
            if any(side*(b.close-level)<-.40*width for b in tail[j:]):continue
            last=tail[-1]
            if side*(last.close-level)<.20*width:continue
            if side*last.close-extreme(test)<max(.25*a,.55*m):continue
            if side*(last.close-tail[-2].close)<-.12*m:continue
            return tail[i],test
    return None


def oi_role(item):
    current = {leg: value["oi"] for leg, value in (item.get("interest") or {}).items()}
    # Price acceptance can change the role of a previously defended OI zone.
    return item.get("accepted") or preferred_role(current or item.get("opened") or {})


def oi_reaction_setups(bars, book, price, a, m, a10):
    """Detect defended OI zones directly, rather than relying on generic swing scoring."""
    out = []
    for item in book.values():
        level, side = item["level"], oi_role(item)
        if not side:
            continue
        pair = repeated_defence(bars, side, level, a, m)
        if pair is None:
            continue
        first, test = pair
        last = bars[-1]
        anchor = side * min(-directional_extent(test, -side), -directional_extent(first, -side))
        if side * (last.close - anchor) > 1.45*a:
            continue
        pattern = "CONTINUATION" if price["protected"] == side else "LOCAL_REVERSAL" if price["protected"] else "RANGE_EDGE"
        episode = f"{side}:{iso(test.start)}"
        out.append(dict(id=fingerprint(episode, level, iso(last.start))[:20], episode=episode,
                        side=side, pattern=pattern, anchor=anchor, level=level,
                        trigger_level=last.close, test_at=iso(test.start+MINUTE),
                        trigger_at=iso(last.start+MINUTE), score=1.45, source="OI_DEFENDED",
                        a=a, a10=a10, repeated=True, sweep=False))
    return out


def structure_evidence(setup, bars, book, price, spot):
    """Structural eligibility is independent of premium rank or retrospective outcome."""
    side, a, level = setup["side"], setup["a"], setup.get("level",setup["trigger_level"])
    width = level_zone(a)
    if len(bars) < 3 or gaps_at(bars[-3:]):
        return None, "INSUFFICIENT_CONTIGUOUS_CANDLES"
    if side * (spot - setup["trigger_level"]) < -.14*a or side * (spot - setup["trigger_level"]) > 1.15*a:
        return None, "STALE_OR_EXTENDED_TRIGGER"
    if side * (spot - setup["anchor"]) < .14*a:
        return None, "ANCHOR_INVALIDATED"
    if side * (bars[-1].close-setup["trigger_level"]) < -.14*a:
        return None, "LATEST_CLOSED_CANDLE_INVALIDATED"
    pattern = setup["pattern"]
    protected = price["protected"]
    for item in book.values():
        wall=item["level"]
        distance=side*(wall-spot)
        if (oi_role(item)==-side and 0<=distance<=width
                and not accepted_break(bars,wall,side,a)):
            return None,"INSIDE_NEXT_OPPOSING_OI_ZONE"

    near = [item for item in book.values() if abs(item["level"]-level) <= width]
    if pattern in BREAK_PATTERNS:
        if not accepted_break(bars, level, side, a):
            return None, "BREAK_NOT_ACCEPTED"
        # A break through a nearby OI barrier needs acceptance of that level too.
        for item in near:
            if oi_role(item) == -side and not accepted_break(bars, item["level"], side, a):
                return None, "OI_WALL_NOT_ACCEPTED"
        # A countertrend breakout must clear the protected boundary or a genuine local range.
        boundary = price.get("protected_level")
        if protected == -side and boundary is not None and not accepted_break(bars, boundary, side, a):
            return None, "COUNTERTREND_BREAK_UNCONFIRMED"
        return {"kind":"ACCEPTED_BREAK","level":level,"oi_levels":[x["level"] for x in near]}, None
    if pattern == "CONTINUATION" and (protected != side or price["regime"] == ("BEARISH" if side==1 else "BULLISH")):
        return None, "STALE_CONTINUATION_DIRECTION"
    defended = [i for i in near if oi_role(i)==side and repeated_defence(bars,side,i["level"],a,max(1,a/2))]
    repeated = repeated_defence(bars,side,level,a,max(1,a/2))
    if pattern in REVERSAL_PATTERNS:
        if not defended:
            return None, "REVERSAL_WITHOUT_DOUBLE_OI_DEFENCE"
        # Do not buy a range-edge bounce directly into a still-defended opposing wall.
        for item in book.values():
            if oi_role(item) == -side and abs(item["level"]-spot) <= width and not accepted_break(bars,item["level"],side,a):
                return None, "REVERSAL_AT_OPPOSING_OI_WALL"
        if price.get("boxed") and not repeated and setup["source"] != "OI_DEFENDED":
            return None, "BOXED_RANGE_NO_FRESH_DEFENCE"
        return {"kind":"DOUBLE_OI_DEFENCE","level":level,"oi_levels":[i["level"] for i in defended]}, None
    if pattern == "CONTINUATION":
        if price.get("boxed") or price["regime"]=="SIDEWAYS":
            if not defended:
                return None, "SIDEWAYS_CONTINUATION_UNCONFIRMED"
        confirmed = [i for i in near if oi_role(i)==side and
                     (i.get("accepted")==side or i.get("interaction") in ("DEFENDED","RETEST_HELD"))]
        if not confirmed and not repeated:
            return None, "PULLBACK_WITHOUT_STRUCTURAL_DEFENCE"
        return {"kind":"PROTECTED_RETEST","level":level,"oi_levels":[i["level"] for i in confirmed]}, None
    return None, "UNRECOGNIZED_PATTERN"


def select_price(price, spot):
    opportunities = [row for row in price["triggers"]
                     if -.14*row["a"] <= row["side"]*(spot-row["trigger_level"]) <= 1.15*row["a"]
                     and row["side"]*(spot-row["anchor"]) >= .14*row["a"]]
    opportunities.sort(key=lambda r:(r["trigger_at"],r["score"]),reverse=True)
    local = opportunities[0]["side"] if opportunities else 0
    # No ranking tie-break when both directions have genuinely current structural evidence.
    if any(row["side"] != local for row in opportunities):
        local=0
    return {**price,"spot":spot,"opportunities":opportunities[:6],"local_direction":local}


def filter_structure(price, bars, book, spot):
    qualified, rejected = {}, []
    for setup in price["triggers"]:
        evidence, why=structure_evidence(setup,bars,book,price,spot)
        if why:
            rejected.append({"id":setup["id"],"pattern":setup["pattern"],"side":setup["side"],"level":setup.get("level"),"reason":why})
            continue
        row={**setup,"structure_evidence":evidence}
        key=(row["episode"],row["pattern"],round(row.get("level",row["trigger_level"]),2))
        previous=qualified.get(key)
        if previous is None or (row["trigger_at"],row["score"])>(previous["trigger_at"],previous["score"]):
            qualified[key]=row
    return select_price({**price,"triggers":list(qualified.values()),"structure_rejections":rejected},spot)


def independent_episode(last, setup, bars):
    if last.get("side") != setup["side"] or last.get("anchor") is None:
        return True
    side, a = setup["side"], setup["a"]
    level=setup.get("level",setup["anchor"])
    old=last.get("level") if last.get("level") is not None else last["anchor"]
    if abs(level-old)>level_zone(a):
        return True
    # A second same-level entry requires a new accepted structural break or two independent
    # visits after the exit. Merely advancing beyond an old anchor does not re-arm a setup.
    since=timestamp(last["closed_at"])
    after=[b for b in bars if b.start>=since]
    if setup["pattern"] in BREAK_PATTERNS and last.get("trigger") is not None:
        return (side*(setup["trigger_level"]-last["trigger"])>level_zone(a)
                and accepted_break(after,level,side,a))
    return repeated_defence(after,side,level,a,max(1,a/2)) is not None


def directional_flow(book, raw, spot, side, strike_step):
    """Cross-strike same-route paired observations; OI does not identify buyers by itself."""
    leg, opposite=("CE","PE") if side==1 else ("PE","CE")
    samples=[]
    observed=iso(capture_time(raw))
    for item in book.values():
        if item.get("last_observed")!=observed or abs(item["level"]-spot)>1.5*strike_step:
            continue
        pair=item.get("interest") or {}
        own, other=(pair.get(l,{}).get("flow") for l in (leg,opposite))
        if not own or not other:
            continue
        samples.append((own,other))
    diff=[o["mid_change"]-x["mid_change"] for o,x in samples]
    aligned=bool(samples and median(diff)>0 and median([o["mid_change"] for o,x in samples])>0
                 and median([x["mid_change"] for o,x in samples])<0)
    # Require evidence across the ladder, not a tiny percentage on the chosen contract.
    # Long buildup or opposing writing corroborates a reversal; covering alone does not.
    confirming=sum(o["classification"]=="LONG_BUILDUP" or x["classification"]=="WRITING" for o,x in samples)
    return {"aligned":aligned,"reversal_confirmed":aligned and confirming>=max(1,(len(samples)+1)//2),
            "pairs":len(samples),"confirming_pairs":confirming,"median_relative_premium":median(diff) if diff else None}


def discover_structure(snapshot, memory, book, opening):
    bars, prior, opens, slot = (snapshot[key] for key in ("bars", "warmup", "open", "scan"))
    cursor = timestamp(memory["cursor"]) if memory.get("cursor") else None
    structure = memory.get("structure", {})
    triggers = []
    levels = opening + oi_structure(book)
    expected = cursor
    walked = 0
    for i in range(max(0, len(bars) - 96) if cursor is None else 0, len(bars)):
        known = bars[i].start + MINUTE
        if cursor is not None and known <= cursor:
            continue
        if expected is not None and known != expected + MINUTE:
            triggers.clear()
        expected = known
        tail = bars[max(0, i-89):i+1]
        start = gaps_at(tail)
        tail = tail[start:]
        walked += 1
        if len(tail) < 3:
            continue
        a, m, a10 = scales(tail, prior, opens)
        for item in book.values():
            track_oi_level(item, tail, a)
        structure = market_structure(tail, opens, a, structure)
        protected_oi_migration(structure, book, tail, a)
        levels = structural_levels(tail, prior, opens, opening) + oi_structure(book)
        if known > slot - INTERVAL:
            triggers.extend(minute_setups(tail, levels, structure, a, m, a10))
    if expected:
        memory.update(cursor=iso(expected), structure=structure)
    latest = bars[-1].close if bars else None
    gap = snapshot.get("price_issue")
    if not bars or bars[-1].start + MINUTE != slot:
        gap = gap or "MISSING_LATEST_CLOSED_MINUTE"
    elif len(bars[-4:]) - gaps_at(bars[-4:]) < 3:
        gap = gap or "INSUFFICIENT_CONTIGUOUS_CANDLES"
    return dict(regime=structure.get("regime", "UNAVAILABLE"), protected=structure.get("side", 0),
                protected_level=structure.get("boundary"), efficiency=structure.get("efficiency"), boxed=structure.get("boxed"),
                levels=levels, triggers=triggers, processed_minutes=walked,
                gap=gap, last_close=latest)


def gaps_at(bars):
    for i in range(len(bars) - 1, 0, -1):
        if bars[i].start - bars[i-1].start != MINUTE:
            return i
    return 0


def price_geometry(bars, levels, setup, spot):
    side, a, a10 = setup["side"], setup["a"], setup["a10"]
    recent = bars[-24:]
    swing = max(b.high for b in recent) - min(b.low for b in recent)
    range_edge = side * max(directional_extent(b, side) for b in recent)
    mapped = sorted((side * (level - spot), source) for level, role, source in levels
                    if role in (-side, 0) and side * (level - spot) > .15 * a)
    meaningful = [(d, source) for d, source in mapped
                  if not source.startswith("RANGE_") or d >= .55 * a]
    local_objective = max(.75 * a, min(1.25 * a, .42 * swing))
    if meaningful and meaningful[0][0] <= local_objective * 1.35:
        d1, source1 = meaningful[0]
    else:
        d1, source1 = local_objective, "MEASURED_FIRST_OBJECTIVE"
    continuation = setup["pattern"] in ("CONTINUATION", "OPENING_EXPANSION", "RANGE_BREAKOUT")
    plausible = min(3.2 * a, max(1.7 * a, .75 * a10, .60 * swing))
    farther = [(d, source) for d, source in meaningful if d1 + .50 * a <= d <= plausible]
    d2, source2 = farther[0] if farther else (max(d1 + .55 * a, plausible), "MEASURED_SECOND_OBJECTIVE")
    if setup["pattern"] == "RANGE_EDGE":
        end = side * (range_edge - spot)
        if end < d2:
            d2, source2 = end - .12 * a, "RANGE_OPPOSITE_EDGE"
            d1 = min(d1, .60 * d2)
    return dict(spot_targets=[round(spot + side * d, 2) for d in (d1, d2)],
                distances=[d1, d2], target_basis=[source1, source2], continuation=continuation,
                structural_risk=side * (spot - setup["anchor"]))


def valid_chain(raw, snapshot, rules):
    if not raw or raw.get("source") != snapshot.get("source"):
        return None, "MISSING_CURRENT_CHAIN"
    if snapshot.get("listed_expiry") and raw.get("expiry") != snapshot["listed_expiry"]:
        return None, "CURRENT_EXPIRY_MISMATCH"
    try:
        chain=Chain.read(raw); event=capture_time(raw)
        if raw.get("cached") or raw.get("request_ok") is False or chain.expiry<snapshot["open"].date().isoformat():
            return None,"INVALID_OR_CACHED_CHAIN"
        # Distinguish receipt and event. For timestamp-less primary route the provider adapter already rejects old cache.
        if not snapshot["scan"]<=event<=chain.at<=snapshot["now"] or (snapshot["now"]-event).total_seconds()>rules.fresh:
            return None,"STALE_CURRENT_CHAIN"
        return chain,None
    except INPUT_ERRORS:
        return None,"INVALID_CHAIN_SCHEMA"


def previous_chain(raw, capture, snapshot, rules):
    now=capture_time(raw); route=raw.get("oi_basis","OPTION_CHAIN")
    eligible=[]
    for c in capture:
        try:
            at=capture_time(c)
            if (c.get("source")==raw["source"] and c.get("expiry")==raw["expiry"] and
                c.get("oi_basis","OPTION_CHAIN")==route and not c.get("cached") and c.get("request_ok",True)
                and slot_at(snapshot["open"],now)-slot_at(snapshot["open"],at)==INTERVAL
                and rules.oi_min_seconds<=(now-at).total_seconds()<=rules.oi_max_seconds):
                eligible.append(c)
        except INPUT_ERRORS:continue
    if len(eligible)!=1:return None
    return eligible[0]


def timely_chain_row(row,record,opens,rules):
    if not row:return False
    market=row.get("market_at")
    if market is None:
        return record.get("oi_basis","OPTION_CHAIN")!="FULL_MARKET_QUOTES"
    try:
        observed=timestamp(market);received=timestamp(record["received_at"])
        return slot_at(opens,capture_time(record))<=observed<=received and (received-observed).total_seconds()<=rules.fresh
    except INPUT_ERRORS:return False


def comparable_rows(new, current, old, previous, snapshot, rules):
    opens = snapshot["open"]
    if not timely_chain_row(new, current, opens, rules) or not timely_chain_row(old, previous, opens, rules):
        return False
    if any(new.get(field) != old.get(field) for field in ("instrument_key", "strike", "side", "lot_size")):
        return False
    if new.get("market_at") is None or old.get("market_at") is None:
        return True
    elapsed = (timestamp(new["market_at"]) - timestamp(old["market_at"])).total_seconds()
    return rules.oi_min_seconds <= elapsed <= rules.oi_max_seconds


def row_participation(new, old, refreshed_mid):
    if not old:
        return None
    current = optional(new.get("oi"), minimum=0)
    previous = optional(old.get("oi"), minimum=0)
    bid = optional(old.get("bid"), minimum=.01)
    ask = optional(old.get("ask"), minimum=.01)
    if current is None or previous is None or bid is None or ask is None or ask < bid:
        return None
    mid = (bid + ask) / 2
    change = refreshed_mid - mid
    oi = current - previous
    labels = {(True, True): "LONG_BUILDUP", (False, True): "COVERING",
              (True, False): "WRITING", (False, False): "LONG_UNWINDING"}
    return dict(oi_change=oi, oi_change_pct=100 * oi / previous if previous else None,
                mid_change=change, previous_mid=mid,
                classification=labels[oi > 0, change > 0] if oi and change else "WEAK_OR_UNCHANGED")


def premium_projection(bid, delta, gamma, theta, tick, distance, minutes):
    projected = bid + abs(delta) * distance + .5 * gamma * distance**2 + min(0, theta or 0) * minutes
    return round(math.floor((projected + 1e-9) / tick) * tick, 4)


def qualify_strike(snapshot, rules, setup, geometry, option, raw, meta, prior, previous, quotes, spot, rt):
    def rejected(reason, **details):
        return dict(reason=reason, **details)

    if option is None or setup["side"] * (spot.price - option.strike) <= 0:
        return rejected("MISSING_ITM_CONTRACT")
    key, side = option.key, setup["side"]
    if previous and any(previous.get(field) != meta.get(field) for field in ("strike", "side", "lot_size")):
        return rejected("CONTRACT_IDENTITY_CHANGED")
    slot = snapshot["scan"]
    quote = quotes.get(key) or {}
    bid, ask = (fresh_read(quote, field, slot, rt, rules) for field in ("bid", "ask"))
    if not bid or not ask or not STOP_POINTS < ask.price or ask.price < bid.price:
        return rejected("MISSING_OR_INVALID_EXECUTABLE_QUOTE")
    spread = ask.price - bid.price
    if spread > min(rules.spread_max, rules.spread_fraction * ask.price):
        return rejected("WIDE_SPREAD")
    sizes = [optional(quote[field], minimum=0) for field in ("bid_size", "ask_size") if field in quote]
    if option.volume is None or option.volume < option.lot or any(size is None or size < option.lot for size in sizes):
        return rejected("INSUFFICIENT_LIQUIDITY")
    if not comparable_rows(meta, raw, previous, prior, snapshot, rules):
        return rejected("STALE_OR_UNVERIFIABLE_CONTRACT_OI")
    participation = row_participation(meta, previous, (bid.price + ask.price) / 2)
    if participation is None:
        return rejected("MISSING_COMPARABLE_CONTRACT_OI")
    previous_spot = optional(prior.get("spot_value"), minimum=.01)
    move = side * (spot.price - previous_spot) if previous_spot is not None else None
    response = participation["mid_change"]
    if response <= max(spread * .5, .01):
        return rejected("NO_POSITIVE_DIRECTIONAL_PREMIUM_RESPONSE", participation=participation)
    if participation["classification"] not in ("LONG_BUILDUP", "COVERING"):
        return rejected("NO_DIRECTIONAL_CONTRACT_PARTICIPATION", participation=participation)
    greek_at = meta.get("greeks_at") or meta.get("greeks_received_at") or raw["received_at"]
    try:
        greek = fresh_greeks(meta, slot, rt) and max(slot, rt - timedelta(seconds=rules.fresh)) <= timestamp(greek_at) <= rt
    except INPUT_ERRORS:
        greek = False
    delta = option.delta if greek and option.delta is not None and 0.15 <= side * option.delta <= 1 else None
    basis = "GREEK_PROVIDER_OR_RECEIPT"
    if delta is None:
        slope = response / move if move is not None and abs(move) >= .35 * setup["a"] else None
        if slope is None or not .2 <= slope <= 1:
            return rejected("NO_TRUSTWORTHY_PREMIUM_SENSITIVITY", participation=participation)
        delta, basis = side * slope, "ADJACENT_OBSERVED_MID_RESPONSE"
    gamma = option.gamma if greek and option.gamma is not None and 0 <= option.gamma <= .05 else 0
    theta = optional(meta.get("theta_per_minute")) if greek else None
    tick = optional(meta.get("tick_size"), minimum=.000001) or .01
    t1, t2 = geometry["distances"]
    remaining = (snapshot["exit"] - rt) / MINUTE
    speed = setup["a"] / 3
    times = [max(3, distance / speed) for distance in (t1, t2)]
    if t1 < .40 * setup["a"] or t2 <= t1 + .20 * setup["a"]:
        return rejected("INSUFFICIENT_STRUCTURAL_ROOM", participation=participation)
    if times[1] > remaining:
        return rejected("INSUFFICIENT_SESSION_ROOM", participation=participation)
    targets = [premium_projection(bid.price, delta, gamma, theta, tick, distance, minutes)
               for distance, minutes in zip((t1, t2), times)]
    if not ask.price < targets[0] < targets[1]:
        return rejected("NO_POSITIVE_PROJECTED_PREMIUM_ROOM", participation=participation)
    gains = [(target - ask.price) / STOP_POINTS for target in targets]
    if geometry["structural_risk"] > t2 and setup["pattern"] in REVERSAL_PATTERNS:
        return rejected("REVERSAL_ALREADY_EXTENDED", participation=participation)
    oi_change = participation["oi_change_pct"]
    # Buildup and covering have different OI signs, but both can accompany rising premiums.
    response_quality = math.tanh(response / max(STOP_POINTS, spread))
    participation_weight = 1 + .4 * math.tanh(abs(oi_change) / 5) if oi_change is not None else 1
    score = (setup["score"] + .32 * math.tanh(gains[0]) + .14 * math.tanh(gains[1])
             + .12 * response_quality * participation_weight - .20 * spread / STOP_POINTS
             - .10 * times[1] / remaining - .08 * min(2, geometry["structural_risk"] / setup["a"]))
    contract = dict(key=key, leg=option.leg, source=raw["source"], expiry=raw["expiry"], strike=option.strike,
                    lot=option.lot, bid=bid.price, ask=ask.price, time=iso(bid.at), spread=spread,
                    delta=delta, gamma=gamma, iv=option.iv, volume=option.volume,
                    sensitivity_basis=basis, greeks_time_basis=meta.get("greeks_at") or "receipt/unknown")
    plan = dict(entry=ask.price, premium_stop=premium_stop_reference(ask.price, STOP_POINTS),
                premium_targets=targets, spot_targets=geometry["spot_targets"], target_basis=geometry["target_basis"],
                stop=setup["anchor"] - side * max(2, .12 * setup["a"]), times=times, rr=gains)
    return dict(reason="QUALIFIED", contract=contract, plan=plan, participation=participation, score=round(score, 6))


def evaluate_entries(snapshot, state, config, price):
    rules, slot, at = config.rules, snapshot["scan"], snapshot["now"]
    base = dict(candidates=[], slot=iso(slot), price_direction=price["regime"],
                local_direction=price["local_direction"], opportunities=price["opportunities"])
    if price["gap"]:
        return {**base, "decision": price["gap"]}
    if not slot <= at < min(slot + INTERVAL, snapshot["entry_end"]):
        return {**base, "decision": "STALE_DISPATCH_OR_ENTRY_CUTOFF"}
    if not price["opportunities"]:
        return {**base, "decision": "NO_LOCAL_TRIGGER"}
    if not price["local_direction"]:
        return {**base, "decision": "COMPETING_LOCAL_DIRECTIONS"}
    spot = fresh_read(snapshot.get("spot"), "last_price", slot, at, rules)
    if not spot:
        return {**base, "decision": "STALE_SPOT"}
    raw = snapshot.get("chain")
    chain, why = valid_chain(raw, snapshot, rules)
    if why:
        return {**base, "decision": why}
    prior = previous_chain(raw, state["captures"], snapshot, rules)
    if prior is None:
        return {**base, "decision": "MISSING_PREVIOUS_COMPARABLE_CHAIN"}
    refresh = snapshot.get("refresh") or {}
    try:
        rt, quotes = timestamp(refresh["received_at"]), refresh["quotes"]
    except INPUT_ERRORS:
        return {**base, "decision": "REFRESH_UNAVAILABLE"}
    if not at <= rt < min(slot + INTERVAL, snapshot["entry_end"]):
        return {**base, "decision": "REFRESH_OUTSIDE_SLOT"}
    latest = fresh_read(quotes.get(INDEX), "last_price", slot, rt, rules)
    if not latest or latest.at < spot.at or abs((latest.at - capture_time(raw)).total_seconds()) > rules.fresh:
        return {**base, "decision": "REFRESH_SPOT_STALE"}
    refreshed = filter_structure(price, snapshot["bars"], state.get("oi_levels", {}), latest.price)
    side = refreshed["local_direction"]
    if not refreshed["opportunities"]:
        return {**base, "decision": "REFRESH_PRICE_INVALIDATED"}
    if side != price["local_direction"]:
        return {**base, "decision": "REFRESH_DIRECTION_CHANGED_OR_AMBIGUOUS"}
    grid = sorted(set(snapshot.get("listed_grid") or chain.grid))
    current, previous = record_rows(raw), record_rows(prior)
    base.update(oi_route=raw.get("oi_basis", "OPTION_CHAIN"),
                previous_oi_at=iso(capture_time(prior)), current_oi_at=iso(capture_time(raw)),
                current_atm=nearest(grid, latest.price) if grid else None)
    book = state.get("oi_levels", {})
    levels = [*price["levels"], *oi_structure(book)]
    strikes = strike_candidates(grid, latest.price, side)
    leg, other_leg = ("CE", "PE") if side == 1 else ("PE", "CE")
    strike_step = min((upper - lower for lower, upper in pairwise(grid)), default=0)
    observed_at = base["current_oi_at"]
    opposite_flow = []
    for item in book.values():
        if (not item.get("interest") or item.get("last_observed") != observed_at
                or abs(item["level"] - latest.price) > strike_step):
            continue
        own, other = (item["interest"][key]["flow"] for key in (leg, other_leg))
        if own and other:
            opposite_flow.append(other["mid_change"] - own["mid_change"])
    base["paired_premium_response"] = median(opposite_flow) if opposite_flow else None
    ranked = []
    for setup in refreshed["opportunities"]:
        if setup["side"] != side:
            continue
        last = state.get("last_closed_setup") or {}
        since_exit = setup["test_at"] if last.get("side") == side else setup["trigger_at"]
        if (setup["episode"] in state["retired_episodes"] or
                (state.get("last_exit_at") and since_exit <= state["last_exit_at"])):
            base["candidates"].append(dict(setup_id=setup["id"], reason="FRESH_INDEPENDENT_SETUP_REQUIRED"))
            continue
        if not independent_episode(last, setup, snapshot["bars"]):
            base["candidates"].append(dict(setup_id=setup["id"], reason="SAME_ZONE_NO_NEW_STRUCTURE"))
            continue
        geometry = price_geometry(snapshot["bars"], levels, setup, latest.price)
        flow = directional_flow(book, raw, latest.price, side, strike_step)
        if not flow["aligned"]:
            base["candidates"].append(dict(setup_id=setup["id"], reason="NO_ALIGNED_PAIRED_OI_FLOW", flow=flow))
            continue
        if setup["pattern"] in REVERSAL_PATTERNS and not flow["reversal_confirmed"]:
            base["candidates"].append(dict(setup_id=setup["id"], reason="REVERSAL_WITHOUT_FRESH_DIRECTIONAL_OI", flow=flow))
            continue
        for strike in strikes:
            option = chain.legs.get((strike, leg))
            key = option.key if option else None
            result = qualify_strike(snapshot, rules, setup, geometry, option, raw, current.get(key),
                                    prior, previous.get(key), quotes, latest, rt)
            row = dict(setup_id=setup["id"], pattern=setup["pattern"], side=side, strike=strike,
                       spot=latest.price, refresh_at=iso(rt), geometry=geometry, trigger_at=setup["trigger_at"],
                       flow=flow, **result)
            base["candidates"].append(row)
            if result["reason"] == "QUALIFIED":
                ranked.append({**row, "setup": setup})
    if not ranked:
        return {**base, "decision": "NO_EXECUTABLE_STRIKE"}
    ranked.sort(key=lambda x: (x["score"], -x["contract"]["spread"], -abs(x["strike"] - latest.price)), reverse=True)
    return {**base, "decision": "QUALIFIED", "selected": ranked[0]}


def open_position(row, snapshot, config):
    c,p,s=row["contract"],row["plan"],row["setup"]
    at=timestamp(row["refresh_at"])
    return dict(id=fingerprint(s["id"],c["key"],row["refresh_at"])[:24],setup_id=s["id"],strategy=VERSION,
                status="OPEN",delivery=config.mode,forward_test=True,provider=c["source"],
                instrument_key=c["key"],instrument_type=c["leg"],strike=c["strike"],expiry=c["expiry"],side=s["side"],
                opened_at=iso(at),quote_at=c["time"],delivery_deadline=iso(min(snapshot["scan"]+INTERVAL,snapshot["entry_end"])),
                monitored_through=iso(at),entry_spot=row["spot"],entry_ask=c["ask"],entry_mid=(c["bid"]+c["ask"])/2,
                entry_estimate=c["ask"],entry_evidence="REFERENCE_ASK_NOT_FILL",stop=p["stop"],
                initial_stop=p["stop"],premium_stop=p["premium_stop"],initial_premium_stop=p["premium_stop"],
                target=p["spot_targets"][0],target2=p["spot_targets"][1],premium_targets=p["premium_targets"],
                target_basis=p["target_basis"],risk_policy={"basis":"OWNER_APPROVED_MANUAL","partial":"HALF_MANUAL",
                                                            "premium_stop_points":STOP_POINTS},
                reward_risk=p["rr"],fraction=1.0,lot_size=c["lot"],a=s["a"],protection=s["anchor"],
                partial="HALF_MANUAL",iv=c["iv"],trigger=s["trigger_level"],pattern=s["pattern"],
                setup_level=s.get("level"), setup_evidence=s.get("structure_evidence"))


def close_position(snapshot,state,p,events,observed,reason,bid=None,spot=None,ambiguity=None):
    fraction=p.get("fraction",0.5 if p.get("target1_hit") else 1.0)
    # Only a recorded bid is an executable reference; option OHLC is a trade-price touch.
    points=None if bid is None else bid-p.get("entry_estimate",p["entry_ask"])
    if points is not None and p.get("t1_premium_reference") is not None:
        points=0.5*(p["t1_premium_reference"]-p.get("entry_estimate",p["entry_ask"]))+0.5*points
    p["fraction"]=0
    # Explicit manual fill requires reconciliation; reference-only virtual position may retire.
    p["status"]="EXIT_UNCERTAIN" if p.get("delivery")=="live" and p.get("reported_fill_at") else "EXITED"
    p.update(terminal_event=reason,terminal_at=iso(observed))
    kind="T2" if reason=="SECOND_OBJECTIVE" else "SL/EXIT"
    position_event(state,events,kind,p,snapshot["now"],reason,observed,premium=bid,spot=spot,
                   exit_premium_reference=bid,exit_premium_basis="OBSERVED_BID" if bid is not None else "UNKNOWN",
                   exit_fraction=fraction,reference_result_points=points,ambiguity=ambiguity or p.get("trade_stop_ambiguity"), gap_from=p.get("gap_from"),
                   quote_at=iso(observed) if bid is not None and reason != "SESSION_EXIT" else p.get("last_quote_at"))
    state.update(last_exit_slot=iso(snapshot["scan"]),last_exit_at=iso(observed),
                 last_closed_setup={"side":p["side"],"anchor":p.get("protection",p["stop"]),
                                    "closed_at":iso(observed),"reason":reason,"level":p.get("setup_level"),"trigger":p.get("trigger"),"pattern":p.get("pattern")})
    if p["status"]=="EXITED":state["position"]=None
    return dict(action=p["status"],reason=reason,premium=bid,ambiguity=ambiguity)


def held_prices(snapshot, p, rules):
    tape = snapshot.get("position_tape") or {}
    same = (tape.get("source"), tape.get("key"), tape.get("expiry")) == (
        p.get("provider"), p.get("instrument_key"), p.get("expiry")
    )
    slot, at = snapshot["scan"], snapshot["now"]
    quote = fresh_read(tape.get("quote"), "bid", slot, at, rules) if same else None
    spot = fresh_read(tape.get("spot_quote"), "last_price", slot, at, rules) if same else None
    return same, quote, spot or fresh_read(snapshot.get("spot"), "last_price", slot, at, rules)


def monitor_structure(snapshot, p, same, quote):
    """Process closed candles before a later bid. Trade lows only qualify uncertainty."""
    opened = timestamp(p["opened_at"])
    cursor = timestamp(p.get("monitored_through", p["opened_at"]))
    floor = p["premium_stop"]
    changed = timestamp(p["premium_stop_at"]) if p.get("premium_stop_at") else None
    if same:
        for bar in snapshot.get("options", []):
            known = bar.start + MINUTE
            if bar.start < opened or known <= cursor or not bar.volume:
                continue
            if bar.low <= floor:
                p.setdefault("trade_stop_ambiguity", iso(known))
                if changed and bar.start < changed:
                    p.setdefault("stop_order_ambiguity", "FLOOR_CHANGED_INSIDE_CANDLE")
    previous = timestamp(p["last_structure_at"]) if p.get("last_structure_at") else None
    breach = p.get("breach_count", 0)
    for bar in snapshot.get("bars", []):
        known = bar.start + MINUTE
        if bar.start < opened or known <= cursor:
            continue
        if previous and known - previous != MINUTE:
            breach = 0
            p.setdefault("gap_from", iso(previous + MINUTE))
        previous = known
        breach = breach + 1 if p["side"] * (bar.close - p["stop"]) <= 0 else 0
        p.update(last_structure_at=iso(known), monitored_through=iso(known), breach_count=breach)
        if breach >= 2:
            if quote and quote.at == known and quote.price <= floor:
                return known, quote.price, bar.close, "PREMIUM_STOP"
            return known, None, bar.close, "STRUCTURAL_INVALIDATION"
    return None


def extension_levels(snapshot, p, rules):
    bars, side = snapshot["bars"], p["side"]
    price_levels = structural_levels(bars, snapshot["warmup"], snapshot["open"], [])
    raw = snapshot.get("chain")
    chain, problem = valid_chain(raw, snapshot, rules)
    if not problem and chain.expiry == p["expiry"] and chain.source == p["provider"]:
        pairs = paired_oi(raw, None, snapshot, rules)
        leg = "CE" if side == 1 else "PE"
        ranked = sorted(pairs, key=lambda level: pairs[level][leg]["oi"], reverse=True)[:6]
        price_levels.extend((level, -side, "ACTIVE_OI_WALL") for level in ranked
                            if preferred_role({key: value["oi"] for key, value in pairs[level].items()}) == -side)
    return price_levels


def extend_runner(snapshot, p, rules, quote, spot, targets):
    side = p["side"]
    bars = snapshot["bars"][-3:]
    if (len(bars) < 3 or gaps_at(bars) or quote.price >= targets[1]
            or not all(side * (bar.close - p["target"]) >= .12 * p["a"] for bar in bars[-2:])
            or side * (bars[-1].close - bars[0].close) < .30 * p["a"]
            or side * (p["target2"] - spot) > .72 * p["a"]
            or quote.price < targets[0] + .25 * (targets[1] - targets[0])):
        return
    remaining = (snapshot["exit"] - snapshot["now"]) / MINUTE
    reachable = p["a"] * min(3, remaining / 3)
    candidates = [(side * (level - spot), level, source)
                  for level, role, source in extension_levels(snapshot, p, rules)
                  if role == -side and side * (level - p["target2"]) >= .55 * p["a"]
                  and 0 < side * (level - spot) <= reachable]
    if not candidates:
        return
    distance, level, source = min(candidates)
    raw = snapshot.get("chain") or {}
    matches_chain = raw.get("expiry") == p["expiry"] and raw.get("source") == p["provider"]
    row = record_rows(raw).get(p["instrument_key"]) if matches_chain else None
    contract = (snapshot.get("position_tape") or {}).get("quote") or {}
    greek = contract.get("contract") or {}
    stamp = greek.get("greeks_at")
    delta = optional(greek.get("delta"))
    if row and fresh_greeks(row, snapshot["scan"], snapshot["now"]):
        stamp = row.get("greeks_at") or row.get("greeks_received_at") or raw["received_at"]
        delta = optional(row.get("delta"))
    try:
        observed = timestamp(stamp)
        fresh = snapshot["scan"] <= observed <= snapshot["now"] and abs(observed-quote.at).total_seconds() <= rules.fresh
    except INPUT_ERRORS:
        fresh = False
    if not fresh or delta is None or not .15 <= side * delta <= 1:
        return
    observed = premium_projection(quote.price, delta, 0, None, .01, distance, 0)
    if observed <= targets[1]:
        return
    p["target2"] = level
    p["premium_targets"] = [targets[0], observed]
    p["target_basis"] = [p.get("target_basis", ["ORIGINAL_PLAN"])[0], source]
    p["target2_extended_at"] = iso(quote.at)


def manage_position(snapshot, state, _price, rules, events):
    p = state.get("position")
    if not p:
        return {"action": "FLAT"}
    if p.get("status") == "EXIT_UNCERTAIN":
        return {"action": "EXIT_UNCERTAIN"}
    if any(p.get(key) is None for key in ("premium_stop", "stop", "target", "target2")):
        state["migration_blocker"] = "UNRESOLVED_ORIGINAL_RISK_PLAN"
        return {"action": "MIGRATION_BLOCKED"}
    at, slot = snapshot["now"], snapshot["scan"]
    opened = timestamp(p["opened_at"])
    if opened.date() != at.date():
        return close_position(snapshot, state, p, events, at, "SESSION_EXIT", ambiguity="Prior session quote unavailable")
    same, quote, spot = held_prices(snapshot, p, rules)
    cursor = timestamp(p.get("monitored_through", p["opened_at"]))
    last_quote = timestamp(p["last_quote_at"]) if p.get("last_quote_at") else opened
    if quote and quote.at <= last_quote:
        quote = None
    if (slot > cursor + MINUTE and (not same or not snapshot.get("options"))) or not quote:
        p.setdefault("gap_from", iso(min(at, max(opened, cursor) + MINUTE)))
    if failure := monitor_structure(snapshot, p, same, quote):
        observed, bid, closing_spot, reason = failure
        return close_position(snapshot, state, p, events, observed, reason, bid, closing_spot,
                              "Earlier executable bid unavailable" if bid is None else None)
    if quote:
        v = quote.price
        p["last_quote_at"] = iso(quote.at)
        p["bid_min"] = min(v, p.get("bid_min", v))
        p["bid_max"] = max(v, p.get("bid_max", v))
        paired = spot and opened < spot.at <= at and abs((spot.at - quote.at).total_seconds()) <= rules.fresh
        sp = spot.price if paired else None
        if v <= p["premium_stop"]:
            return close_position(snapshot, state, p, events, quote.at, "PREMIUM_STOP", v, sp)
        targets = p.get("premium_targets")
        if targets and len(targets) == 2:
            reached = p.get("target1_hit")
            if not reached and v >= targets[0]:
                old_stop = p["premium_stop"]
                p.update(target1_hit=True, status="T1_REACHED", fraction=.5, t1_premium_reference=v,
                         t1_premium_basis="OBSERVED_BID", t1_at=iso(quote.at),
                         premium_stop=max(old_stop, targets[0]), premium_stop_at=iso(quote.at))
                position_event(state, events, "T1", p, at, "FIRST_OBJECTIVE", quote.at, spot=sp, premium=v,
                               quote_at=iso(quote.at), t1_premium_reference=v, t1_premium_basis="OBSERVED_BID",
                               old_stop=old_stop, new_stop=p["premium_stop"], gap_from=p.get("gap_from"),
                               trade_stop_ambiguity=p.get("trade_stop_ambiguity"))
            if p.get("target1_hit") and v >= targets[1]:
                return close_position(snapshot, state, p, events, quote.at, "SECOND_OBJECTIVE", v, sp)
            if reached and sp is not None and snapshot.get("bars"):
                extend_runner(snapshot, p, rules, quote, sp, targets)
        history = p.setdefault("bid_history", [])
        history.append([iso(quote.at), v, sp])
        del history[:-3]
        if p.get("target1_hit") and len(history) == 3 and all(row[2] is not None for row in history):
            consecutive = all(0 < (timestamp(b[0]) - timestamp(a[0])).total_seconds() <= 240
                              for a, b in pairwise(history))
            weak = history[0][1] > history[1][1] > v and history[0][1] - v >= .4 * STOP_POINTS
            bars = [bar for bar in snapshot.get("bars", []) if bar.start >= opened]
            pivots = local_pivots(bars[:-2], -p["side"]) if len(bars) >= 6 else []
            if consecutive and weak and pivots and not gaps_at(bars[-3:]):
                level = pivots[-1][1]
                if all(p["side"] * (bar.close - level) < 0 for bar in bars[-2:]):
                    return close_position(snapshot, state, p, events, quote.at,
                                          "POST_T1_STRUCTURE_AND_PREMIUM_WEAKNESS", v, sp)
    if at >= snapshot["exit"]:
        return close_position(snapshot, state, p, events, at, "SESSION_EXIT",
                              quote.price if quote else None, spot.price if spot else None)
    return dict(action="HOLD" if quote else "DATA_GAP", premium=quote.price if quote else None,
                premium_stop=p["premium_stop"], gap_from=p.get("gap_from"), fraction=p.get("fraction"),
                trade_stop_ambiguity=p.get("trade_stop_ambiguity"), target2_extended_at=p.get("target2_extended_at"))


def process_scan(raw_snapshot, prior_state, config=ScanConfig()):
    supplied = prior_state.get("position")
    if supplied and not raw_snapshot.get("position_tape"):
        tape = (raw_snapshot.get("instrument_tapes") or {}).get(supplied.get("instrument_key"))
        if tape:
            raw_snapshot = {**raw_snapshot, "position_tape": tape, "option_minutes": tape.get("option_minutes", [])}
    snapshot = normalize_snapshot(raw_snapshot)
    state = copy.deepcopy(prior_state)
    state.setdefault("outbox", [])
    slot, at = snapshot["scan"], snapshot["now"]
    day, events = snapshot["open"].date().isoformat(), []
    if state.get("v2_session", "") > day or state.get("last_slot", "") > iso(slot) or state.get("last_decision_at", "") > iso(at):
        return state, {"decision": "OUT_OF_ORDER_SCAN"}, {"management": {"action": "NOT_PROCESSED"}}, events
    if state.get("v2_session") != day or state.get("unified_schema") != ENGINE_SCHEMA:
        same_session = state.get("v2_session") == day
        state.update(v2_session=day, unified_schema=ENGINE_SCHEMA, captures=[], retired_episodes=[],
                     oi_levels={}, structure_memory={})
        for key in ("price", "v2_provider_prices", "trial_quote_watch"):
            state.pop(key, None)
        if not same_session:
            for key in ("last_slot", "last_exit_slot", "last_closed_setup", "oi_identity", "last_decision_at"):
                state.pop(key, None)
    same_slot = state.get("last_slot") == iso(slot)
    retry = state.get("last_scan_status") in (
        "MISSING_LATEST_CLOSED_MINUTE", "INSUFFICIENT_CONTIGUOUS_CANDLES", "INVALID_SPOT_CANDLES",
    )
    duplicate = same_slot and not retry
    raw = snapshot.get("chain")
    if raw:
        try:
            snapshot["chain"] = raw = trial_chain_metadata(raw)
        except INPUT_ERRORS:
            snapshot["chain"] = raw = None
    chain, chain_issue = valid_chain(raw, snapshot, config.rules)
    if chain_issue:
        chain = None
    source = snapshot.get("source")
    identity = state.get("oi_identity") or []
    expiry = snapshot.get("listed_expiry") or (chain.expiry if chain else identity[1] if identity and identity[0] == source else None)
    if identity != [source, expiry]:
        state.update(oi_identity=[source, expiry], oi_levels={}, captures=[])
    book = state["oi_levels"]
    opening, previous_levels = opening_levels(snapshot.get("opening_map"), snapshot, expiry)
    for strike, values in previous_levels:
        item = book.setdefault(str(float(strike)), new_oi_level(strike))
        item["opened"] = values
    tick = fresh_read(snapshot.get("spot"), "last_price", slot, at, config.rules)
    price = discover_structure(snapshot, state["structure_memory"], book, opening)
    price = select_price(price, tick.price if tick else price["last_close"]) if price["last_close"] is not None else {
        **price, "opportunities": [], "local_direction": 0}
    if chain and not duplicate:
        previous = previous_chain(raw, state["captures"], snapshot, config.rules)
        pairs = paired_oi(raw, previous, snapshot, config.rules)
        at_spot = tick.price if tick else price["last_close"]
        if at_spot is not None:
            observe_oi(book, pairs, capture_time(raw), at_spot)
    # Fresh OI is observed after the historical minute walk. Use it only at this decision,
    # never as if it were available at a preceding candle.
    if not price["gap"] and snapshot["bars"] and not duplicate:
        bars = snapshot["bars"]
        tail = bars[max(gaps_at(bars), len(bars)-90):]
        if len(tail) >= 3:
            a, m, a10 = scales(tail, snapshot["warmup"], snapshot["open"])
            price["levels"] = structural_levels(tail, snapshot["warmup"], snapshot["open"], opening) + oi_structure(book)
            price["triggers"].extend(minute_setups(tail, price["levels"], state["structure_memory"]["structure"], a, m, a10))
            price["triggers"].extend(oi_reaction_setups(tail, book, price, a, m, a10))
            price = filter_structure(price, tail, book, tick.price if tick else bars[-1].close)
    state["price"] = {"protected": price["protected"], "regime": price["regime"]}
    active = state.get("position")
    if active and config.mode == "live":
        pending = next((e for e in state["outbox"] if e.get("kind") == "ENTRY" and e["position"]["id"] == active["id"]
                        and e.get("status") in ("PENDING", "CLAIMED") and not e.get("attempted_at")), None)
        if pending and entry_delivery_expired(pending, at):
            expire_unattempted_entry(state, pending, at)
    managed = manage_position(snapshot, state, price, config.rules, events)
    decision = {"decision": "DUPLICATE_SCAN"} if duplicate else evaluate_entries(snapshot, state, config, price)
    blockers = []
    if state.get("position"):
        blockers.append("ACTIVE_POSITION")
    if state.get("migration_blocker"):
        blockers.append("STATE_MIGRATION")
    if state.get("last_exit_slot") == iso(slot):
        blockers.append("EXIT_IN_CURRENT_SLOT")
    if any(event.get("status") in ("PENDING", "CLAIMED", "DELIVERY_UNCERTAIN") for event in state["outbox"]):
        blockers.append("UNRESOLVED_NOTIFICATION")
    enabled = config.mode == "replay" or (config.mode == "live" and os.environ.get(ENTRY_APPROVAL_ENV) == "1")
    if decision.get("selected"):
        if blockers:
            decision.update(decision="POSITION_OR_OUTBOX_UNRESOLVED", blockers=blockers)
        elif not enabled:
            decision["decision"] = "SHADOW_ENTRY_DISABLED"
        else:
            row = decision["selected"]
            p = open_position(row, snapshot, config)
            state["position"] = p
            state["retired_episodes"].append(row["setup"]["episode"])
            del state["retired_episodes"][:-120]
            position_event(state, events, "ENTRY", p, timestamp(row["refresh_at"]), p["pattern"],
                           timestamp(p["quote_at"]), quote_at=p["quote_at"], execution=p["entry_evidence"])
            decision["decision"] = "ENTRY"
    if chain and not any(slot_at(snapshot["open"], capture_time(c)) == slot for c in state["captures"]):
        grid = sorted(set(snapshot.get("listed_grid") or chain.grid))
        keep = set()
        if tick and grid:
            center = grid.index(nearest(grid, tick.price))
            keep.update(grid[max(0, center - 5):center + 6])
        keep.update(item["level"] for item in book.values() if item.get("concentration"))
        position = state.get("position") or {}
        compact = [row for row in record_rows(raw).values()
                   if row["strike"] in keep or row["instrument_key"] == position.get("instrument_key")]
        state["captures"].append({**raw, "rows": compact, "spot_value": tick.price if tick else None})
        del state["captures"][:-2]
    state.update(last_slot=iso(slot), last_decision_at=iso(at))
    if not duplicate:
        state["last_scan_status"] = decision["decision"]
    levels_audit = [
        {key: item[key] for key in ("level", "interaction", "accepted", "tests", "last_observed")}
        for item in book.values()
    ]
    price_audit = {key: value for key, value in price.items() if key != "triggers"}
    audit = dict(slot=iso(slot), dispatch_at=iso(snapshot["dispatch"]), decision_at=iso(at),
                 provider=source, regime=price["regime"], protected=price["protected"], local_direction=price["local_direction"],
                 price_gap=price["gap"], price_context=price_audit, oi_levels=levels_audit, chain_issue=chain_issue,
                 management=managed, entry_mode="MODELED_REPLAY" if config.mode == "replay" else "APPROVED_LIVE" if enabled else "ENTRY_DISABLED",
                 rule_hash=fingerprint(vars(config.rules), ENGINE_SCHEMA))
    return state, decision, audit, events


def replay_session(snapshots, config=ScanConfig(), initial_state=None):
    state = initial_state or {"position": None, "outbox": []}
    results = []
    for snapshot in snapshots:
        state, decision, audit, events = process_scan(snapshot, state, config)
        results.append({"decision": decision, "audit": audit, "events": events})
    return state, results


# Provider collection, migration and existing workflow entry points.

CODE_HASH = sha256(Path(__file__).read_bytes()).hexdigest()


def normalized_provider_tick(row):
    tick = optional(row.get("tick_size_rupees"), minimum=0.000001)
    if tick is not None:
        return tick
    raw = optional(row.get("tick_size"), minimum=0.000001)
    unit = row.get("tick_size_unit")
    if raw is None or unit not in ("INR", "PAISE"):
        return None
    return raw if unit == "INR" else raw / 100


def trial_chain_metadata(chain):
    """Resolve Upstox tick units only where observed price increments identify them."""
    from decimal import Decimal

    if chain.get("source") != "UPSTOX":
        return chain
    rows = record_rows(chain)
    unlabelled = {}
    for row in rows.values():
        raw = optional(row.get("raw_tick_size"), minimum=0.000001)
        if row.get("tick_size") is None and row.get("tick_unit") is None and raw is not None:
            unlabelled.setdefault(raw, []).append(row)
    normalized = {}
    for raw, group in unlabelled.items():
        prices = {
            Decimal(str(round(value, 8)))
            for row in group
            for key in ("bid", "ask", "ltp")
            if (value := optional(row.get(key), minimum=0.01)) is not None
        }
        candidates = [
            (tick, unit)
            for tick, unit in ((Decimal(str(raw)), "INR"), (Decimal(str(raw)) / 100, "PAISE"))
            if tick >= Decimal("0.01") and len(prices) >= 2 and all(price % tick == 0 for price in prices)
        ]
        if len(candidates) == 1:
            tick, unit = candidates[0]
            normalized.update(
                {
                    row["instrument_key"]: {
                        **row,
                        "tick_size": float(tick),
                        "tick_unit": f"QUOTE_VERIFIED_{unit}",
                    }
                    for row in group
                }
            )
    return {**chain, "rows": [normalized.get(key, row) for key, row in rows.items()]} if normalized else chain


def normalize_theta(greeks):
    theta = optional(greeks.get("theta"))
    minutes = {"MINUTE": 1, "CALENDAR_DAY": 1440, "TRADING_DAY_375M": 375}.get(greeks.get("theta_unit"))
    return theta / minutes if theta is not None and minutes else None


def normalize_vega(greeks):
    vega = optional(greeks.get("vega"), minimum=0)
    unit = greeks.get("vega_unit")
    if vega is None or unit not in ("PER_IV_POINT", "PER_UNIT_IV"):
        return None
    return vega if unit == "PER_IV_POINT" else vega / 100


def entry_delivery_expired(item, now):
    if item["kind"] != "ENTRY":
        return False
    if item["position"].get("forward_test"):
        created = timestamp(item["created_at"])
        if now < created or now.date() != created.date():
            return True
    deadline = item["position"].get("delivery_deadline")
    return now >= timestamp(deadline) if deadline else now - timestamp(item["created_at"]) > INTERVAL


def expire_unattempted_entry(state, item, now):
    position_id = item["position"]["id"]
    item.update(status="EXPIRED", expired_at=iso(now), smtp_stage="EXPIRED_WITHOUT_ATTEMPT")
    for event in state["outbox"]:
        if event["position"]["id"] == position_id and event.get("status") in ("PENDING", "CLAIMED"):
            event.update(status="EXPIRED", expired_at=iso(now), smtp_stage="ENTRY_NEVER_SUBMITTED")
    position = state.get("position")
    if position and position["id"] == position_id:
        state.update(position=None, last_expired_entry=position_id)


def migration_provider(position, state):
    if provider := position.get("provider") or position.get("source"):
        return provider
    key = position["instrument_key"]
    opened = timestamp(position["opened_at"])
    sources = set()
    for provider, records in state.get("redesign_chains", {}).items():
        for raw in records:
            at = timestamp(raw["received_at"])
            if (
                abs((at - opened).total_seconds()) <= 60
                and raw["expiry"] == position["expiry"]
                and key in record_rows(raw)
            ):
                sources.add(provider)
    return next(iter(sources)) if len(sources) == 1 else None


def migrate_state(state):
    result = copy.deepcopy(state)
    version = result.get("version")
    if version not in (STATE_SCHEMA, "144.0.0", "143.0.0", "142.0.0") or any(
        k not in result for k in ("day", "position", "outbox")
    ):
        raise ScannerError("STATE_SCHEMA_OR_FIELDS_INVALID")
    if "v2_schema" in result:
        if result["v2_schema"] != V2_SCHEMA:
            raise ScannerError("V2_STATE_SCHEMA_INVALID")
        return result
    for event in result["outbox"]:
        if event.get("kind") == "ENTRY" and event.get("status") in ("PENDING", "CLAIMED"):
            event["status"] = "DELIVERY_UNCERTAIN"
            event["smtp_stage"] = "MIGRATED_ENTRY_REQUIRES_RECONCILIATION"
    if p := result["position"]:
        missing = [
            name
            for name in (
                "id",
                "side",
                "opened_at",
                "instrument_key",
                "expiry",
                "strike",
                "instrument_type",
                "stop",
                "premium_stop",
                "target",
                "target2",
                "entry_spot",
                "entry_ask",
            )
            if name not in p
        ]
        if missing:
            result["migration_blocker"] = "UNRESOLVED_ORIGINAL_RISK_PLAN"
        else:
            for field in ("stop", "premium_stop", "target", "target2", "entry_spot", "entry_ask"):
                number(p[field], minimum=0.01)
            if p["side"] not in (1, -1) or p["instrument_type"] != ("CE" if p["side"] == 1 else "PE"):
                raise ScannerError("MIGRATION_DIRECTION_CONFLICT")
            timestamp(p["opened_at"])
            date.fromisoformat(p["expiry"])
            provider = migration_provider(p, result)
            if provider is None:
                result["migration_blocker"] = "LOCKED_PROVIDER_UNVERIFIED"
            p.update(
                provider=provider,
                delivery="live",
                migrated=True,
                initial_stop=p["stop"],
                initial_premium_stop=p["premium_stop"],
                status="T1_REACHED" if p.get("target1_hit") else "OPEN",
            )
            if p.get("fraction") not in (None, 1, 0.5):
                result["migration_blocker"] = "LEGACY_POSITION_QUANTITY_UNRESOLVED"
    result.update(v2_schema=V2_SCHEMA, migration_source=version)
    return result


def load(path, today, migration=True):
    if path.exists():
        original = json.loads(path.read_text())
    else:
        original = {"version": STATE_SCHEMA, "day": today.isoformat(), "position": None, "outbox": []}
    result = migrate_state(original)
    if migration and path.exists() and "v2_schema" not in original:
        # The checked-in pre-migration revision remains the durable rollback
        # reference. This copy additionally preserves operator-local state.
        backup = path.with_name(path.name + ".before-v2")
        if not backup.exists():
            save(backup, original)
    if result["day"] != today.isoformat():
        result["day"] = today.isoformat()
        result["outbox"] = [e for e in result["outbox"] if e["status"] not in ("SENT", "EXPIRED")]
    return result


def optional_call(errors, name, fn, *args):
    try:
        return fn(*args)
    except INPUT_ERRORS as error:
        errors[name] = str(error) if isinstance(error, ScannerError) else type(error).__name__
        return None


def warmup_for(state, feed, opens, errors):
    key = iso(opens)
    cached = state.setdefault("v2_warmup", {})
    if cached.get("session") != key:
        cached.clear()
        cached["session"] = key
    if feed.source in cached:
        value = cached[feed.source]
        if "bars_by_width" in value:
            return value
        left, right = timestamp(value["opens"]), timestamp(value["closes"])
        raw = value["bars"]
    else:
        previous = optional_call(errors, "prior_session", feed.previous_session, opens.date())
        if not previous:
            return None
        day, (left, right) = previous
        raw = optional_call(errors, "prior_spot_candles", feed.historical, INDEX, "minutes/1", day, day)
        if raw is None:
            return None
    valid = optional_call(errors, "prior_candle_schema", clip_bars, raw, left, right)
    if not valid:
        return None
    rules = Rules()
    value = {
        "opens": iso(left),
        "closes": iso(right),
        "bars_by_width": {
            str(width): [bar.serialize() for bar in aggregate(valid, left, width)[-(length + limit + 3) :]]
            for width, length, limit in ((3, rules.atr3, rules.ref3), (10, rules.atr10, rules.ref10))
        },
    }
    cached[feed.source] = value
    return value


def option_snapshot(state, feed, expiry, listed, spot, slot, clock, errors):
    """Retry within this slot, then keep comparable OI on the recovered route."""
    grid = sorted({item["strike"] for item in listed})
    wing = window_for(grid, spot.price)
    if not wing:
        errors["current_chain"] = "STRIKE_WINDOW_UNAVAILABLE"
        return None, []
    atm = nearest(grid, spot.price)
    center = grid.index(atm)
    # Track the two-sided OI ladder and keep the saved pre-open concentrations in scope.
    band = set(grid[max(0, center - OPENING_REFERENCE_WING):center + OPENING_REFERENCE_WING + 1])
    mapping = state.get("map") or {}
    if mapping.get("expiry") == expiry:
        band.update(row["price"] for row in mapping.get("levels", []) if "price" in row)
    band.update(item["level"] for item in state.get("oi_levels", {}).values()
                if item["interaction"] in ("TESTING", "DEFENDED", "RETEST_HELD", "RECLAIMED"))
    position = state.get("position") or {}
    locked = position.get("instrument_key") if position.get("expiry") == expiry else None
    contracts = [item for item in listed if item["strike"] in band or item["instrument_key"] == locked]
    candidates = {
        (strike, leg)
        for side, leg in ((1, "CE"), (-1, "PE"))
        for strike in strike_candidates(grid, spot.price, side)
    }
    previous = next(
        (item for item in reversed(state.get("captures", [])) if item["source"] == feed.source
         and item["expiry"] == expiry and slot - INTERVAL <= timestamp(item["received_at"]) < slot),
        {},
    )
    routes = (
        ["FULL_MARKET_QUOTES", "OPTION_CHAIN", "OPTION_CHAIN"]
        if previous.get("oi_basis") == "FULL_MARKET_QUOTES"
        else ["OPTION_CHAIN", "OPTION_CHAIN", "FULL_MARKET_QUOTES"]
    )
    trace = []
    partial = None
    deadline = min(slot + INTERVAL, spot.at + timedelta(seconds=Rules().fresh))
    request_budget = timedelta(seconds=7)
    while routes:
        # All HTTP operations are capped at seven seconds. Leave the quote
        # refresh its own budget before accepting a new entry.
        now = clock()
        if now + 2 * request_budget > deadline:
            break
        # After the first primary failure, preserve room for Full Quotes,
        # supplementary Greeks and the refresh before retrying the primary.
        if routes == ["OPTION_CHAIN", "FULL_MARKET_QUOTES"] and now + 4 * request_budget > deadline:
            routes.reverse()
        route = routes.pop(0)
        started = perf_counter()
        attempt = {"route": route}
        try:
            raw = (
                feed.chain(expiry, contracts, clock) if route == "OPTION_CHAIN"
                else feed.chain_from_quotes(expiry, contracts, clock, slot)
            )
            raw = trial_chain_metadata(raw)
            at = capture_time(raw)
            if not slot <= at <= clock() <= deadline:
                raise ScannerError("CHAIN_OUTSIDE_CURRENT_SCAN_WINDOW")
            chain = Chain.read(raw)
            leg = chain.legs
            complete = [item for identity,item in leg.items()
                        if identity in candidates and item.oi is not None and midpoint(item) is not None]
            if not complete:
                if partial is None or len(chain.legs) > len(partial["rows"]):
                    partial = raw
                raise ScannerError("NO_FRESH_EXECUTABLE_CANDIDATE_CHAIN_ROWS")
        except INPUT_ERRORS as exc:
            attempt["status"] = str(exc) if isinstance(exc, ScannerError) else type(exc).__name__
            attempt["ms"] = round((perf_counter() - started) * 1000)
            trace.append(attempt)
            continue
        attempt.update(status="OK", ms=round((perf_counter() - started) * 1000),
                       http_age_seconds=raw.get("http_age_seconds"))
        trace.append(attempt)
        rows = list(record_rows(raw).values())
        need = [
            row["instrument_key"] for row in rows
            if ((row["strike"], row["side"]) in candidates or row["instrument_key"] == locked)
            and not fresh_greeks(row, slot, clock())
        ]
        if need and clock() + 2 * request_budget <= deadline:
            started = perf_counter()
            extra = optional_call(errors, "option_greeks", feed.option_greeks, need, clock)
            extra = {key: row for key, row in (extra or {}).items() if fresh_greeks(row, slot, clock())}
            trace.append({"route": "OPTION_GREEKS",
                          "status": errors.get("option_greeks", "OK" if extra else "NO_VALID_GREEKS"),
                          "ms": round((perf_counter() - started) * 1000)})
            if extra:
                raw = {**raw, "rows": [{**row, **extra.get(row["instrument_key"], {})} for row in rows]}
        return raw, trace
    errors["current_chain"] = trace[-1]["status"] if trace else "NO_CHAIN_TIME_BUDGET"
    return partial, trace


def sort_closed_candles(rows, cutoff):
    return [row for at, row in sorted((timestamp(row[0]), row) for row in rows) if at < cutoff]


def collect_snapshot(state, feed, opens, closes, dispatch, clock):
    started = perf_counter()
    errors = {}
    slot = min(slot_at(opens, dispatch), slot_at(opens, closes))
    position = state.get("position")
    instrument = position["instrument_key"] if position and position.get("provider") == feed.source else None
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = {
            "bars": pool.submit(optional_call, errors, "spot_candles", feed.candles),
            "directory": pool.submit(optional_call, errors, "contract_directory", feed.contracts, opens.date()),
            "initial": pool.submit(
                optional_call, errors, "initial_quote", quote_snapshot, feed, [INDEX], clock
            ),
        }
        if instrument:
            futures["option_minutes"] = pool.submit(
                optional_call, errors, "position_candles", feed.candles, instrument
            )
            futures["position_quote"] = pool.submit(
                optional_call, errors, "position_quote", quote_snapshot, feed, [INDEX, instrument], clock
            )
        captured = {name: f.result() for name, f in futures.items()}
    for field in ("bars", "option_minutes"):
        if captured.get(field):
            ordered = optional_call(errors, field + "_order", sort_closed_candles, captured[field], slot)
            captured[field] = ordered if ordered is not None else captured[field]
    frame = {
        "opens": iso(opens),
        "closes": iso(closes),
        "through": iso(slot),
        "dispatch_at": iso(dispatch),
        "source": feed.source,
        "tier": FULL_TIER,
        "spot_minutes": captured["bars"] or [],
        "option_minutes": captured.get("option_minutes") or [],
        "opening_map": state.get("map"),
        "adapter_errors": errors,
    }
    initial = captured["initial"]
    if initial:
        frame.update(spot=initial[0].get(INDEX), initial_received=iso(initial[1]))
    directory = captured["directory"]
    if directory:
        expiry, listed = directory
        spot_for_chain = fresh_read(frame.get("spot"), "last_price", slot, clock(), Rules())
        chain, trace = option_snapshot(state, feed, expiry, listed, spot_for_chain, slot, clock, errors) if (
            spot_for_chain and slot < min(closes, instant(opens.date(), 15, 0))
        ) else (None, [])
        calls = {row["strike"] for row in listed if row["side"] == "CE"}
        puts = {row["strike"] for row in listed if row["side"] == "PE"}
        frame.update(chain=chain, listed_expiry=expiry, listed_grid=sorted(calls & puts), chain_transport=trace)
        if chain and not any(
            row.get("greeks_at") and row.get("tick_size") for row in record_rows(chain).values()
        ):
            frame["tier"] = "receipt_chain_unverified_greek_or_tick"
    else:
        chain = None
    frame["decision_at"] = iso(clock())
    post = captured.get("position_quote")
    if instrument:
        quotes = post[0] if post else {}
        q = quotes.get(instrument)
        if q is not None and chain and chain["expiry"] == position["expiry"]:
            manual = position.get("forward_test")
            row = record_rows(trial_chain_metadata(chain) if manual else chain).get(instrument)
            if row:
                greek_at = row.get("greeks_at")
                greek_basis = "PROVIDER_TIMESTAMP"
                if greek_at is None and manual and feed.source == "UPSTOX":
                    greek_at = row.get("greeks_received_at") or iso(capture_time(chain))
                    greek_basis = "UPSTOX_GREEKS_RECEIPT" if row.get("greeks_received_at") else "UPSTOX_CHAIN_RECEIPT"
                q = {
                    **q,
                    "contract": {
                        "delta": row.get("delta"),
                        "gamma": row.get("gamma"),
                        "tick": row.get("tick_size"),
                        "iv": row.get("iv"),
                        "greeks_at": greek_at,
                        "greek_time_basis": greek_basis,
                    },
                }
        frame["position_tape"] = {
            "source": feed.source,
            "key": instrument,
            "expiry": position["expiry"],
            "quote": q,
            "spot_quote": quotes.get(INDEX),
        }
    if chain and initial and slot < min(closes, instant(opens.date(), 15, 0)):
        spot = fresh_read(initial[0].get(INDEX), "last_price", slot, clock(), Rules())
        grid = frame["listed_grid"]
        if spot and grid:
            center = grid.index(nearest(grid, spot.price))
            band = set(grid[max(0, center - 5):center + 6])
            keys = {row["instrument_key"] for row in listed if row["strike"] in band}
            refresh = optional_call(errors, "refresh", quote_snapshot, feed, [INDEX, *sorted(keys)], clock)
            if refresh:
                refreshed = fresh_read(refresh[0].get(INDEX), "last_price", slot, refresh[1], Rules())
                if refreshed:
                    desired = {(strike, leg) for side, leg in ((1, "CE"), (-1, "PE"))
                               for strike in strike_candidates(grid, refreshed.price, side)}
                    moved = {row["instrument_key"] for row in listed if (row["strike"], row["side"]) in desired}
                    deadline = min(slot + INTERVAL, spot.at + timedelta(seconds=Rules().fresh))
                    if moved - keys and clock() + timedelta(seconds=7) < deadline:
                        refresh = optional_call(errors, "refresh_shifted_atm", quote_snapshot, feed,
                                                [INDEX, *sorted(moved)], clock) or refresh
                frame["refresh"] = {"received_at": iso(refresh[1]), "quotes": refresh[0]}
    frame["prior_session"] = warmup_for(state, feed, opens, errors)
    frame["collection_ms"] = round((perf_counter() - started) * 1000)
    return frame


def live(state, preopen, clock, mode):
    dispatch = clock()
    day = dispatch.date()
    if state.get("migration_blocker") == "UNRESOLVED_ORIGINAL_RISK_PLAN":
        return {"decision": "POSITION_MIGRATION_RECONCILIATION", "reason": state["migration_blocker"]}
    errors = {}
    feeds = optional_call(errors, "providers", get_feeds) or []
    session = None
    known = False
    for feed in feeds:
        try:
            session = feed.session(day)
            known = True
            if session:
                break
        except INPUT_ERRORS as error:
            errors[feed.source] = type(error).__name__
    if not session:
        p = state.get("position")
        if p and not preopen and (dispatch >= instant(day, 15, 15) or timestamp(p["opened_at"]).date() != day):
            slot = min(instant(day, 15, 15), dispatch)
            snapshot = {
                "now": dispatch,
                "scan": slot,
                "exit": slot,
                "open": instant(day, 9, 15),
                "bars": [],
                "options": [],
            }
            events = []
            if mode == "shadow":
                p["delivery"] = "shadow"
            result = manage_position(snapshot, state, {}, Rules(), events)
            return {"decision": result["action"], "management": result, "events": events, "errors": errors}
        return {"decision": "NO_EXCHANGE_SESSION" if known else "CALENDAR_UNAVAILABLE", "errors": errors}
    opens, closes = session
    if preopen:
        for feed in feeds:
            try:
                expiry, listed = feed.contracts(day)
                mapping = select_provider_map(state, feed, day, expiry, listed)
                warmup_for(state, feed, opens, errors)
                return {"decision": "OPENING_MAP_SAVED", "provider": feed.source, "opening_map": mapping}
            except INPUT_ERRORS as error:
                errors[feed.source] = type(error).__name__
        return {"decision": "OPENING_MAP_UNAVAILABLE", "errors": errors}
    if dispatch < opens:
        return {"decision": "OUTSIDE_SESSION"}
    if dispatch >= closes and not state.get("position"):
        return {"decision": "SESSION_ENDED"}

    # Keep position management on the recorded provider, including migrated positions.
    frames = []
    for feed in feeds:
        frame = optional_call(
            errors, feed.source, collect_snapshot, state, feed, opens, closes, dispatch, clock
        )
        if frame is not None:
            frames.append(frame)
    if not frames:
        frames.append(
            {
                "opens": iso(opens),
                "closes": iso(closes),
                "dispatch_at": iso(dispatch),
                "decision_at": iso(clock()),
                "spot_minutes": [],
                "adapter_errors": errors,
            }
        )
    p = state.get("position") or {}
    locked = next((f for f in frames if f.get("source") == p.get("provider")), None)
    frame = locked or frames[0]
    if mode == "shadow" and p:
        p["delivery"] = "shadow"
    next_state, decision, audit, events = process_scan(
        frame,
        state,
        ScanConfig(mode=mode),
    )
    state.clear()
    state.update(next_state)
    return {
        **decision,
        "engine_audit": audit,
        "events": events,
        "replay": frame,
        "provider": frame.get("source"),
        "provider_attempts": [f for f in frames if f is not frame],
        "errors": errors,
        "migration_blocker": state.get("migration_blocker"),
    }


def legacy_frame(record, comparison=True):
    tape = record.get("replay")
    if not tape:
        return None
    if "dispatch_at" in tape:
        return tape
    opens, slot = timestamp(tape["opens"]), timestamp(tape["through"])
    recorded_start = timestamp(record["at"])
    at = timestamp(tape.get("decision_at") or record.get("entry_checked_at") or record["at"])
    # Older records distinguish collection start from completed evaluation.
    # Fall back to the audited slot when the recorded start is incompatible.
    use_recorded_start = slot <= recorded_start < slot + INTERVAL and recorded_start <= at
    raw = {
        **tape,
        "opens": iso(opens),
        "closes": iso(instant(opens.date(), 15, 30)),
        "dispatch_at": iso(recorded_start if use_recorded_start else slot),
        "decision_at": iso(max(at, slot)),
        "through": iso(slot),
        "source": record.get("provider") or (tape.get("chain") or {}).get("source"),
        "tier": "legacy_capture",
        "dispatch_basis": "RECORDED_START" if use_recorded_start else "AUDITED_CANDLE_CUTOFF",
        "close_basis": "REGULAR_SESSION_ASSUMPTION",
    }
    ref = record.get("refresh") or record.get("quote_check")
    if ref and ref.get("quotes") and ref.get("at"):
        raw["refresh"] = {"received_at": ref["at"], "quotes": ref["quotes"]}
    elif comparison and tape.get("comparison_quotes", {}).get("within_slot"):
        raw["refresh"] = tape["comparison_quotes"]
    if record.get("selected_position"):
        raw["legacy_entry"] = record["selected_position"]
    return raw


def replay_file(path, comparison):
    with path.open(encoding="utf-8") as stream:
        snapshots = [frame for record in iter_audit_rows(stream) if (frame := legacy_frame(record, comparison))]
    _, results = replay_session(snapshots, ScanConfig(mode="replay"))
    counts = {}
    for outcome in results:
        key = outcome["decision"]["decision"]
        counts[key] = counts.get(key, 0) + 1
    print(json.dumps({"file": str(path), "observations": len(results), "counts": counts}, sort_keys=True))
    return 0


def record_forward_fill(state, position_id, premium, now):
    p = state.get("position")
    price = number(premium, minimum=0.01)
    if not p or p["id"] != position_id or not p.get("forward_test") or p["status"] == "EXIT_UNCERTAIN":
        raise ScannerError("ACTIVE_FORWARD_TEST_POSITION_REQUIRED")
    distance = p["risk_policy"]["premium_stop_points"]
    if price <= distance or (p.get("reported_fill_at") and p["entry_estimate"] != price):
        raise ScannerError("MANUAL_FILL_PREMIUM_INVALID_OR_ALREADY_RECORDED")
    if not p.get("reported_fill_at"):
        p.update(entry_estimate=price, reported_fill_at=iso(now), entry_evidence="OPERATOR_REPORTED_FILL")
        p["initial_premium_stop"] = premium_stop_reference(price, distance)
        previous = p["premium_stop"]
        p["premium_stop"] = max(previous, p["initial_premium_stop"])
        if p["premium_stop"] > previous:
            p["premium_stop_at"] = iso(now)
    return {
        "decision": "FORWARD_TEST_FILL_RECORDED",
        "position_id": position_id,
        "premium": price,
        "current_premium_stop": p["premium_stop"],
    }


def run_cli(args):
    started = perf_counter()
    mode = os.environ.get("V146_MODE", "live")
    if mode not in ("live", "shadow"):
        raise ScannerError("INVALID_MODE")
    if args.replay:
        return replay_file(args.replay, args.comparison_quotes)
    now = datetime.now(IST)
    path = Path(os.environ.get("STATE_FILE", f"state/market_state_v145_{mode}.json"))
    log = Path(os.environ.get("AUDIT_DIR", "audit")) / f"market_scan_v2_{mode}_{now.date()}.jsonl"
    token = os.environ.get("NOTIFICATION_CLAIM_TOKEN", "")
    if (
        args.scan
        and mode == "live"
        and not token
        or (args.arm_delivery or args.deliver_armed)
        and (mode != "live" or not token)
    ):
        raise ScannerError("LIVE_NOTIFICATION_TOKEN_REQUIRED")
    state = load(path, now.date())
    if args.arm_delivery:
        count = stage_alerts(state, token, now, arm=True)
        save(path, state)
        print(json.dumps({"decision": "DELIVERY_ARMED", "count": count}))
        return 0
    if args.deliver_armed:
        return deliver(state, path, token)
    if args.record_fill:
        result = record_forward_fill(state, args.record_fill, args.fill_premium, now)
    elif args.reconcile_flat:
        p = state.get("position")
        position_id = args.reconcile_flat
        unresolved = [event for event in state["outbox"] if event["position"]["id"] == position_id
                      and event.get("status") in ("PENDING", "CLAIMED", "DELIVERY_UNCERTAIN")]
        matches = p["id"] == position_id if p else bool(unresolved)
        if not matches or os.environ.get("MANUAL_FLAT_CONFIRMED") != "1":
            raise ScannerError("VERIFIED_POSITION_AND_FLAT_CONFIRMATION_REQUIRED")
        for event in unresolved:
            event.update(status="EXPIRED", expired_at=iso(now), smtp_stage="OPERATOR_CONFIRMED_FLAT")
        state.update(position=None, last_exit_at=iso(now))
        state.pop("migration_blocker", None)
        result = {"decision": "OPERATOR_RECONCILED_FLAT", "position_id": position_id}
    elif args.requeue_alert:
        target = next((row for row in state["outbox"] if row["id"] == args.requeue_alert), None)
        if (
            not target
            or target["status"] != "DELIVERY_UNCERTAIN"
            or target["kind"] == "ENTRY"
            or os.environ.get("MANUAL_ALERT_UNDELIVERED_CONFIRMED") != "1"
        ):
            raise ScannerError("VERIFIED_MANAGEMENT_ALERT_AND_MAILBOX_CONFIRMATION_REQUIRED")
        for key in ("claim", "attempted_at", "smtp_stage", "smtp_error_type"):
            target.pop(key, None)
        target["status"] = "PENDING"
        result = {"decision": "OPERATOR_REQUEUED_ALERT", "alert_id": target["id"]}
    else:
        if args.scan:
            try:
                check_handoff(path)
                if state.get("migration_blocker", "").startswith("UNRESOLVED_LEGACY_STATE"):
                    state.pop("migration_blocker")
            except ScannerError as error:
                state["migration_blocker"] = str(error)
        result = live(state, args.preopen, lambda: datetime.now(IST), mode)
        if mode == "live" and args.scan:
            stage_alerts(state, token, datetime.now(IST), arm=False)
    before_save = perf_counter()
    save(path, state)
    saved = perf_counter()
    entry_mode = (result.get("engine_audit") or {}).get("entry_mode", "ENTRY_DISABLED")
    record = {
        "version": VERSION,
        "entry_mode": entry_mode,
        "mode": mode,
        "at": iso(now),
        "code_hash": CODE_HASH,
        "runtime_ms": {
            "through_state_persistence": round((saved - started) * 1000),
            "state_persistence": round((saved - before_save) * 1000),
        },
        **result,
    }
    record_audit(log, record)
    print(json.dumps({k: record[k] for k in ("version", "entry_mode", "mode", "at", "decision")}))
    return int(
        result["decision"]
        in {
            "OPENING_MAP_UNAVAILABLE",
            "CALENDAR_UNAVAILABLE",
            "POSITION_MIGRATION_RECONCILIATION",
            "MARKET_DATA_UNAVAILABLE",
        }
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_mutually_exclusive_group(required=True)
    for command in ("version", "preopen", "scan", "arm-delivery", "deliver-armed"):
        commands.add_argument(f"--{command}", action="store_true")
    commands.add_argument("--reconcile-flat", metavar="POSITION_ID")
    commands.add_argument("--requeue-alert", metavar="ALERT_ID")
    commands.add_argument("--record-fill", metavar="POSITION_ID")
    parser.add_argument("--fill-premium", metavar="POINTS")
    commands.add_argument("--replay", type=Path, metavar="AUDIT_JSONL")
    parser.add_argument(
        "--comparison-quotes", action="store_true", help="Permit separately recorded same-scan quotes in replay"
    )
    args = parser.parse_args(argv)
    if args.version:
        print(VERSION)
        return 0
    if args.comparison_quotes and not args.replay:
        parser.error("--comparison-quotes is for replay")
    if (args.fill_premium is not None) != (args.record_fill is not None):
        parser.error("--record-fill requires --fill-premium")
    try:
        if args.replay:
            return run_cli(args)
        import fcntl

        path = Path(
            os.environ.get("STATE_FILE", f"state/market_state_v145_{os.environ.get('V146_MODE', 'live')}.json")
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(".lock").open("a") as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX)
            return run_cli(args)
    except (ScannerError, ValueError, OSError, KeyError, TypeError, IndexError, OverflowError) as error:
        print(
            json.dumps({"decision": "SCANNER_ERROR", "reason": str(error), "version": VERSION}), file=sys.stderr
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
