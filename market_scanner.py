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

VERSION = "5.1.0-rc1"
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
        # Include material deeper concentrations as well as immediate neighbours.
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
            typical = median(level["closing_oi"] for level in available)
            for level in available:
                neighbor = any(abs(grid.index(level["price"]) - grid.index(p["price"])) == 1 for p in primary)
                if level in primary or level["closing_oi"] >= typical or neighbor and (level["change"] or 0) > 0:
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
            "source_at": iso(closes),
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
    mapping.update(provider=feed.source, for_day=day.isoformat())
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


def prior_structure(prior, opens):
    """Use the same fully closed prior-session bars at pre-open and on a scan."""
    warmup = {}
    if prior:
        a, b = timestamp(prior["opens"]), timestamp(prior["closes"])
        if not a < b <= opens or a.date() == opens.date():
            raise ScannerError("INVALID_PRIOR_SESSION")
        if "bars_by_width" in prior:
            warmup = {w: clip_bars(prior["bars_by_width"][str(w)], a, b, w) for w in (3, 10)}
        else:
            past = clip_bars(prior.get("bars", []), a, b)
            warmup = {w: aggregate(past, a, w) for w in (3, 10)}
    return warmup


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
    warmup = prior_structure(raw.get("prior_session"), opens)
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
ENGINE_SCHEMA = 6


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
    return grid[max(0, i - 3) : i + 4]


def strike_candidates(grid, spot, side):
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    atm = nearest(grid, spot)
    step = min((b - a for a, b in pairwise(grid)), default=0)
    return [atm - side * n * step for n in (1, 2) if step and atm - side * n * step in grid]


def premium_stop_reference(premium, points):
    return round(number(premium, minimum=0.01) - points, 8)


def position_event(state, events, kind, position, now, reason, observed, **details):
    identity = fingerprint(position["id"], kind)[:24]
    if identity in position.setdefault("event_ids", []):
        return
    position["event_ids"].append(identity)
    event = dict(
        id=identity,
        kind=kind,
        reason=reason,
        created_at=iso(now),
        detected_at=iso(now),
        observed_at=iso(observed),
        position=copy.deepcopy(position),
        status="PENDING",
        **details,
    )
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
        if value > max(directional_extent(b, side) for b in bars[i - radius : i]) and value >= max(
            directional_extent(b, side) for b in bars[i + 1 : i + radius + 1]
        ):
            result.append((i, side * value))
    return result


def level_zone(scale):
    return min(20.0, max(10.0, 0.5 * scale))


def sign(value):
    return (value > 0) - (value < 0)


def leg_for(side):
    return "CE" if side > 0 else "PE"


def range_of(bars):
    return max(b.high for b in bars) - min(b.low for b in bars)


def contiguous_tail(bars):
    for i in range(len(bars) - 1, 0, -1):
        if bars[i].start - bars[i - 1].start != MINUTE:
            return bars[i:]
    return bars


def volatility(bars, warmup, opens, rules):
    """Robust true range. Keep the overnight gap separate from intraday noise."""

    def estimate(series):
        samples = []
        for i, b in enumerate(series):
            prev = series[i - 1].close if i and series[i - 1].start.date() == b.start.date() else b.open
            samples.append(max(b.high, prev) - min(b.low, prev))
        return median(samples) if samples else 0

    minute = max(1.0, estimate(bars[-20:]))
    estimates = []
    for width, n in ((3, rules.atr3), (10, rules.atr10)):
        current = aggregate(bars[-70:], opens, width)
        typical = estimate((warmup.get(width, []) + current)[-n:])
        # Fast adaptation on a gap or range expansion, robust to a single wick.
        recent = estimate(current[-3:]) if len(current) >= 2 else 0
        estimates.append(max(typical, recent * 0.65, minute * math.sqrt(width / 2)))
    return max(minute, estimates[0]), minute, max(*estimates, 2 * minute)


def opening_seed(mapping, snapshot, expiry):
    """Only seed an identifiable prior session. Never infer expiry from the map for trading."""
    day = snapshot["open"].date()
    if not mapping:
        return None, "NO_OPENING_MAP"
    try:
        session = date.fromisoformat(mapping["session"])
        prior = mapping["prior"]
        warm = snapshot.get("prior_session")
        source = mapping.get("source_at")
        if (
            session >= day
            or (day - session).days > 7
            or timestamp(prior[0]).date() != session
            or warm
            and timestamp(warm["opens"]).date() != session
            or source
            and not session <= timestamp(source).date() <= day
            or source
            and timestamp(source) > snapshot["open"]
            or mapping.get("for_day", day.isoformat()) != day.isoformat()
            or mapping.get("provider", snapshot.get("source")) != snapshot.get("source")
        ):
            return None, "UNVERIFIED_SESSION_OR_SOURCE"
        if not expiry or mapping["expiry"] != expiry or date.fromisoformat(expiry) < day:
            return None, "MAP_EXPIRY_UNVERIFIED"
        close = number(prior[4], minimum=0.01)
        levels = {}
        for row in [*mapping["levels"], *mapping.get("nearby_levels", [])]:
            strike, leg = number(row["price"], minimum=0.01), row["side"]
            if leg not in LEGS:
                continue
            values = levels.setdefault(strike, {})
            values[leg] = number(row["closing_oi"], minimum=0)
            other = optional(row.get("opposite_closing_oi"), minimum=0)
            if other is not None:
                values.setdefault("CE" if leg == "PE" else "PE", other)
        if not levels:
            return None, "EMPTY_OPENING_MAP"
        seed = dict(
            session=session.isoformat(),
            expiry=expiry,
            close=close,
            high=number(prior[2]),
            low=number(prior[3]),
            source_at=source,
            missing=mapping.get("missing", []),
        )
        history = snapshot.get("warmup", {}).get(10, [])
        width = max(1, seed["high"] - seed["low"])
        for side, prefix in ((1, "S"), (-1, "R")):
            leg = leg_for(-side)
            strikes = [k for k in levels if levels[k].get(leg)]
            seed[prefix + "_concentrations"] = sorted(strikes, key=lambda x: -levels[x][leg])
            peak = max((levels[k][leg] for k in strikes), default=1)
            extrema = [seed["low" if side == 1 else "high"]]
            extrema.extend(x for _, x in local_pivots(history, -side))
            scores = []
            for strike in strikes:
                if side * (close - strike) < 0:
                    continue
                strength = math.sqrt(levels[strike][leg] / peak)
                confluence = max(1 / (1 + (abs(x - strike) / level_zone(width / 6)) ** 2) for x in extrema)
                tests = sum(
                    abs(-side * directional_extent(b, -side) - strike) <= level_zone(width / 6)
                    and side * (b.close - strike) > 0
                    for b in history
                )
                significance = 0.52 * strength + 0.23 * confluence + 0.15 * min(1, tests / 2) + 0.10
                score = significance / (1 + abs(strike - close) / width)
                scores.append(
                    dict(
                        level=strike,
                        oi=levels[strike][leg],
                        strength=round(strength, 5),
                        pivot_proximity=round(confluence, 5),
                        defences=tests,
                        score=round(score, 6),
                    )
                )
            scores.sort(key=lambda x: (-x["score"], abs(x["level"] - close)))
            seed[prefix + "_rank"] = scores
            for i in (1, 2):
                seed[prefix + str(i)] = scores[i - 1]["level"] if len(scores) >= i else None
        return (seed, levels), None
    except INPUT_ERRORS:
        return None, "INVALID_OPENING_MAP"


def ladder_item(strike, values, at, origin):
    # A concentration on both sides has no uncontested original role.
    call, put = values.get("CE", 0), values.get("PE", 0)
    role = sign(put - call) if min(call, put) < 0.75 * max(call, put) else 0
    return dict(
        level=strike,
        origin=origin,
        first_seen=iso(at),
        original_role=role,
        role=role,
        opened=values if origin == "PRIOR" else {},
        accepted=0,
        interaction="UNTESTED",
        tests=0,
        flips=0,
        consecutive=0,
        last_close_side=0,
    )


def advance_level(item, bar, width, noise):
    """Move the role only on consecutive closes, never on a new OI maximum."""
    level = item["level"]
    now = iso(bar.start + MINUTE)
    if now <= item.get("through", item["first_seen"]):
        return
    if item.get("through") and item["through"] != iso(bar.start):
        item.update(consecutive=0, last_close_side=0, visiting=False)
    item["through"] = now
    distance = bar.close - level
    direction = sign(distance) if abs(distance) > 0.25 * noise else 0
    item["consecutive"] = item["consecutive"] + 1 if direction == item["last_close_side"] else 1
    item["last_close_side"] = direction
    role = item["role"]
    near = bar.low <= level + width and bar.high >= level - width
    if near and not item.get("visiting"):
        item["previous_test_at"] = item.get("test_at")
        item.update(visiting=True, tests=item["tests"] + 1, test_at=now, interaction="TESTING")
    if direction and direction != role:
        if item["consecutive"] >= 2:
            item.update(
                accepted=direction,
                role=direction,
                accepted_at=now,
                interaction="ACCEPTED_BREAK" if role else "ACCEPTED_SIDE",
            )
            if role:
                item.update(flips=item["flips"] + 1, flip_at=now, previous_role=role)
                if direction == item["original_role"]:
                    item["interaction"] = "RECLAIMED"
            item.pop("provisional", None)
        elif near or role:
            item.update(provisional=direction, interaction="PROVISIONAL_BREAK")
    elif direction and direction == role:
        if item.pop("provisional", None):
            item.update(interaction="FAILED_BREAK", failed_at=now)
        elif near and abs(distance) >= 0.55 * noise:
            retest = item.get("flip_at") and item["test_at"] > item["flip_at"]
            if item.get("defended_test") != item["test_at"]:
                key = "support_holds" if role > 0 else "resistance_holds"
                item.update(defended_test=item["test_at"], **{key: item.get(key, 0) + 1})
            item.update(interaction="RETEST_HELD" if retest else "DEFENDED", defence_at=now)
    if not near and abs(distance) > width + noise:
        item["visiting"] = False


def observe_ladder(book, raw, prior, snapshot, rules, spot, step):
    """At scan time, label current interest and keep the price role independent."""
    pairs = paired_oi(raw, prior, snapshot, rules)
    observed = capture_time(raw)
    # Limit new identities to nearby listed strikes and material concentrations.
    leaders = set()
    for leg in LEGS:
        ranked = sorted(pairs, key=lambda k: -pairs[k][leg]["oi"])
        leaders.update(k for k in ranked[:6] if pairs[k][leg]["oi"])
    for strike, pair in pairs.items():
        key = str(float(strike))
        if key not in book and strike not in leaders and abs(strike - spot) > OPENING_REFERENCE_WING * step:
            continue
        values = {leg: v["oi"] for leg, v in pair.items()}
        if key not in book:
            book[key] = ladder_item(strike, values, observed, "INTRADAY")
        item = book[key]
        item.update(
            last_observed=iso(observed),
            interest=pair,
            concentration=strike in leaders,
            oi_balance=sign(values["PE"] - values["CE"]),
        )
    return len(pairs)


def path_flow(book, observed, spot, side, step, prior_spot, last):
    """Relative premiums orient the move. OI signs distinguish its possible drivers."""
    response, writing, unwinding, buildup, covering, conflict = [], [], [], [], [], []
    path, demand = [], []
    own_change = other_change = 0
    for item in book.values():
        if not observed or item.get("last_observed") != observed:
            continue
        strike = item["level"]
        if not -step <= side * (strike - spot) <= 4 * step:
            continue
        own, other = (item["interest"][leg_for(s)]["flow"] for s in (side, -side))
        if not own or not other:
            continue
        relative = own["mid_change"] - other["mid_change"]
        response.append(relative)
        path.append(strike)
        own_change += own["oi_change"]
        other_change += other["oi_change"]
        if relative <= 0 or other["mid_change"] > 0:
            conflict.append(strike)
            continue
        if (
            own["mid_change"] > 0
            and own["oi_change"] > 0
            and other["mid_change"] < 0
            and other["oi_change"] < 0
        ):
            demand.append(strike)
        if other["oi_change"] > 0 and other["mid_change"] < 0:
            writing.append(strike)
        if own["mid_change"] > 0:
            if own["oi_change"] > 0:
                buildup.append(strike)
            elif own["oi_change"] < 0:
                covering.append(strike)
        if own["oi_change"] < 0 and own["mid_change"] > 0:
            unwinding.append(strike)
    relative = median(response) if response else None
    move = side * (spot - prior_spot) if prior_spot is not None else None
    evidence = set(writing + buildup + covering)
    aligned = bool(
        relative
        and relative > 0
        and move is not None
        and move > 0
        and len(evidence) >= 2
        and len(evidence) > len(conflict)
    )
    front = max(writing, key=lambda x: side * x, default=None)
    former = last.get("front")
    # A rising opposite leg at one strike and a falling own leg at a different
    # strike need not represent a transfer of participation at either level.
    migration = sorted(set(writing).intersection(unwinding))
    forward = [x for x in migration if side * (x - spot) >= 0]
    return dict(
        aligned=aligned,
        path=sorted(path),
        migration=migration,
        own_oi_change=own_change,
        opposite_oi_change=other_change,
        net_transfer=own_change < 0 < other_change,
        forward_migration=forward,
        demand=sorted(demand),
        median_response=relative,
        signed_move=move,
        writing=sorted(writing),
        unwinding=sorted(unwinding),
        buildup=sorted(buildup),
        conflict=sorted(conflict),
        front=front,
        front_advance=side * (front - former) if former is not None and front is not None else None,
        sustained=bool(aligned and last.get("aligned")),
        advancing=bool(
            aligned
            and any(side * (k - spot) >= 0 for k in writing)
            and (unwinding or len(writing) > len(conflict) + 1)
        ),
    )


def overlap(bars, width):
    if len(bars) < 2 * width:
        return None
    a, b = bars[-2 * width : -width], bars[-width:]
    hi = min(max(x.high for x in z) for z in (a, b))
    lo = max(min(x.low for x in z) for z in (a, b))
    return max(0.0, hi - lo) / max(1.0, min(range_of(a), range_of(b)))


def wall_book(snapshot, bars, book, seed, observed, step, a, a10):
    """Construct nodes from held roles, signed paired changes and confirmed ten-minute extrema."""
    ten = aggregate(bars, snapshot["open"], 10)
    prior = snapshot["warmup"].get(10, [])
    nodes = []
    if seed:
        for key, role in (("low", 1), ("high", -1)):
            nodes.append((seed[key], role, "PRIOR_" + key.upper(), 0.72))
    for side in (1, -1):
        swings = local_pivots(ten, -side)
        for _, x in swings[-5:]:
            nodes.append((x, side, "10M_PIVOT", 0.75))
        if ten:
            edge = -side * max(directional_extent(b, -side) for b in ten[-3:])
            nodes.append((edge, side, "10M_EDGE", 0.62))
        for _, x in local_pivots(prior, -side)[-4:]:
            nodes.append((x, side, "PRIOR_PIVOT", 0.38))
    pre = {}
    for label in ("S_rank", "R_rank"):
        for wall in (seed or {}).get(label, []):
            pre[wall["level"]] = max(pre.get(wall["level"], 0), wall["score"])
    peak = max(
        [1]
        + [
            max(z["oi"] for z in r["interest"].values())
            for r in book.values()
            if observed and r.get("last_observed") == observed
        ]
    )
    for w in book.values():
        level = w["level"]
        active = bool(observed and w.get("last_observed") == observed)
        role = w["role"]
        if active:
            own = w["interest"]["PE" if role == 1 else "CE"]
            other = w["interest"]["CE" if role == 1 else "PE"]
            size = math.sqrt(max(own["oi"], other["oi"] * 0.5) / peak)
            w["relative_size"] = size
            # Positive pressure reinforces this role. A flip starts a new evidence sequence.
            q = own.get("flow")
            q2 = other.get("flow")
            defence = 0
            if q and q2 and role:
                defence = (
                    int(q["classification"] == "WRITING")
                    - int(q["mid_change"] > 0 and q["oi_change"] != 0)
                    + int(q2["mid_change"] > 0 and q2["oi_change"] != 0)
                    - int(q2["classification"] == "WRITING")
                ) / 2
            carried = (
                w.get("role_pressure", 0)
                if q
                and q2
                and w.get("pressure_role") == role
                and w.get("route") == snapshot["chain"].get("oi_basis", "OPTION_CHAIN")
                else 0
            )
            w.update(
                role_pressure=0.65 * defence + 0.35 * carried,
                instant_pressure=defence,
                pressure_role=role,
                route=snapshot["chain"].get("oi_basis", "OPTION_CHAIN"),
            )
        confluence = max((weight for x, _, _, weight in nodes if abs(x - level) <= level_zone(a)), default=0)
        tested = min(1, w["tests"] / 2) if w.get("defence_at") else 0
        w["significance"] = round(
            0.28 * pre.get(level, 0)
            + 0.44 * w.get("relative_size", 0)
            + 0.15 * confluence
            + 0.1 * tested
            + 0.10 * bool(w.get("flip_at"))
            + 0.10 * bool(w.get("concentration"))
            + 0.09 * (w.get("role_pressure", 0) if active else 0),
            5,
        )
    ranked = sorted(book.values(), key=lambda w: -w["significance"])
    for w in ranked:
        if not (w["opened"] or w.get("concentration") or w.get("defence_at") or w["significance"] >= 0.25):
            continue
        nodes.append((w["level"], w["role"], "OI_" + w["interaction"], w["significance"]))
    return nodes, ten


def corridor_step(memory, nodes, bars, ten, step, a, noise, a10, prior_close, flows):
    """A crossing is provisional until accepted. The protected swing survives a pause."""
    close = bars[-1].close
    width = level_zone(a)
    base = memory.get("corridor", {})
    corridor = {}
    crossed = []
    for side, label in ((1, "floor"), (-1, "ceiling")):
        old = base.get(label)
        if old and all(side * (b.close - old["level"]) < -0.25 * noise for b in bars[-2:]):
            crossed.append(dict(side=-side, level=old["level"], source=old["source"]))
            old = None
        possible = []
        for x, role, src, quality in nodes:
            distance = side * (close - x)
            if distance < 0 or role not in (0, side):
                continue
            score = quality / (1 + distance / max(step, a10))
            if src.startswith("OI_"):
                score *= 1.45
            possible.append(dict(level=x, source=src, weight=quality, score=score))
        best = max(possible, key=lambda p: p["score"], default=None)
        # Retain a tested boundary through ordinary reranking. Move on acceptance or a new interior wall.
        if old:
            replacement = next((p for p in possible if p["level"] == old["level"]), old)
            if not best or side * (best["level"] - old["level"]) <= 0 or best["score"] < replacement["score"]:
                best = replacement
        corridor[label] = best
    # A provisional incursion must not invert the channel or manufacture a zero-width range.
    bottom, top = corridor["floor"], corridor["ceiling"]
    if bottom and top and bottom["level"] >= top["level"]:
        if base.get("floor") == bottom or base.get("ceiling") != top and bottom["weight"] >= top["weight"]:
            corridor["ceiling"] = None
        else:
            corridor["floor"] = None
    previous = memory.get("protected", 0)
    bias = previous
    window = bars[-20:]
    recent = bars[-10:]
    hi = max(b.high for b in window)
    lo = min(b.low for b in window)
    swing = hi - lo
    progress = close - recent[0].open
    travel = abs(recent[0].close - recent[0].open) + sum(abs(b.close - x.close) for x, b in pairwise(recent))
    efficiency = abs(progress) / max(noise, travel)
    ov3 = overlap(bars, 3) or 0.0
    ov10 = overlap(bars, 10) or 0.0
    opening = bars[0].open
    if "opening" not in memory:
        seed = memory.get("seed", {})
        ranks = [seed.get(k) for k in ("S1", "S2", "R1", "R2")]
        passed = [x for x in ranks if x and (opening - x) * (prior_close - x) <= 0] if prior_close else []
        memory["opening"] = dict(
            price=opening,
            prior=prior_close,
            gap=opening - prior_close if prior_close else None,
            gap_walls=passed,
            location={k: opening - seed[k] for k in ("S1", "S2", "R1", "R2") if seed.get(k)},
        )
    ref = prior_close or opening
    thrust = close - ref
    gap_confirmed = any((close - x) * thrust > 0 for x in memory["opening"]["gap_walls"])
    if not bias and abs(thrust) > (noise if gap_confirmed else max(noise, 0.45 * a)):
        bias = sign(thrust)
    direction = sign(progress)
    pairs = [bars[-6:-3], bars[-3:]]
    steps = 0
    if len(bars) >= 6:
        steps = sign(min(b.low for b in pairs[1]) - min(b.low for b in pairs[0])) + sign(
            max(b.high for b in pairs[1]) - max(b.high for b in pairs[0])
        )
    drive = bool(
        direction
        and abs(progress) > 0.65 * a
        and efficiency > 0.34
        and (
            direction * steps > 0
            or flows[direction]["sustained"]
            or any(c["side"] == direction for c in crossed)
        )
    )
    # Count separate excursions outside the preceding range which closed
    # back inside it. Do not count every bar in the same excursion.
    failures = 0
    if len(window) == 20:
        lower, upper = min(b.low for b in window[:10]), max(b.high for b in window[:10])
        outside = 0
        for b in recent:
            attempt = int(b.high > upper) - int(b.low < lower)
            if lower <= b.close <= upper and (outside or attempt):
                failures += 1
            outside = int(b.close > upper) - int(b.close < lower)
    rotation = bool(failures >= 2 and ov10 > 0.5 and efficiency < 0.34)
    pause = rotation or not drive or (ov3 > 0.7 and ov10 > 0.6 and abs(progress) < 0.55 * a10)
    guard = memory.get("guard")
    if bias and guard is None:
        guard = lo if bias > 0 else hi
    broken = bool(bias and all(bias * (b.close - guard) < -0.25 * noise for b in bars[-2:]))
    if (
        bias
        and direction == -bias
        and drive
        and broken
        and (flows[direction]["aligned"] or not flows[direction]["path"] and abs(progress) > a)
    ):
        bias = direction
        guard = lo if bias > 0 else hi
    if bias:
        # Advance a guard only behind a completed swing in the protected direction.
        turns = local_pivots(bars[-32:], -bias, 2)
        if drive and direction == bias and turns:
            x = turns[-1][1]
            if bias * (close - x) > a and bias * (x - guard) > 0:
                guard = x
        wall = corridor["floor" if bias == 1 else "ceiling"]
        if wall and bias * (close - wall["level"]) > max(a, width) and bias * (wall["level"] - guard) > 0:
            guard = wall["level"]
    if previous and bias != previous:
        regime = "BEARISH_TO_BULLISH" if bias == 1 else "BULLISH_TO_BEARISH"
    elif pause or direction != bias or not bias:
        regime = "SIDEWAYS"
    else:
        regime = "CONTINUOUS_BULLISH" if bias == 1 else "CONTINUOUS_BEARISH"
    # Project a lane beyond the nearer edge. Retain significant lower or higher walls.
    routes = {}
    for side in (1, -1):
        ahead = sorted(
            (side * (x - close), x, src, weight)
            for x, role, src, weight in nodes
            if side * (x - close) > 0 and src.startswith("OI_") and weight >= 0.25
        )
        routes[leg_for(side)] = [
            dict(
                level=x,
                strength=w,
                kind=src,
                weakening=x in flows[side]["unwinding"] or x in flows[side]["demand"],
            )
            for _, x, src, w in ahead[:4]
        ]
    # Separate the state of the long-lived corridor from the current direction of travel.
    if crossed:
        memory["last_cross"] = dict(**crossed[-1], at=iso(bars[-1].start + MINUTE))
    memory.update(protected=bias, guard=guard, corridor=corridor)
    return dict(
        protected=bias,
        guard=guard,
        previous_bias=previous,
        regime=regime,
        opening=memory["opening"],
        corridor=corridor,
        prior_corridor=base,
        routes=routes,
        accepted=crossed,
        last_cross=memory.get("last_cross"),
        step=step,
        noise=noise,
        a=a,
        a10=a10,
        pause=pause,
        contained=pause and ov10 > 0.5,
        failed_expansions=failures,
        phase=(
            "ROTATION"
            if rotation
            else "PROTECTED_PAUSE"
            if pause and bias and not broken
            else "COUNTERMOVE"
            if direction == -bias and bias
            else "BALANCE"
            if pause
            else "DRIVE"
        ),
        overlap_3=ov3,
        overlap_10=ov10,
        progress=progress,
        staircase=steps,
        efficiency=efficiency,
        span=swing,
        range_10=range_of(recent),
        high=hi,
        low=lo,
        completed_10=[(b.low, b.high) for b in ten[-3:]],
        nodes=nodes,
    )


def assess_corridor(bars, price, side, flow, spot):
    """Use signed prices so both sides share exactly the same reaction and continuation rules."""
    a, noise = price["a"], price["noise"]
    zone = level_zone(price["a10"])
    window = bars[-36:]
    last = window[-3:]
    prior = window[:-3]
    # In directional coordinates the adverse edge is always the lower bound.
    lows = [-directional_extent(b, -side) for b in window]
    highs = [directional_extent(b, side) for b in window]
    c = side * last[-1].close
    origin = side * last[0].open
    speed = c - origin
    break_line = max(highs[-13:-3], default=origin)
    push = c - break_line
    edge = min(lows)
    k = min(range(max(0, len(window) - 6), len(window)), key=lambda i: lows[i])
    test = lows[k]
    swing = c - test
    prev = [
        (i, p)
        for i, p in enumerate(lows[: max(0, k - 1)])
        if (i == 0 or p <= lows[i - 1])
        and p <= lows[i + 1]
        and abs(p - test) <= zone
        and max(highs[i + 1 : k], default=p) - max(p, test) >= max(noise, 0.4 * a)
    ]
    # A higher retest after the initial low can confirm before a broad trend change.
    retests = [
        i
        for i in range(k + 2, len(window) - 1)
        if lows[i] <= lows[i - 1]
        and lows[i] <= lows[i + 1]
        and 0 <= lows[i] - test <= zone
        and max(highs[k + 1 : i]) - lows[i] > 0.45 * noise
    ]
    double = bool(prev or retests)
    first = min(prev, key=lambda x: x[1])[0] if prev else k
    nearest = [
        (x, kind, q)
        for x, role, kind, q in price["nodes"]
        if abs(side * x - test) <= zone and role in (side, 0) and not kind.startswith("PRIOR_PIVOT")
    ]
    wall = max(nearest, key=lambda z: z[2] / (1 + abs(side * z[0] - test) / zone), default=None)
    location = side * wall[0] if wall else test
    outer = test <= edge + zone
    opp = price["protected"] == -side
    crossing = any(x["side"] == side for x in price["accepted"])
    wall_cross = any(x["side"] == side and x["source"].startswith("OI_") for x in price["accepted"])
    local = max(highs[max(0, k - 1) : k + 1], default=origin)
    recovered = c > local or (
        k < len(window) - 1 and c > max(highs[k + 1 : -1], default=test + noise) and swing > 0.65 * a
    )
    reclaimed = bool(wall and test <= location and c >= location + 0.3 * noise)
    higher = double and (test > lows[first] + 0.15 * noise or bool(retests))
    impulse = c - side * window[-2].close
    local_break = c > highs[-2] or (impulse > 0.35 * noise and c > max(side * b.close for b in last[:-1]))
    recovered = recovered or (local_break and swing > noise and c > origin - 0.15 * noise)
    previous_edge = min(lows[:-3], default=test)
    sweep = bool(prior and test < previous_edge and c > previous_edge + 0.25 * noise)
    significant = [x for x in nearest if x[1].startswith("OI_") and x[2] >= 0.35]
    aligned_wall = bool(significant)
    staircase = k < len(window) - 2 and lows[-1] > lows[-2] > test and c > highs[-2] and c > highs[k]
    reaction = bool(aligned_wall and outer and staircase and swing > a and speed > 0.5 * a)
    at_edge = bool(outer and aligned_wall and abs(test - location) <= zone)

    turn = bool(outer and (wall or double) and (double or reclaimed or sweep))
    if reaction or (not turn and double and wall and side * price["progress"] > 0 and higher and recovered):
        turn = True
    trend = bool(not opp and side * price["progress"] > 0)
    opening = (
        len(window) <= 6
        and iso(window[0].start) == price["session_start"]
        and side * (last[-1].close - (price["opening"]["prior"] or window[0].open)) > 0
    )
    released = push > 0 and speed > 0
    probing = bool(wall and swing > noise * 0.25 and speed > 0)
    candidate = turn or (double and speed > 0) or probing or opening or released or (crossing and speed > 0)
    from_retest = bool(
        wall
        and wall[1].startswith("OI_")
        and price["last_cross"]
        and price["last_cross"]["side"] == side
        and abs(side * price["last_cross"]["level"] - test) <= zone
        and c > location + 0.5 * noise
        and price["overlap_10"] < 0.5
    )
    reasons = []
    pattern = "CORRIDOR_RETEST"
    evidence = dict(
        test=side * test,
        previous=side * lows[first] if double else None,
        level=wall,
        outer=outer,
        double=double,
        higher=higher,
        stair_rise=staircase,
        reclaimed=reclaimed,
        sweep=sweep,
        recovered=recovered,
        progress=speed,
        breakout=side * break_line,
        penetration=push,
        released=released,
        crossing=crossing,
        wall_cross=wall_cross,
        opposed=opp,
    )
    boundary = price["prior_corridor"].get("floor" if side > 0 else "ceiling")
    from_edge = bool(boundary and abs(side * boundary["level"] - test) <= zone)
    evidence.update(from_edge=from_edge, aligned_wall=aligned_wall, reaction=reaction)
    progress = side * price["progress"]
    accelerating = bool(flow["sustained"] and flow["advancing"])
    path = price["routes"][leg_for(side)]
    crossed_wall = bool(path and side * (spot - path[0]["level"]) > 0)
    breakout = bool(released and accelerating and (at_edge or progress > noise))
    # A reversal needs a separated test or a failed penetration with a local swing break.
    defended = bool(outer and recovered and (higher or sweep and local_break or reaction))
    # A confirmed change in the role of an established wall supersedes a
    # local test when the path is already advancing with the protected swing.
    accepted_drive = bool(
        wall_cross
        and not opp
        and higher
        and recovered
        and accelerating
        and (
            speed > noise
            or reclaimed
            and speed > 0.5 * noise
            and not released
            and not outer
            or released
            and flow["net_transfer"]
            and any(x["level"] in flow["migration"] for x in price["accepted"] if x["side"] == side)
        )
    )
    turning = bool(turn and not accepted_drive and (opp or not released or price["pause"]))
    overlap = price["overlap_10"] > 0.5 and price["overlap_3"] > 0.5
    # During a pullback the net three-minute candle can still be adverse.
    # Require a completed higher low / lower high at the retained wall,
    # then a fresh price beyond the last two closed candles. Recheck the
    # break at the executable quote. This never promotes the broad bias.
    probe_line = max(highs[-2:])
    early_retest = bool(
        speed <= noise
        and higher
        and from_edge
        and aligned_wall
        and wall
        and boundary["source"].startswith("OI_")
        and wall[0] == boundary["level"]
        and c > location
        and side * spot > probe_line
        and accelerating
        and side * spot - c >= noise * 0.5
        and side * spot - test <= price["a10"]
        and (outer or trend and flow["forward_migration"])
    )
    # A second independent visit may lie beyond the local candle window.
    failed_return = bool(
        at_edge
        and from_edge
        and sweep
        and recovered
        and speed > noise
        and wall[0] in price["retested_levels"]
        and not overlap
        and flow["aligned"]
        and (flow["forward_migration"] or wall[0] in flow["demand"])
    )
    # The defended level can rise (fall for puts) before the old session
    # extreme drops out of the lookback. Use the ledger's reclaimed role.
    role_recovery = bool(
        opp
        and from_edge
        and higher
        and recovered
        and reclaimed
        and speed > noise
        and wall[1] == "OI_RECLAIMED"
        and wall[0] == boundary["level"]
        and wall[0] in flow["writing"]
        and flow["advancing"]
        and side * spot > location
    )
    # An overnight gap can leave the protected bias pointing away from
    # an intraday rejection. Compare the second opening leg with the first.
    gap_rejection = bool(
        len(window) == 6
        and iso(window[0].start) == price["session_start"]
        and side * (price["opening"]["gap"] or 0) < -price["a10"]
        and at_edge
        and double
        and reclaimed
        and speed > noise
        and wall[0] in flow["writing"]
        and flow["advancing"]
        and side * spot > break_line
        and side * spot - break_line < noise
    )
    evidence.update(
        quote_retest=early_retest,
        failed_return=failed_return,
        role_recovery=role_recovery,
        gap_rejection=gap_rejection,
    )
    if not candidate and not early_retest:
        reasons.append("NO_WALL_REACTION_OR_RELEASE")
    if opening:
        pattern = "OPENING_DRIVE"
        if speed < 0.45 * a or len(window) < 6 and (speed < a or speed > price["a10"]):
            reasons.append("OPENING_NOT_RESOLVED")
        if (
            path
            and not (crossing or released)
            and side * (path[0]["level"] - spot) < noise
            and not path[0]["weakening"]
        ):
            reasons.append("OPENING_REJECTED_AT_INTACT_WALL")
    elif gap_rejection:
        pattern = "CORRIDOR_RELEASE"
    elif early_retest or failed_return or role_recovery:
        pattern = "BOUNDARY_DEFENCE"
        candidate = True
    elif turning:
        pattern = "BOUNDARY_DEFENCE"
        if not defended or not (from_edge or aligned_wall):
            reasons.append("NO_DEFENDED_CORRIDOR_EDGE")
        # A new extreme against the protected swing needs a genuine second leg.
        failed_push = double and sweep and local_break and (staircase or progress > noise or crossing)
        pivot_defence = bool(from_edge and higher and staircase and flow["sustained"] and flow["demand"])
        if opp and not (
            pivot_defence or at_edge and (higher or failed_push or not double and not reclaimed and reaction)
        ):
            reasons.append("UNSEPARATED_PULLBACK")
        if (
            opp
            and progress < -price["a"]
            and not (flow["sustained"] and higher and local_break and speed > noise)
        ):
            reasons.append("PULLBACK_IN_PROTECTED_SWING")
        if (
            opp
            and speed < 0.5 * a
            and not (
                reclaimed
                and local_break
                or not overlap
                and higher
                and staircase
                and flow["demand"]
                and speed > 0
            )
        ):
            reasons.append("WEAK_COUNTER_MOVE")
        if not opp and speed < noise and not (local_break and higher and aligned_wall):
            reasons.append("AWAIT_REACTION_BREAK")
        if overlap and not (
            local_break
            or reaction
            and released
            or higher
            and reclaimed
            and speed > noise
            or sweep
            and flow["demand"]
            or breakout
        ):
            reasons.append("INTERNAL_ROTATION")
        if (
            overlap
            and progress < noise
            and not (sweep and flow["demand"] or higher and (local_break or speed > a * 0.9) or breakout)
        ):
            reasons.append("CONTAINED_PAUSE")
        if (
            overlap
            and not released
            and abs(progress) < noise
            and not (sweep or higher and (local_break and not reclaimed or speed > noise * 1.7))
        ):
            reasons.append("NO_PROGRESS_IN_RANGE")
        if overlap and not (
            flow["sustained"] or flow["advancing"] or (from_edge and sweep and aligned_wall and speed > noise)
        ):
            reasons.append("RANGE_WITHOUT_PERSISTENCE")
        if overlap and not aligned_wall and not released:
            reasons.append("INTERIOR_SWING")
        if overlap and speed <= 0 and progress < noise:
            reasons.append("STALL_AT_EDGE")
        if swing > price["a10"] and not (higher and released or breakout):
            reasons.append("REACTION_TOO_LATE")
    elif released or crossing:
        pattern = "CORRIDOR_RELEASE"
        if not accepted_drive and (not released or speed < 0.3 * a or price["pause"] and push < 0.25 * noise):
            reasons.append("TEST_NOT_RELEASED")
        if opp and not (breakout and (crossing or at_edge)):
            reasons.append("OPPOSED_WITHOUT_DEFENCE")
        if price["overlap_10"] > 0.6 and not (
            accepted_drive
            or progress > noise
            and (flow["sustained"] or crossing and higher and flow["advancing"] and flow["demand"])
            or push > noise
            and crossing
        ):
            reasons.append("UNCONFIRMED_RANGE_RELEASE")
        if not (flow["sustained"] or flow["demand"] or crossing and push > noise):
            reasons.append("NO_ESTABLISHED_ROUTE")
    elif not (
        trend
        and aligned_wall
        and (double and recovered or from_retest)
        and speed > 0.55 * noise
        and progress > noise
    ):
        reasons.append("PREPARED_WALL_TEST")

    if not opening:
        # A repeatedly recrossed level has two-sided trade. A candle
        # overshoot that retreats back into noise needs participation
        # at that wall to distinguish a break from another failed test.
        if (
            released
            and side * spot < c
            and side * spot - break_line < noise
            and any(
                abs(side * x - break_line) <= noise and x not in flow["migration"]
                for x in price["contested_levels"]
            )
        ):
            reasons.append("REJECTED_CONTESTED_BREAK")
        if price["phase"] == "ROTATION" and not (
            from_edge or outer and aligned_wall or wall_cross or released and flow["forward_migration"]
        ):
            reasons.append("FAILED_EXPANSIONS_INSIDE_RANGE")
        if pattern == "CORRIDOR_RETEST" and progress > price["a10"] and swing > price["a10"]:
            reasons.append("RETEST_ALREADY_EXTENDED")
        # Price clearing a small local maximum inside an established range does
        # not release the corridor. Look for migration toward the actual edge.
        if (
            released
            and price["overlap_10"] > 0.6
            and not wall_cross
            and not (flow["advancing"] or flow["demand"] or progress > price["a10"])
        ):
            reasons.append("BREAK_INSIDE_CORRIDOR")
        # A small overshoot inside two overlapping ranges is still a test, even when
        # the quote briefly pokes through the wall on the new side of the close.
        held_edge = price["prior_corridor"].get("ceiling" if side > 0 else "floor")
        if (
            held_edge
            and released
            and not crossing
            and (c >= side * held_edge["level"] and side * spot < side * held_edge["level"])
        ):
            reasons.append("BREAK_REJECTED_AT_RETAINED_EDGE")
        if (
            held_edge
            and overlap
            and released
            and not crossing
            and not higher
            and not accelerating
            and (
                abs(side * held_edge["level"] - c) < noise and side * spot < side * held_edge["level"] + noise
            )
        ):
            reasons.append("UNACCEPTED_RANGE_EDGE")
        # Require space on both the closed candle and the quote. A fresh release may
        # lead a wall flip if participation across that specific wall supports it.
        if (
            path
            and side * path[0]["level"] - c < noise
            and not (
                path[0]["weakening"]
                and (
                    crossed_wall
                    and (breakout or reaction and higher)
                    or not opp
                    and breakout
                    and side * spot >= c
                    or reaction
                    and not reclaimed
                    and flow["demand"]
                    and not released
                )
            )
        ):
            reasons.append("CLOSED_IN_WALL_ZONE")
        if (
            path
            and not crossed_wall
            and side * (path[0]["level"] - spot) < noise
            and speed > noise
            and not (
                path[0]["weakening"]
                and (
                    breakout
                    and c < side * spot
                    and not turning
                    or not released
                    and reaction
                    and flow["demand"]
                )
            )
        ):
            reasons.append("APPROACHING_OPPOSING_WALL")
        if (
            side * spot < c - noise
            or released
            and price["overlap_10"] > 0.6
            and side * spot < c - 0.5 * noise
        ):
            reasons.append("FAILED_BREAK_ON_QUOTE")
        if released and abs(progress) > price["a10"] and not (outer and higher) and not at_edge:
            reasons.append("RELEASE_ALREADY_TRAVELLED")
        elif not (accepted_drive or higher and released and outer or breakout and at_edge) and (
            push > a
            or released
            and progress > price["a10"]
            and not crossing
            or side * spot - test > max(1.4 * price["a10"], 2.3 * a)
        ):
            reasons.append("RELEASE_ALREADY_TRAVELLED")
        if (
            released
            and progress > price["a10"]
            and not crossing
            and not higher
            and (not path or abs(side * path[0]["level"] - c) > zone)
        ):
            reasons.append("NO_NEW_BREAK_AFTER_IMPULSE")
        if speed > max(1.35 * price["a10"], 2.1 * a):
            reasons.append("EXHAUSTED_IMPULSE")
    if side * spot < test or (swing < noise * 0.5 and not early_retest):
        reasons.append("REACTION_LOST")
    # Independent spot-only diagnostic, evaluated even without a chain or mapped levels.
    price_signal = bool(
        (opening and speed >= 0.45 * a and (len(window) >= 6 or a <= speed <= price["a10"]))
        or (
            outer
            and recovered
            and (higher or sweep and local_break)
            and speed > 0.5 * noise
            and swing <= price["a10"]
            and (not overlap or local_break)
        )
        or (
            released
            and speed > 0.3 * a
            and progress > noise
            and push <= a
            and progress <= price["a10"]
            and (not overlap or push > noise)
        )
    )
    ready = not reasons
    if not flow["aligned"]:
        reasons.append("NO_PAIRED_PARTICIPATION")
    elif opp and not (flow["advancing"] or flow["demand"] or flow["sustained"]):
        reasons.append("NO_PATH_MIGRATION")
    elif not (flow["writing"] or flow["unwinding"] or flow["demand"]):
        reasons.append("NO_PATH_MIGRATION")
    trigger = (
        max(test + 0.25 * noise, min(c, local))
        if pattern == "BOUNDARY_DEFENCE"
        else (origin if opening else break_line)
    )
    if early_retest:
        trigger = probe_line
    elif pattern == "CORRIDOR_RETEST":
        trigger = origin
    if accepted_drive and not released:
        trigger = side * next(
            x["level"] for x in price["accepted"] if x["side"] == side and x["source"].startswith("OI_")
        )
    if pattern == "BOUNDARY_DEFENCE" and released and breakout and crossed_wall:
        # The retest has become a release. Protect the base of the new break.
        pattern = "CORRIDOR_RELEASE"
        trigger = break_line
    if pattern in ("CORRIDOR_RELEASE", "OPENING_DRIVE"):
        k = min(range(len(window) - 3, len(window)), key=lambda i: lows[i])
        test = lows[k]
    return dict(
        side=side,
        pattern=pattern,
        spot_signal=price_signal,
        price_ready=ready,
        reasons=reasons,
        reason=reasons[0] if reasons else "CONFIRMED",
        evidence=evidence,
        candidate=bool(candidate),
        level=side * location if pattern != "CORRIDOR_RELEASE" else side * trigger,
        trigger_level=side * trigger,
        anchor=side * test,
        test_at=iso(window[k].start + MINUTE),
        first_test=iso(window[first].start + MINUTE),
        priority=(not reasons, ready, flow["aligned"], speed),
    )


def prepare_corridor(memory, cases, price, snapshot, spot, grid, chain):
    """Keep a single ATM family through a test, confirmation and release."""
    at = iso(snapshot["scan"])
    old = memory.get("setup")
    retired = None
    if old:
        s = old["side"]
        if old["expiry"] and chain and chain.expiry != old["expiry"]:
            retired = "EXPIRY_CHANGED"
        elif s * (spot - old["anchor"]) < -0.25 * price["noise"]:
            retired = "DEFENCE_FAILED"
        elif s * (spot - old["origin"]) >= old["reach"]:
            retired = "ROOM_CONSUMED"
        elif old["prepared_at"] < iso(snapshot["scan"] - timedelta(minutes=36)):
            retired = "TEST_OUTSIDE_STRUCTURE"
        if retired:
            old = None
            memory.pop("setup", None)
    case = max(
        (c for c in cases if c["candidate"] and (c["evidence"]["progress"] > 0 or c["price_ready"])),
        key=lambda c: c["priority"],
        default=None,
    )
    if not chain:
        case = next((c for c in cases if c["spot_signal"]), case)
    if (
        old
        and case
        and old["side"] != case["side"]
        and not case["priority"][2]
        and old["side"] * (spot - old["anchor"]) > 0
    ):
        return None, retired
    if not case:
        return None, retired
    side = case["side"]
    renew = (
        not old
        or old["side"] != side
        or old["test_at"] < case["test_at"]
        and (
            old.get("actionable_at")
            or side * (case["anchor"] - old["anchor"]) > price["a"]
            or side * (old["anchor"] - case["anchor"]) > level_zone(price["a"])
        )
    )
    if renew:
        if old:
            retired = "NEW_REACTION"
        key = fingerprint(at, side, case["test_at"])[:20]
        old = dict(
            id=key,
            episode=key,
            prepared_at=at,
            side=side,
            origin=spot,
            atm=nearest(grid, spot) if grid else None,
            strikes=strike_candidates(grid, spot, side),
            keys={},
            expiry=chain.expiry if chain else snapshot.get("listed_expiry"),
            reach=max(price["a10"], price["step"], price["a"] * 1.7),
            first_test=case["first_test"],
        )
    if not old["strikes"] and grid:
        old.update(atm=nearest(grid, old["origin"]), strikes=strike_candidates(grid, old["origin"], side))
    if chain:
        old["expiry"] = chain.expiry
        for strike in old["strikes"]:
            if opt := chain.legs.get((strike, leg_for(side))):
                old["keys"].setdefault(str(float(strike)), opt.key)
    old.update(
        {k: case[k] for k in ("level", "anchor", "test_at", "pattern", "trigger_level", "reason", "reasons")}
    )
    old.update(structure_evidence=case["evidence"], a=price["a"])
    if case["price_ready"]:
        old.setdefault("trigger_at", at)
    if not case["reasons"]:
        old.setdefault("confirmed_at", at)
    memory["setup"] = old
    return old, retired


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
        grouped.setdefault(float(row["strike"]), {})[row["side"]] = dict(oi=oi, mid=mid, flow=part)
    return {strike: pair for strike, pair in grouped.items() if all(leg in pair for leg in LEGS)}


def valid_chain(raw, snapshot, rules):
    if (
        not raw
        or not isinstance(raw, dict)
        or not raw.get("source")
        or raw.get("source") != snapshot.get("source")
    ):
        return None, "MISSING_CURRENT_CHAIN"
    if snapshot.get("listed_expiry") and raw.get("expiry") != snapshot["listed_expiry"]:
        return None, "CURRENT_EXPIRY_MISMATCH"
    try:
        chain = Chain.read(raw)
        event = capture_time(raw)
        if any(r.get("expiry", chain.expiry) != chain.expiry for r in record_rows(raw).values()):
            return None, "ROW_EXPIRY_MISMATCH"
        if (
            raw.get("cached")
            or raw.get("request_ok") is False
            or chain.expiry < snapshot["open"].date().isoformat()
        ):
            return None, "INVALID_OR_CACHED_CHAIN"
        # Distinguish receipt and event. For timestamp-less primary route the provider adapter already rejects old cache.
        if (
            not snapshot["scan"] <= event <= chain.at <= snapshot["now"]
            or (snapshot["now"] - event).total_seconds() > rules.fresh
        ):
            return None, "STALE_CURRENT_CHAIN"
        return chain, None
    except INPUT_ERRORS:
        return None, "INVALID_CHAIN_SCHEMA"


def previous_chain(raw, capture, snapshot, rules):
    now = capture_time(raw)
    route = raw.get("oi_basis", "OPTION_CHAIN")
    eligible = []
    for c in capture:
        try:
            at = capture_time(c)
            if (
                c.get("source") == raw["source"]
                and c.get("expiry") == raw["expiry"]
                and c.get("oi_basis", "OPTION_CHAIN") == route
                and not c.get("cached")
                and c.get("request_ok", True)
                and slot_at(snapshot["open"], now) - slot_at(snapshot["open"], at) == INTERVAL
                and rules.oi_min_seconds <= (now - at).total_seconds() <= rules.oi_max_seconds
            ):
                eligible.append(c)
        except INPUT_ERRORS:
            continue
    if len(eligible) != 1:
        return None
    return eligible[0]


def timely_chain_row(row, record, opens, rules):
    if not row:
        return False
    market = row.get("market_at")
    if market is None:
        return record.get("oi_basis", "OPTION_CHAIN") != "FULL_MARKET_QUOTES" and not record.get(
            "http_age_seconds"
        )
    try:
        observed = timestamp(market)
        received = timestamp(record["received_at"])
        return (
            slot_at(opens, capture_time(record)) <= observed <= received
            and (received - observed).total_seconds() <= rules.fresh
        )
    except INPUT_ERRORS:
        return False


def comparable_rows(new, current, old, previous, snapshot, rules):
    opens = snapshot["open"]
    if not timely_chain_row(new, current, opens, rules) or not timely_chain_row(old, previous, opens, rules):
        return False
    if any(new.get(field) != old.get(field) for field in ("instrument_key", "strike", "side", "lot_size")):
        return False
    if new.get("market_at") is None or old.get("market_at") is None:
        return new.get("market_at") is None and old.get("market_at") is None
    elapsed = (timestamp(new["market_at"]) - timestamp(old["market_at"])).total_seconds()
    return rules.oi_min_seconds <= elapsed <= rules.oi_max_seconds


def row_participation(new, old, refreshed_mid):
    if not old:
        return None
    current = optional(new.get("oi"), minimum=0)
    previous = optional(old.get("oi"), minimum=0)
    bid = optional(old.get("bid"), minimum=0.01)
    ask = optional(old.get("ask"), minimum=0.01)
    if current is None or previous is None or bid is None or ask is None or ask < bid:
        return None
    mid = (bid + ask) / 2
    change = refreshed_mid - mid
    oi = current - previous
    labels = {
        (True, True): "LONG_BUILDUP",
        (False, True): "COVERING",
        (True, False): "WRITING",
        (False, False): "LONG_UNWINDING",
    }
    return dict(
        oi_change=oi,
        oi_change_pct=100 * oi / previous if previous else None,
        mid_change=change,
        previous_mid=mid,
        classification=labels[oi > 0, change > 0] if oi and change else "WEAK_OR_UNCHANGED",
    )


def premium_projection(bid, delta, gamma, theta, tick, distance, minutes):
    # A local Greek extrapolation must not imply a delta above one.
    curved = min(distance, (1 - abs(delta)) / gamma) if gamma else distance
    gain = abs(delta) * curved + 0.5 * gamma * curved**2 + (distance - curved)
    projected = bid + gain + min(0, theta or 0) * minutes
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
    if meta.get("market_at") and (
        not timely_chain_row(meta, raw, snapshot["open"], rules) or bid.at < timestamp(meta["market_at"])
    ):
        return rejected("REFRESH_PREDATES_CONTRACT")
    spread = ask.price - bid.price
    if spread > min(rules.spread_max, rules.spread_fraction * ask.price):
        return rejected("WIDE_SPREAD")
    sizes = [optional(quote[field], minimum=0) for field in ("bid_size", "ask_size") if field in quote]
    if (
        option.volume is None
        or option.volume < option.lot
        or any(size is None or size < option.lot for size in sizes)
    ):
        return rejected("INSUFFICIENT_LIQUIDITY")
    if not comparable_rows(meta, raw, previous, prior, snapshot, rules):
        return rejected("STALE_OR_UNVERIFIABLE_CONTRACT_OI")
    participation = row_participation(meta, previous, (bid.price + ask.price) / 2)
    if participation is None:
        return rejected("MISSING_COMPARABLE_CONTRACT_OI")
    previous_spot = optional(prior.get("spot_value"), minimum=0.01)
    move = side * (spot.price - previous_spot) if previous_spot is not None else None
    response = participation["mid_change"]
    if response <= max(spread * 0.5, 0.01):
        return rejected("NO_POSITIVE_DIRECTIONAL_PREMIUM_RESPONSE", participation=participation)
    if participation["classification"] not in ("LONG_BUILDUP", "COVERING"):
        return rejected("NO_DIRECTIONAL_CONTRACT_PARTICIPATION", participation=participation)
    greek_at = meta.get("greeks_at") or meta.get("greeks_received_at") or raw["received_at"]
    try:
        greek = (
            fresh_greeks(meta, slot, rt)
            and max(slot, rt - timedelta(seconds=rules.fresh)) <= timestamp(greek_at) <= rt
        )
    except INPUT_ERRORS:
        greek = False
    delta = option.delta if greek and option.delta is not None and 0.15 <= side * option.delta <= 1 else None
    basis = "GREEK_PROVIDER_OR_RECEIPT"
    if delta is None:
        slope = response / move if move is not None and abs(move) >= 0.35 * setup["a"] else None
        if slope is None or not 0.2 <= slope <= 1:
            return rejected("NO_TRUSTWORTHY_PREMIUM_SENSITIVITY", participation=participation)
        delta, basis = side * slope, "ADJACENT_OBSERVED_MID_RESPONSE"
    gamma = option.gamma if greek and option.gamma is not None and 0 <= option.gamma <= 0.05 else 0
    theta = optional(meta.get("theta_per_minute")) if greek else None
    tick = optional(meta.get("tick_size"), minimum=0.000001) or 0.01
    t1, t2 = geometry["distances"]
    remaining = (snapshot["exit"] - rt) / MINUTE
    speed = setup["a"] / 3
    times = [max(3, distance / speed) for distance in (t1, t2)]
    if t1 < 0.40 * setup["a"] or t2 <= t1 + 0.20 * setup["a"]:
        return rejected("INSUFFICIENT_STRUCTURAL_ROOM", participation=participation)
    if times[1] > remaining:
        return rejected("INSUFFICIENT_SESSION_ROOM", participation=participation)
    targets = [
        premium_projection(bid.price, delta, gamma, theta, tick, distance, minutes)
        for distance, minutes in zip((t1, t2), times, strict=True)
    ]
    if not ask.price < targets[0] < targets[1]:
        return rejected("NO_POSITIVE_PROJECTED_PREMIUM_ROOM", participation=participation)
    gains = [(target - ask.price) / STOP_POINTS for target in targets]
    if (
        geometry["structural_risk"] > t2 + 0.25 * setup["a"]
        and setup["pattern"] == "BOUNDARY_DEFENCE"
        and not (
            setup["prepared_at"] < iso(slot)
            and side * (spot.price - setup["origin"]) <= t2
            and geometry["emerging"]
        )
    ):
        return rejected("REVERSAL_ALREADY_EXTENDED", participation=participation)
    # Rank realizable premium gain at the executable side against spread,
    # time exposure and the observed response, with no fixed RR cutoff.
    tracking = response / move if move and move > 0 else 0
    score = (
        0.65 * gains[0]
        + 0.35 * gains[1]
        - spread / STOP_POINTS
        - 0.10 * times[1] / remaining
        - 0.10 * abs(abs(delta) - tracking)
    )
    contract = dict(
        key=key,
        leg=option.leg,
        source=raw["source"],
        expiry=raw["expiry"],
        strike=option.strike,
        lot=option.lot,
        bid=bid.price,
        ask=ask.price,
        time=iso(bid.at),
        spread=spread,
        delta=delta,
        gamma=gamma,
        theta_per_minute=theta,
        tick=tick,
        iv=option.iv,
        volume=option.volume,
        sensitivity_basis=basis,
        greeks_time_basis=meta.get("greeks_at") or "receipt/unknown",
    )
    plan = dict(
        entry=ask.price,
        premium_stop=premium_stop_reference(ask.price, STOP_POINTS),
        premium_targets=targets,
        spot_targets=geometry["spot_targets"],
        target_basis=geometry["target_basis"],
        stop=setup["anchor"] - side * max(2, 0.12 * setup["a"]),
        times=times,
        rr=gains,
    )
    return dict(
        reason="QUALIFIED", contract=contract, plan=plan, participation=participation, score=round(score, 6)
    )


def market_step(snapshot, state, chain, prior, tick, rules):
    """Single observation boundary shared by live dispatch and offline replay."""
    slot = snapshot["scan"]
    memory, book = state["structure_memory"], state["oi_levels"]
    expiry = state["oi_identity"][1]
    bars = contiguous_tail(snapshot["bars"])
    error = snapshot["price_issue"]
    if not bars or bars[-1].start + MINUTE != slot:
        error = error or "MISSING_LATEST_CLOSED_MINUTE"
    elif len(bars) < 3:
        error = "INSUFFICIENT_CONTIGUOUS_CANDLES"
    if not memory.get("seed"):
        data, issue = opening_seed(snapshot.get("opening_map"), snapshot, expiry)
        memory["map_issue"] = issue
        if data:
            memory["seed"], levels = data
            for strike, values in levels.items():
                key = str(float(strike))
                if key not in book:
                    book[key] = ladder_item(strike, values, snapshot["open"], "PRIOR")
                else:
                    book[key]["opened"] = values
    seed = memory.get("seed")
    grid = sorted(set(snapshot.get("listed_grid") or (chain.grid if chain else [])))
    spot = tick.price if tick else bars[-1].close if bars else None
    step = min((b - a for a, b in pairwise(grid)), default=0)
    raw = snapshot.get("chain")
    a, noise, a10 = volatility(bars, snapshot["warmup"], snapshot["open"], rules)
    if not error:
        for item in book.values():
            start = timestamp(item.get("through", item["first_seen"]))
            count = max(0, math.ceil((slot - start) / MINUTE))
            for bar in bars[-count:] if count else ():
                advance_level(item, bar, level_zone(a), noise)
    observed = None
    count = 0
    if chain and spot is not None:
        observed = iso(capture_time(raw))
        count = observe_ladder(book, raw, prior, snapshot, rules, spot, step)
    previous = prior.get("spot_value") if prior else None
    flows = {
        side: path_flow(
            book, observed, spot, side, step, previous, memory.get(leg_for(side), {}) if prior else {}
        )
        for side in (-1, 1)
    }
    for side, flow in flows.items():
        memory[leg_for(side)] = dict(front=flow["front"], aligned=flow["aligned"])
    context = dict(
        gap=error,
        last_close=bars[-1].close if bars else None,
        observed_spot=spot,
        protected=memory.get("protected", 0),
        regime="SIDEWAYS",
        local_direction=0,
        opportunities=[],
        opening_ladder=seed,
        map_issue=memory.get("map_issue"),
        levels=[],
        flows={leg_for(s): v for s, v in flows.items()},
        pair_count=count,
        oi_at=observed,
        previous_oi_at=iso(capture_time(prior)) if prior else None,
        route=raw.get("oi_basis", "OPTION_CHAIN") if chain else None,
    )
    if error:
        if memory.pop("setup", None):
            context["retired"] = "CANDLE_GAP"
        return context
    warm = snapshot["warmup"]
    prior_close = seed["close"] if seed else None
    past = snapshot.get("prior_session") or {}
    if prior_close is None and warm.get(3) and warm[3][-1].start + INTERVAL == timestamp(past["closes"]):
        prior_close = warm[3][-1].close
    nodes, ten = wall_book(snapshot, bars, book, seed, observed, step, a, a10)
    price = corridor_step(memory, nodes, bars, ten, step, a, noise, a10, prior_close, flows)
    price["session_start"] = iso(snapshot["open"])
    price["contested_levels"] = [w["level"] for w in book.values() if w["flips"] >= 2]
    price["retested_levels"] = [
        w["level"]
        for w in book.values()
        if w["tests"] > 1 and w.get("defence_at") and w["significance"] >= 0.35
    ]
    levels = [(x, role, src) for x, role, src, _ in nodes]
    cases = [assess_corridor(bars, price, s, flows[s], spot) for s in (1, -1)]
    setup, reason = prepare_corridor(memory, cases, price, snapshot, spot, grid, chain)
    context.update(
        price,
        levels=levels,
        assessments=cases,
        retired=reason,
        prepared=memory.get("setup"),
        local_direction=setup["side"] if setup else 0,
        opportunities=[setup] if setup else [],
    )
    return context


def material_wall(level, source, weight, flow):
    """Separate a structural objective from a local scale-out checkpoint."""
    if source in ("PRIOR_HIGH", "PRIOR_LOW"):
        return True
    return source.startswith("OI_") and (weight >= 0.30 or weight >= 0.20 and level in flow["migration"])


def route_horizon(price, side, flow):
    # Project confirmed ten-minute travel, granting more room to a route
    # that is still attracting participation. This is a reach estimate.
    momentum = price["efficiency"] if side * price["progress"] > 0 else 0
    participation = (int(flow["sustained"]) + int(bool(flow["forward_migration"]))) / 2
    return price["a10"] * (1.5 + 0.5 * momentum + 0.75 * participation)


def objectives(price, setup, flow, spot):
    """Price the route to the next opposing wall using only known corridor and swing geometry."""
    side = setup["side"]
    a, noise = price["a"], price["noise"]
    weakening = set(flow["unwinding"] + flow["demand"])
    floor = max(0.5 * a, noise)
    forward = []
    for level, role, kind, score in price["nodes"]:
        d = side * (level - spot)
        if d <= 0 or role not in (-side, 0):
            continue
        if (
            kind.startswith("OI_")
            and d < floor
            and not (
                flow["advancing"]
                and flow["sustained"]
                and setup["structure_evidence"]["released"]
                or level in flow["demand"]
                and (setup["structure_evidence"]["higher"] or setup["structure_evidence"]["stair_rise"])
                or setup["pattern"] == "OPENING_DRIVE"
            )
        ):
            if score >= 0.34:
                return dict(reason="TESTING_OPPOSING_OI", wall=[d, level, kind], weakening=sorted(weakening))
        if kind.startswith("OI_") and level in weakening and flow["advancing"] and d < max(a, noise):
            continue
        if kind.startswith("OI_") and score < 0.2:
            continue
        forward.append((d, level, kind, score))
    forward.sort()
    # Resolve nearby barriers with fresh pressure. Do not treat every minor spike as a wall.
    near = next((x for x in forward if x[3] >= 0.48), None)
    if (
        near
        and near[0] < floor
        and not (
            near[1] in flow["demand"]
            or (flow["advancing"] or flow["unwinding"])
            and (flow["sustained"] or setup["structure_evidence"]["released"])
        )
    ):
        return dict(reason="INTACT_NEAR_WALL", wall=near, weakening=sorted(weakening))
    ten = price["completed_10"]
    span = min(max([price["range_10"]] + [h - l for l, h in ten[-1:]]), price["a10"] * 1.2)
    if not span:
        return dict(reason="NO_MEASURED_RANGE")
    # Recent 10-minute swing translated from the breached edge or reaction low/high.
    edge = setup["trigger_level"] if setup["pattern"] == "CORRIDOR_RELEASE" else setup["anchor"]
    consumed = max(0, side * (spot - edge))
    projection = span - consumed
    horizon = route_horizon(price, side, flow)
    major = [x for x in forward if x[0] >= floor and material_wall(x[1], x[2], x[3], flow)]
    wall = major[0] if major else None
    separation = max(noise, 0.35 * a)
    far = next((x for x in major if x[0] >= wall[0] + separation), None)
    checkpoints = [x for x in forward if x[0] >= floor and x[2].startswith("10M_")]
    if wall and wall[0] <= horizon:
        distance, _, source, _ = wall
        if distance >= 1.45 * a:
            # Local pivots can price the partial exit, never the final wall.
            checkpoint = next((x for x in checkpoints if x[0] <= distance - separation), None)
            d1, b1 = (checkpoint[0], checkpoint[2]) if checkpoint else (distance / 2, "MIDPOINT_TO_" + source)
            if checkpoint and d1 >= 1.45 * a:
                d1, b1 = d1 / 2, "MIDPOINT_TO_" + b1
            d2, b2 = distance, source
        else:
            d1, b1 = distance, source
            if far and far[0] <= horizon and (flow["advancing"] or not price["pause"]):
                d2, b2 = far[0], far[2]
            else:
                d2, b2 = distance + span * 0.5, "WALL_PLUS_HALF_10M_SWING"
    else:
        # No reachable major wall. Use a measured move anchored at the
        # breached level, with the last closed range as a scale estimate.
        half = span / 2
        projection += max(0, math.ceil((floor - projection) / half)) * half
        d1, d2 = projection / 2, projection
        b1, b2 = "HALF_10M_SWING", "MEASURED_10M_SWING"
        if d1 < floor:
            d1, d2 = projection, projection + half
            b1, b2 = "MEASURED_10M_SWING", "10M_EXTENSION"
        if checkpoints and checkpoints[0][0] <= d2 - separation:
            d1, b1 = checkpoints[0][0], checkpoints[0][2]
    return dict(
        reason="PLAN",
        origin=edge,
        travelled=consumed,
        distances=[d1, d2],
        spot_targets=[round(spot + side * d, 2) for d in (d1, d2)],
        target_basis=[b1, b2],
        structural_risk=side * (spot - setup["anchor"]),
        horizon=horizon,
        next_wall=wall,
        second_wall=far,
        weakening=sorted(weakening),
        range_scale=span,
        emerging=flow["advancing"] and (setup["structure_evidence"]["released"] or flow["sustained"]),
    )


def evaluate_entries(snapshot, state, config, price, chain, prior, chain_issue):
    rules, slot, at = config.rules, snapshot["scan"], snapshot["now"]
    base = dict(
        candidates=[],
        slot=iso(slot),
        price_direction=price["regime"],
        local_direction=price["local_direction"],
        opportunities=price["opportunities"],
    )

    def reject(why):
        return {**base, "decision": why}

    if price["gap"]:
        return reject(price["gap"])
    deadline = min(slot + INTERVAL, snapshot["entry_end"])
    if not slot <= at < deadline:
        return reject("STALE_DISPATCH_OR_ENTRY_CUTOFF")
    if not price["opportunities"]:
        return reject("NO_LOCAL_TRIGGER")
    (setup,) = price["opportunities"]
    side = setup["side"]
    leg = leg_for(side)
    flow = price["flows"][leg]
    if chain_issue or not prior:
        return reject(chain_issue or "MISSING_PREVIOUS_COMPARABLE_CHAIN")
    spot = fresh_read(snapshot.get("spot"), "last_price", slot, at, rules)
    if not spot:
        return reject("STALE_SPOT")
    raw = snapshot["chain"]
    try:
        refresh = snapshot["refresh"]
        rt, quotes = timestamp(refresh["received_at"]), refresh["quotes"]
        if not isinstance(quotes, dict):
            return reject("REFRESH_UNAVAILABLE")
    except INPUT_ERRORS:
        return reject("REFRESH_UNAVAILABLE")
    if not at <= rt < deadline:
        return reject("REFRESH_OUTSIDE_SLOT")
    latest = fresh_read(quotes.get(INDEX), "last_price", slot, rt, rules)
    if not latest or latest.at < spot.at or (rt - capture_time(raw)).total_seconds() > rules.fresh:
        return reject("REFRESH_SPOT_STALE")
    if config.mode == "live" and not snapshot.get("listed_grid"):
        return reject("MISSING_LISTED_GRID")
    grid = sorted(set(snapshot.get("listed_grid") or chain.grid))
    if not grid:
        return reject("MISSING_LISTED_GRID")
    base.update(
        current_atm=nearest(grid, latest.price),
        refresh_spot=latest.price,
        anchor_atm=setup["atm"],
        anchor_strikes=setup["strikes"],
    )
    reasons = list(setup["reasons"])
    if (
        side * (latest.price - setup["trigger_level"]) < -0.2 * price["noise"]
        or (
            setup["structure_evidence"].get("quote_retest")
            or setup["structure_evidence"].get("gap_rejection")
        )
        and side * (latest.price - setup["trigger_level"]) <= 0
        or side * (latest.price - setup["anchor"]) <= 0
        or side * (latest.price - setup["origin"]) >= setup["reach"]
    ):
        reasons.append("REFRESH_PRICE_INVALIDATED")
    if setup["id"] in state["retired_episodes"] or setup["test_at"] <= state.get("last_exit_at", ""):
        reasons.append("INDEPENDENT_TEST_REQUIRED")
    last = state.get("last_closed_setup") or {}
    if last.get("side") == side:
        # Same displacement cannot open a second trade. Require a reset at a new wall or a defended retest.
        evidence = setup["structure_evidence"]
        pivot = last.get("trigger")
        # A new local candle timestamp cannot reset the same failed
        # displacement. A role change or new forward transfer can.
        failed = last.get("failed_break")
        if (
            failed is not None
            and evidence["released"]
            and abs(evidence["breakout"] - failed) <= price["noise"]
            and abs(evidence["test"] - last["anchor"]) <= price["noise"]
            and not evidence["wall_cross"]
            and not flow["forward_migration"]
        ):
            reasons.append("UNRESOLVED_FAILED_BREAK")
        if (
            pivot is not None
            and not evidence["wall_cross"]
            and not (
                evidence["crossing"]
                and flow["sustained"]
                and not price["pause"]
                and price["overlap_10"] <= 0.6
            )
            and not (setup["pattern"] == "CORRIDOR_RETEST" and evidence["aligned_wall"])
            and not (evidence["outer"] and evidence["double"] and evidence["recovered"])
            and not (evidence["from_edge"] and side * (setup["anchor"] - pivot) < 0)
        ):
            reasons.append("SAME_CORRIDOR_LEG")
    geometry = objectives(price, setup, flow, latest.price)
    if geometry["reason"] != "PLAN":
        reasons.append(geometry["reason"])
    current, previous = record_rows(raw), record_rows(prior)
    ranked = []
    for strike in setup["strikes"]:
        option = chain.legs.get((strike, leg))
        key = option.key if option else None
        q = quotes.get(key) or {}
        if strike not in grid or not option or key != setup.get("keys", {}).get(str(float(strike))):
            result = dict(reason="ANCHORED_CONTRACT_UNAVAILABLE")
        elif reasons:
            result = dict(reason=reasons[0], failed=reasons)
        else:
            result = qualify_strike(
                snapshot,
                rules,
                setup,
                geometry,
                option,
                raw,
                current[key],
                prior,
                previous.get(key),
                quotes,
                latest,
                rt,
            )
        row = dict(
            setup_id=setup["id"],
            pattern=setup["pattern"],
            side=side,
            strike=strike,
            spot=latest.price,
            refresh_at=iso(rt),
            geometry=geometry,
            trigger_at=setup.get("trigger_at"),
            reference_quote={k: q.get(k) for k in ("timestamp", "bid", "ask", "bid_size", "ask_size")},
            flow=flow,
            **result,
        )
        base["candidates"].append(row)
        if result["reason"] == "QUALIFIED":
            ranked.append({**row, "setup": setup})
    if not ranked:
        return reject(reasons[0] if reasons else "NO_EXECUTABLE_STRIKE")
    selected = max(ranked, key=lambda x: (x["score"], -x["contract"]["spread"]))
    state["structure_memory"]["setup"].setdefault("actionable_at", iso(slot))
    setup.setdefault("actionable_at", iso(slot))
    return {**base, "decision": "QUALIFIED", "selected": selected}


def open_position(row, snapshot, config):
    c, p, s = row["contract"], row["plan"], row["setup"]
    at = timestamp(row["refresh_at"])
    return dict(
        id=fingerprint(s["id"], c["key"], row["refresh_at"])[:24],
        setup_id=s["id"],
        strategy=VERSION,
        status="OPEN",
        delivery=config.mode,
        forward_test=True,
        provider=c["source"],
        instrument_key=c["key"],
        instrument_type=c["leg"],
        strike=c["strike"],
        expiry=c["expiry"],
        side=s["side"],
        opened_at=iso(at),
        quote_at=c["time"],
        delivery_deadline=iso(min(snapshot["scan"] + INTERVAL, snapshot["entry_end"])),
        monitored_through=iso(at),
        entry_spot=row["spot"],
        entry_ask=c["ask"],
        entry_risk_stop=p["premium_stop"],
        original_target2=p["spot_targets"][1],
        original_premium_t2=p["premium_targets"][1],
        entry_mid=(c["bid"] + c["ask"]) / 2,
        entry_estimate=c["ask"],
        entry_evidence="REFERENCE_ASK_NOT_FILL",
        stop=p["stop"],
        initial_stop=p["stop"],
        premium_stop=p["premium_stop"],
        initial_premium_stop=p["premium_stop"],
        target=p["spot_targets"][0],
        target2=p["spot_targets"][1],
        premium_targets=p["premium_targets"],
        target_basis=p["target_basis"],
        risk_policy={
            "basis": "OWNER_APPROVED_MANUAL",
            "partial": "HALF_MANUAL",
            "premium_stop_points": STOP_POINTS,
        },
        reward_risk=p["rr"],
        fraction=1.0,
        lot_size=c["lot"],
        a=s["a"],
        protection=s["anchor"],
        partial="HALF_MANUAL",
        iv=c["iv"],
        trigger=s["trigger_level"],
        pattern=s["pattern"],
        setup_level=s.get("level"),
        setup_evidence=s.get("structure_evidence"),
    )


def close_position(snapshot, state, p, events, observed, reason, bid=None, spot=None, ambiguity=None):
    fraction = p.get("fraction", 0.5 if p.get("target1_hit") else 1.0)
    # Only a recorded bid is an executable reference; option OHLC is a trade-price touch.
    points = (
        None
        if bid is None or p.get("gap_from") or p.get("bid_sequence") or p.get("trade_stop_ambiguity")
        else bid - p.get("entry_estimate", p["entry_ask"])
    )
    if p.get("target1_hit") and p.get("t1_premium_reference") is None:
        points = None
    if points is not None and p.get("t1_premium_reference") is not None:
        points = 0.5 * (p["t1_premium_reference"] - p.get("entry_estimate", p["entry_ask"])) + 0.5 * points
    p["fraction"] = 0
    # Explicit manual fill requires reconciliation; reference-only virtual position may retire.
    p["status"] = "EXIT_UNCERTAIN" if p.get("delivery") == "live" and p.get("reported_fill_at") else "EXITED"
    p.update(terminal_event=reason, terminal_at=iso(observed))
    kind = "T2" if reason == "SECOND_OBJECTIVE" else "SL/EXIT"
    position_event(
        state,
        events,
        kind,
        p,
        max(snapshot["now"], observed),
        reason,
        observed,
        premium=bid,
        spot=spot,
        exit_premium_reference=bid,
        exit_premium_basis="OBSERVED_BID" if bid is not None else "UNKNOWN",
        exit_fraction=fraction,
        reference_result_points=points,
        ambiguity=ambiguity or p.get("trade_stop_ambiguity"),
        gap_from=p.get("gap_from"),
        quote_at=iso(observed) if bid is not None and reason != "SESSION_EXIT" else p.get("last_quote_at"),
    )
    state.update(
        last_exit_slot=iso(snapshot["scan"]),
        last_exit_at=iso(observed),
        last_closed_setup={
            "side": p["side"],
            "anchor": p.get("protection", p["stop"]),
            "closed_at": iso(observed),
            "reason": reason,
            "level": p.get("setup_level"),
            "failed_break": (p.get("setup_evidence") or {}).get("breakout")
            if reason == "PREMIUM_STOP" and not p.get("target1_hit")
            else None,
            "trigger": p.get("trigger"),
            "pattern": p.get("pattern"),
        },
    )
    if p["status"] == "EXITED":
        state["position"] = None
    return dict(action=p["status"], reason=reason, premium=bid, ambiguity=ambiguity)


def matches_position(tape, p):
    return (tape.get("source"), tape.get("key"), tape.get("expiry")) == (
        p.get("provider"),
        p.get("instrument_key"),
        p.get("expiry"),
    )


def confirmed_bid(raw, slot, now, rules):
    bid = fresh_read(raw, "bid", slot, now, rules)
    if not bid:
        return None
    ask = optional(raw.get("ask"), minimum=0.01)
    if ask and ask < bid.price or raw.get("bid_size") == 0:
        return None
    return bid


def held_prices(snapshot, p, rules):
    tape = snapshot.get("position_tape") or {}
    same = matches_position(tape, p)
    slot, at = snapshot["scan"], snapshot["now"]
    quote = confirmed_bid(tape.get("quote"), slot, at, rules) if same else None
    spot = fresh_read(tape.get("spot_quote"), "last_price", slot, at, rules) if same else None
    return same, quote, spot or fresh_read(snapshot.get("spot"), "last_price", slot, at, rules)


def executable_bids(snapshot, position, rules, quote, spot):
    """Order observations from the locked contract only. Resolve timestamp ties stop first."""
    result = [(quote, spot, "HELD_TAPE")] if quote else []
    raw = snapshot.get("chain")
    slot, now = snapshot["scan"], snapshot["now"]
    chain, issue = valid_chain(raw, snapshot, rules) if raw else (None, "MISSING")
    if (
        chain
        and not issue
        and chain.expiry == position["expiry"]
        and chain.source == position["provider"]
        and (opt := chain.legs.get((position["strike"], position["instrument_type"])))
        and opt.key == position["instrument_key"]
        and opt.lot == position.get("lot_size", opt.lot)
    ):
        row = record_rows(raw)[opt.key]
        if (
            row.get("market_at")
            and midpoint(opt) is not None
            and row.get("bid_size") != 0
            and timely_chain_row(row, raw, snapshot["open"], rules)
        ):
            result.append(
                (
                    Reading(timestamp(row["market_at"]), opt.bid),
                    fresh_read(snapshot.get("spot"), "last_price", slot, now, rules),
                    "CHAIN_MARKET_TIME",
                )
            )
        refresh = snapshot.get("refresh") or {}
        try:
            at = timestamp(refresh["received_at"])
            quotes = refresh["quotes"]
            if now <= at < slot + INTERVAL:
                bid = confirmed_bid(quotes.get(opt.key), slot, at, rules)
                if bid:
                    result.append(
                        (bid, fresh_read(quotes.get(INDEX), "last_price", slot, at, rules), "REFRESH")
                    )
        except INPUT_ERRORS:
            pass
    unique = {}
    for bid, underlying, basis in sorted(result, key=lambda r: (r[0].at, r[0].price)):
        unique.setdefault(bid.at, (bid, underlying, basis))
    return list(unique.values())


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
            applicable = p.get("initial_premium_stop", floor) if changed and bar.start < changed else floor
            if bar.low <= applicable:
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


def update_reward_risk(p):
    """Use the risk actually accepted at entry. A profitable trail is not negative risk."""
    entry = p["entry_estimate"]
    risk = entry - p["entry_risk_stop"]
    if p.get("premium_targets"):
        p["reward_risk"] = [(x - entry) / risk for x in p["premium_targets"]] if risk > 0 else None


def advance_path(snapshot, p, price):
    """Bounded evidence across the hold. Each market observation counts at most once."""
    slot = iso(snapshot["scan"])
    leg = p["instrument_type"]
    flow = price.get("flows", {}).get(leg, {})
    path = p.setdefault(
        "runner_path",
        dict(
            samples=0,
            paired=0,
            aligned=0,
            migrations=0,
            transitions=0,
            setbacks=0,
            streak=0,
            advances=0,
            quotes=0,
        ),
    )
    if path.get("slot") == slot:
        return path
    raw = snapshot.get("chain") or {}
    same = raw.get("source") == p.get("provider") and raw.get("expiry") == p["expiry"]
    paired = same and bool(flow.get("path")) and not price.get("gap")
    aligned = paired and flow["aligned"]
    supporting = aligned and bool(flow["migration"]) and flow["net_transfer"]
    side = p["side"]
    flips = [x for x in price.get("accepted", []) if x["source"].startswith("OI_")]
    path["samples"] += 1
    path["paired"] += int(paired)
    path["aligned"] += int(aligned)
    path["migrations"] += int(supporting)
    path["transitions"] += sum(x["side"] == side for x in flips)
    path["setbacks"] += sum(x["side"] != side for x in flips)
    continuous = path.get("slot") == iso(snapshot["scan"] - INTERVAL)
    path["streak"] = (path["streak"] if continuous else 0) + 1 if aligned else 0
    # Compare a refreshed bid with the previous scan. A one-tick retreat
    # between two quotes in the current scan is not a three-minute stall.
    path.update(
        slot=slot,
        comparable=paired,
        supporting=supporting,
        prior_bid=path.get("last_bid", p.get("t1_premium_reference") or p["entry_ask"]),
    )
    return path


def trail_condition(snapshot, p, price, quote, sp, path, rules):
    """Heavy OI alone cannot grant the wider trail. Use the matching contract and route."""
    if not path["comparable"] or not price.get("oi_at"):
        return "NO_COMPARABLE_OI"
    # Never borrow a later chain receipt to relax protection on an earlier bid.
    raw = snapshot["chain"]
    if (
        timestamp(raw["received_at"]) > quote.at
        or (
            snapshot.get("spot")
            and not fresh_read(snapshot["spot"], "last_price", snapshot["scan"], quote.at, rules)
        )
        or (quote.at - timestamp(price["oi_at"])).total_seconds() > rules.fresh
    ):
        return "OI_NOT_CURRENT_AT_BID"
    if not path["supporting"]:
        return "OI_WEAK_OR_MIXED"
    side = p["side"]
    if (
        price["regime"] == "SIDEWAYS"
        or price["protected"] != side
        or side * price["progress"] <= 0
        or price.get("pause")
        or sp is None
        or side * (sp - p["entry_spot"]) <= 0
    ):
        return "PAUSE_OR_COUNTERMOVE"
    if quote.price <= path["prior_bid"]:
        return "PREMIUM_STALLED"
    return "DIRECTIONAL"


def protect_runner(p, bid, at, condition):
    """T1 starts the high-water mark. The old stop always remains binding."""
    high = p.get("trail_peak", p.get("t1_premium_reference"))
    if bid is not None and (high is None or bid > high):
        high = bid
        p["peak_at"] = iso(at)
    distance = 20 if condition == "DIRECTIONAL" else 15
    p.update(trail_peak=high, trail_distance=distance, trail_reason=condition)
    if high is not None:
        stop = premium_stop_reference(high, distance)
        if stop > p["premium_stop"]:
            p.update(premium_stop=stop, premium_stop_at=iso(at))


def review_runner(snapshot, p, price, quote, spot, path, rules):
    """Only change an unhit T2. Reprice the next material barrier, never a premium increment."""
    side = p["side"]
    first, current = p["premium_targets"]
    if quote.price >= current:
        return "FINAL_TARGET_OBSERVED"
    if quote.price < p["trail_peak"]:
        return "KEEP_BELOW_PEAK"
    if price.get("oi_at") and p.get("extension_oi_at") == price["oi_at"]:
        return "KEEP_ALREADY_REVIEWED_TRANSFER"
    if p["trail_reason"] != "DIRECTIONAL":
        return "KEEP_" + p["trail_reason"]
    flow = price["flows"][p["instrument_type"]]
    if (
        not flow["sustained"]
        or not flow["forward_migration"]
        or path["aligned"] * 2 < path["paired"]
        or path["advances"] * 2 < path["quotes"]
        or path["setbacks"] > path["transitions"]
        and path["streak"] < 2
    ):
        return "KEEP_MIXED_PATH"
    closes = contiguous_tail(snapshot["bars"])[-2:]
    if len(closes) < 2 or any(side * (b.close - p["target"]) < 0 for b in closes):
        return "KEEP_UNCONFIRMED_SPOT"
    # Do not jump a retained wall. A nearer milestone must be weakening
    # or have changed role before the next part of the route can open up.
    ahead = sorted(
        (side * (x - spot), x, src)
        for x, role, src, weight in price["nodes"]
        if role in (-side, 0) and side * (x - spot) > 0 and material_wall(x, src, weight, flow)
    )
    destination = None
    for distance, level, source in ahead:
        if side * (level - p["target2"]) >= price["noise"]:
            destination = (distance, level, source)
            break
        if level not in flow["migration"]:
            return "KEEP_INTACT_WALL"
    if not destination:
        return "KEEP_NO_MAJOR_LEVEL"
    distance, level, source = destination
    if level in price["retested_levels"] and flow["signed_move"] < price["noise"]:
        return "KEEP_STALLED_AT_DEFENDED_LEVEL"
    minutes = max(3, 3 * distance / price["a"])
    if (
        distance > route_horizon(price, side, flow)
        or minutes > (snapshot["exit"] - max(snapshot["now"], quote.at)) / MINUTE
    ):
        return "KEEP_INSUFFICIENT_ROOM"
    raw = snapshot["chain"]
    row = record_rows(raw).get(p["instrument_key"])
    if (
        not row
        or row.get("side") != p["instrument_type"]
        or row.get("strike") != p["strike"]
        or row.get("lot_size") != p.get("lot_size", row.get("lot_size"))
        or not timely_chain_row(row, raw, snapshot["open"], rules)
    ):
        return "KEEP_NO_MATCHING_CONTRACT"
    observed = row.get("greeks_at") or row.get("greeks_received_at") or raw["received_at"]
    try:
        fresh = (
            max(snapshot["scan"], quote.at - timedelta(seconds=rules.fresh))
            <= timestamp(observed)
            <= quote.at
        )
    except INPUT_ERRORS:
        fresh = False
    delta = optional(row.get("delta"))
    if (
        not fresh
        or not fresh_greeks(row, snapshot["scan"], quote.at)
        or delta is None
        or not 0.15 <= side * delta <= 1
    ):
        return "KEEP_NO_FRESH_SENSITIVITY"
    gamma = optional(row.get("gamma"), minimum=0) or 0
    projected = premium_projection(
        quote.price,
        delta,
        gamma if gamma <= 0.05 else 0,
        optional(row.get("theta_per_minute")),
        optional(row.get("tick_size"), minimum=0.000001) or 0.01,
        distance,
        minutes,
    )
    if projected <= current:
        return "KEEP_INSUFFICIENT_REWARD"
    p.update(
        target2=level,
        premium_targets=[first, projected],
        target_basis=[p.get("target_basis", ["ORIGINAL_PLAN"])[0], source],
        extension_oi_at=price["oi_at"],
        target2_extended_at=iso(quote.at),
    )
    p.setdefault("entry_risk_stop", p.get("initial_premium_stop", p["entry_ask"] - STOP_POINTS))
    p.setdefault("entry_estimate", p["entry_ask"])
    update_reward_risk(p)
    return "EXTEND_TO_" + source


def manage_position(snapshot, state, price, rules, events):
    observations = []
    result = manage_observations(snapshot, state, price, rules, events, observations)
    if observations:
        result["observations"] = observations
    return result


def manage_observations(snapshot, state, price, rules, events, trace):
    p = state.get("position")
    if not p:
        return {"action": "FLAT"}
    if p.get("status") == "EXIT_UNCERTAIN":
        return {"action": "EXIT_UNCERTAIN"}
    if any(
        p.get(key) is None
        for key in ("premium_stop", "stop", "target", "target2", "opened_at", "side", "entry_ask")
    ):
        state["migration_blocker"] = "UNRESOLVED_ORIGINAL_RISK_PLAN"
        return {"action": "MIGRATION_BLOCKED"}
    at, slot = snapshot["now"], snapshot["scan"]
    opened = timestamp(p["opened_at"])
    if opened.date() != at.date():
        return close_position(
            snapshot, state, p, events, at, "SESSION_EXIT", ambiguity="Prior session quote unavailable"
        )
    same, quote, spot = held_prices(snapshot, p, rules)
    observations = executable_bids(snapshot, p, rules, quote, spot)
    cursor = timestamp(p.get("monitored_through", p["opened_at"]))
    last_quote = timestamp(p["last_quote_at"]) if p.get("last_quote_at") else opened
    observations = [obs for obs in observations if obs[0].at > last_quote]
    quote = observations[0][0] if observations else None
    if slot > last_quote + MINUTE:
        p.setdefault("bid_sequence", "UNKNOWN_BETWEEN_SAMPLES")
    if (slot > cursor + MINUTE and (not same or not snapshot.get("options"))) or not quote:
        p.setdefault("gap_from", iso(min(at, max(opened, cursor) + MINUTE)))
    if failure := monitor_structure(snapshot, p, same, quote):
        observed, bid, closing_spot, reason = failure
        return close_position(
            snapshot,
            state,
            p,
            events,
            observed,
            reason,
            bid,
            closing_spot,
            "Earlier executable bid unavailable" if bid is None else None,
        )
    # A v5 position may already have a post-T1 maximum and a tighter floor.
    if p.get("target1_hit") and "trail_peak" not in p:
        p["trail_peak"] = p.get("bid_max") or p.get("t1_premium_reference")
    path = advance_path(snapshot, p, price)
    if (
        not observations
        and p.get("target1_hit")
        and slot > last_quote
        and p.get("missing_bid_slot") != iso(slot)
    ):
        p["missing_bid_slot"] = iso(slot)
        previous = p["premium_stop"]
        protect_runner(p, None, at, "NO_BID")
        trace.append(
            dict(
                at=iso(at),
                basis="NO_BID",
                old_stop=previous,
                new_stop=p["premium_stop"],
                peak=p.get("trail_peak"),
                distance=15,
                condition="NO_BID",
            )
        )
    for quote, spot, basis in observations:
        v = quote.price
        p["last_bid_basis"] = basis
        p["last_quote_at"] = iso(quote.at)
        p["bid_min"] = min(v, p.get("bid_min", v))
        p["bid_max"] = max(v, p.get("bid_max", v))
        at = max(at, quote.at)
        if basis == "REFRESH":
            at = max(at, timestamp(snapshot["refresh"]["received_at"]))
            snapshot = {**snapshot, "now": at}
        paired = spot and opened < spot.at <= quote.at and (quote.at - spot.at).total_seconds() <= rules.fresh
        sp = spot.price if paired else None
        targets = p.get("premium_targets")
        old_stop = p["premium_stop"]
        item = dict(
            at=iso(quote.at),
            bid=v,
            spot=sp,
            basis=basis,
            old_stop=old_stop,
            new_stop=old_stop,
            peak=p.get("trail_peak"),
            t2_before=targets[1] if targets and len(targets) == 2 else None,
        )
        trace.append(item)
        if v <= old_stop:
            item["condition"] = "EXISTING_STOP"
            return close_position(snapshot, state, p, events, quote.at, "PREMIUM_STOP", v, sp)
        condition = trail_condition(snapshot, p, price, quote, sp, path, rules)
        path["advances"] += int(v > path.get("last_bid", p["entry_ask"]))
        path["quotes"] += 1
        path["last_bid"] = v
        planned = bool(targets and len(targets) == 2)
        first_hit = planned and not p.get("target1_hit") and v >= targets[0]
        if first_hit:
            p.update(
                target1_hit=True,
                status="T1_REACHED",
                fraction=0.5,
                t1_premium_reference=v,
                t1_premium_basis="OBSERVED_BID",
                t1_at=iso(quote.at),
            )
        if not p.get("target1_hit"):
            continue
        protect_runner(p, v, quote.at, condition)
        item.update(
            peak=p["trail_peak"],
            distance=p["trail_distance"],
            condition=condition,
            new_stop=p["premium_stop"],
            t2_after=item["t2_before"],
        )
        if v <= p["premium_stop"]:
            item["tightened_through_bid"] = True
            return close_position(snapshot, state, p, events, quote.at, "PREMIUM_STOP", v, sp)
        if not planned:
            continue
        review = review_runner(snapshot, p, price, quote, sp, path, rules)
        item.update(review=review, t2_after=p["premium_targets"][1], spot_t2=p["target2"])
        if first_hit:
            p.update(t1_review=review, path_at_t1=dict(path))
            position_event(
                state,
                events,
                "T1",
                p,
                at,
                "FIRST_OBJECTIVE",
                quote.at,
                spot=sp,
                premium=v,
                quote_at=iso(quote.at),
                t1_premium_reference=v,
                t1_premium_basis="OBSERVED_BID",
                old_stop=old_stop,
                new_stop=p["premium_stop"],
                gap_from=p.get("gap_from"),
                trade_stop_ambiguity=p.get("trade_stop_ambiguity"),
            )
        if v >= targets[1]:
            return close_position(snapshot, state, p, events, quote.at, "SECOND_OBJECTIVE", v, sp)
    if at >= snapshot["exit"]:
        return close_position(
            snapshot,
            state,
            p,
            events,
            at,
            "SESSION_EXIT",
            quote.price if quote else None,
            spot.price if spot else None,
        )
    return dict(
        action="HOLD" if quote else "DATA_GAP",
        premium=quote.price if quote else None,
        bid_sequence=p.get("bid_sequence"),
        bid_basis=p.get("last_bid_basis") if quote else None,
        premium_stop=p["premium_stop"],
        gap_from=p.get("gap_from"),
        fraction=p.get("fraction"),
        trade_stop_ambiguity=p.get("trade_stop_ambiguity"),
        target2_extended_at=p.get("target2_extended_at"),
    )


def process_scan(raw_snapshot, prior_state, config=ScanConfig()):
    supplied = prior_state.get("position")
    if supplied and not raw_snapshot.get("position_tape"):
        tape = (raw_snapshot.get("instrument_tapes") or {}).get(supplied.get("instrument_key"))
        if tape:
            raw_snapshot = {
                **raw_snapshot,
                "position_tape": tape,
                "option_minutes": tape.get("option_minutes", []),
            }
    snapshot = normalize_snapshot(raw_snapshot)
    state = copy.deepcopy(prior_state)
    state.setdefault("outbox", [])
    slot, at = snapshot["scan"], snapshot["now"]
    day, events = snapshot["open"].date().isoformat(), []
    if (
        state.get("v2_session", "") > day
        or state.get("last_slot")
        and timestamp(state["last_slot"]) > slot
        or state.get("last_decision_at")
        and timestamp(state["last_decision_at"]) > at
    ):
        return state, {"decision": "OUT_OF_ORDER_SCAN"}, {"management": {"action": "NOT_PROCESSED"}}, events
    if state.get("v2_session") != day or state.get("unified_schema") != ENGINE_SCHEMA:
        same_session = state.get("v2_session") == day
        state.update(
            v2_session=day,
            unified_schema=ENGINE_SCHEMA,
            captures=[],
            retired_episodes=[],
            oi_levels={},
            structure_memory={},
        )
        # Obsolete intraday buffers can dominate serialized state after a legacy migration.
        # Preserve locked risk, manual reconciliation, opening map, outbox and warmup.
        for key in (
            "price",
            "v2_provider_prices",
            "trial_quote_watch",
            "redesign_chains",
            "redesign_spot",
            "minutes",
            "samples",
            "setup_watches",
        ):
            state.pop(key, None)
        if not same_session:
            for key in (
                "last_slot",
                "last_exit_slot",
                "last_closed_setup",
                "oi_identity",
                "last_decision_at",
                "last_exit_at",
                "last_scan_status",
            ):
                state.pop(key, None)
    same_slot = state.get("last_slot") == iso(slot)
    retry = state.get("last_scan_status") in (
        "MISSING_LATEST_CLOSED_MINUTE",
        "INSUFFICIENT_CONTIGUOUS_CANDLES",
        "INVALID_SPOT_CANDLES",
    )
    duplicate = same_slot and not retry
    raw = snapshot.get("chain")
    if raw:
        try:
            Chain.read(raw)  # reject duplicate legs before key-based normalization
            snapshot["chain"] = raw = trial_chain_metadata(raw)
        except INPUT_ERRORS:
            snapshot["chain"] = raw = None
    chain, chain_issue = valid_chain(raw, snapshot, config.rules)
    if chain_issue:
        chain = None
    source = snapshot.get("source")
    identity = state.get("oi_identity") or [None, None]
    expiry = snapshot.get("listed_expiry") or (chain.expiry if chain else identity[1])
    if not duplicate:
        if (source and identity[0] and source != identity[0]) or (identity[1] and expiry != identity[1]):
            state.update(oi_levels={}, captures=[])
            for field in ("setup", "seed", "CE", "PE", "corridor", "last_cross"):
                state["structure_memory"].pop(field, None)
        state["oi_identity"] = [source or identity[0], expiry]
    book = state["oi_levels"]
    tick = fresh_read(snapshot.get("spot"), "last_price", slot, at, config.rules)
    prior = previous_chain(raw, state["captures"], snapshot, config.rules) if chain else None
    if duplicate:
        price = dict(
            protected=state.get("price", {}).get("protected", 0),
            regime=state.get("price", {}).get("regime", "SIDEWAYS"),
            gap=None,
            local_direction=0,
            prepared=state["structure_memory"].get("setup"),
        )
    else:
        price = market_step(snapshot, state, chain, prior, tick, config.rules)
    state["price"] = {"protected": price["protected"], "regime": price["regime"]}
    active = state.get("position")
    if active and config.mode == "live":
        pending = next(
            (
                e
                for e in state["outbox"]
                if e.get("kind") == "ENTRY"
                and e["position"]["id"] == active["id"]
                and e.get("status") in ("PENDING", "CLAIMED")
                and not e.get("attempted_at")
            ),
            None,
        )
        # Reprocessing an identical frame uses the pre-refresh decision clock.
        # It cannot expire an alert created later in that same collection.
        if pending and at >= timestamp(pending["created_at"]) and entry_delivery_expired(pending, at):
            expire_unattempted_entry(state, pending, at)
    managed = manage_position(snapshot, state, price, config.rules, events)
    decision = (
        {"decision": "DUPLICATE_SCAN"}
        if duplicate
        else evaluate_entries(snapshot, state, config, price, chain, prior, chain_issue)
    )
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
            position_event(
                state,
                events,
                "ENTRY",
                p,
                timestamp(row["refresh_at"]),
                p["pattern"],
                timestamp(p["quote_at"]),
                quote_at=p["quote_at"],
                execution=p["entry_evidence"],
            )
            decision["decision"] = "ENTRY"
    if (
        chain
        and not duplicate
        and not any(slot_at(snapshot["open"], capture_time(c)) == slot for c in state["captures"])
    ):
        grid = sorted(set(snapshot.get("listed_grid") or chain.grid))
        keep = set((state["structure_memory"].get("setup") or {}).get("strikes", []))
        if tick and grid:
            center = grid.index(nearest(grid, tick.price))
            keep.update(grid[max(0, center - 5) : center + 6])
        keep.update(item["level"] for item in book.values() if item.get("concentration") or item.get("opened"))
        position = state.get("position") or {}
        compact = [
            row
            for row in record_rows(raw).values()
            if row["strike"] in keep or row["instrument_key"] == position.get("instrument_key")
        ]
        state["captures"].append({**raw, "rows": compact, "spot_value": tick.price if tick else None})
        del state["captures"][:-2]
    state.update(last_slot=iso(slot), last_decision_at=iso(at))
    if not duplicate:
        state["last_scan_status"] = decision["decision"]
    levels_audit = list(book.values())
    price_audit = price
    audit = dict(
        slot=iso(slot),
        dispatch_at=iso(snapshot["dispatch"]),
        decision_at=iso(at),
        provider=source,
        regime=price["regime"],
        protected=price["protected"],
        local_direction=price["local_direction"],
        price_gap=price["gap"],
        price_context=price_audit,
        oi_levels=levels_audit,
        chain_issue=chain_issue,
        management=managed,
        entry_mode="MODELED_REPLAY"
        if config.mode == "replay"
        else "APPROVED_LIVE"
        if enabled
        else "ENTRY_DISABLED",
        rule_hash=fingerprint(vars(config.rules), ENGINE_SCHEMA),
    )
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
    prepared = (state.get("structure_memory") or {}).get("setup") or {}
    anchored = prepared.get("strikes", []) if prepared.get("expiry") == expiry else []
    band.update(anchored)
    contracts = [item for item in listed if item["strike"] in band or item["instrument_key"] == locked]
    candidates = {
        (strike, leg)
        for side, leg in ((1, "CE"), (-1, "PE"))
        for strike in strike_candidates(grid, spot.price, side)
    }
    candidates.update((k,leg_for(prepared["side"])) for k in anchored)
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
        "opening_map": state.get("map") if state.get("redesign_map_for") == opens.date().isoformat() else None,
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
            prepared = (state.get("structure_memory") or {}).get("setup") or {}
            if prepared.get("expiry") == expiry:
                band.update(prepared.get("strikes", []))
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
                                                [INDEX, *sorted(keys | moved)], clock) or refresh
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
                prior = warmup_for(state, feed, opens, errors)
                # Publish the ranking inside the saved map. Intraday and historical
                # scans independently validate and derive it from the original levels.
                context = dict(
                    open=opens,
                    source=feed.source,
                    prior_session=prior,
                    warmup=prior_structure(prior, opens),
                )
                seed, issue = opening_seed(mapping, context, expiry)
                if issue or mapping.get("source_at") and timestamp(mapping["source_at"]) > dispatch:
                    raise ScannerError(issue or "FUTURE_OPENING_SOURCE")
                mapping["ranked_ladder"] = seed[0]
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
        previous = p["premium_stop"]
        p["entry_risk_stop"] = max(
            p.get("initial_premium_stop", previous), premium_stop_reference(price, distance)
        )
        update_reward_risk(p)
        p["premium_stop"] = max(previous, p["entry_risk_stop"])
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
