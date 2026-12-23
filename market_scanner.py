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

VERSION = "3.0.0-rc1"
STATE_SCHEMA = "145.0.0"
IST = timezone(timedelta(hours=5, minutes=30))
MINUTE = timedelta(minutes=1)
INTERVAL = 3 * MINUTE
INDEX = "NSE_INDEX|Nifty 50"
VIX = "NSE_INDEX|India VIX"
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
        if age is None or age > Rules().fresh:
            raise ScannerError("CHAIN_HTTP_AGE_EXCEEDS_FRESHNESS_OR_INVALID")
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
        dated = [timestamp(row["market_at"]) for row in rows if row["market_at"] is not None]
        window_start = received - timedelta(seconds=Rules().fresh)
        if any(not window_start <= at <= received for at in dated):
            raise ScannerError("STALE_OR_FUTURE_CHAIN_FIELDS")
        if age and len(dated) != len(rows):
            raise ScannerError("CACHED_CHAIN_MARKET_TIME_UNVERIFIED")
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
            if key in {INDEX, VIX}:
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
    if p.get("forward_test"):
        return forward_test_message(item, sender, recipient)
    fields = (
        ("Spot at entry", "entry_spot"),
        ("Entry ask", "entry_ask"),
        ("Spot stop", "stop"),
        ("Premium stop", "premium_stop"),
        ("Spot T1", "target"),
        ("Spot T2", "target2"),
        ("Net reward to risk", "reward_risk"),
        ("India VIX", "vix"),
        ("Option IV", "iv"),
        ("Remaining fraction", "fraction"),
    )
    lines = [item["kind"], item["reason"], f"Position {p['id']}", f"Expiry {p.get('expiry', 'unavailable')}"]
    lines.extend(f"{label} {p[field]}" for label, field in fields if field in p)
    lines.extend(
        f"{name} {item[name]}"
        for name in (
            "observed_at",
            "quote_at",
            "detected_at",
            "spot",
            "premium",
            "execution",
            "observed_net",
            "premium_target_reached",
            "old_stop",
            "new_stop",
            "cause",
            "ambiguity",
        )
        if name in item
    )
    message = EmailMessage()
    message["From"], message["To"] = sender, recipient
    message["Message-ID"] = f"<{item['id']}@{sender.rsplit('@', 1)[-1]}>"
    message["Subject"] = f"NIFTY {p['strike']:g} {p['instrument_type']} {item['kind']}"
    message.set_content("\n".join(lines))
    return message


def forward_test_message(item, sender, recipient):
    p = item["position"]
    kind = "SL" if item["kind"] == "SL/EXIT" else item["kind"]
    strategy = f"NIFTY {p['strike']:g} {p['instrument_type']} | {p['expiry']}"
    lines = [f"{kind} | {strategy}", "Manual scanner reference; no broker fill assumed", f"Position ID {p['id']}"]
    if kind == "ENTRY":
        lines.extend(
            (
                f"Reference entry ask {p['entry_ask']:.2f}",
                f"Reference premium SL {p['premium_stop']:.2f}. Set your actual SL 12 points below your buy fill.",
                f"Underlying protection {p['stop']:g} (two completed closes beyond it)",
                f"Spot at entry {p.get('entry_spot', 'unavailable')}",
                f"Indicative premium T1/T2 {p.get('premium_targets', 'unavailable')} (projection, not fill)",
                f"Setup {p.get('pattern', item['reason'])}",
                f"T1 NIFTY {p['target']:g}. Close 50% and set the remaining premium SL 12 points below the T1 premium.",
                f"T2 NIFTY {p['target2']:g}. Close the remaining half.",
            )
        )
    elif kind == "T1":
        lines.extend(
            (
                "Close 50% of the original position.",
                f"T1 option premium reference {item['t1_premium_reference']:.2f} ({item['t1_premium_basis']})",
                f"New premium SL for the remainder {p['premium_stop']:.2f}",
            )
        )
    else:
        lines.extend(("Close the remaining position.", f"Trigger {item['reason']}"))
        if item.get("exit_premium_reference") is not None:
            lines.append(
                f"Exit premium reference {item['exit_premium_reference']:.2f} ({item['exit_premium_basis']})"
            )
        if item.get("reference_result_points") is not None:
            lines.append(
                f"Reference result per original premium unit {item['reference_result_points']:+.2f} points"
            )
    lines.extend((f"Observed at {item['observed_at']}", "Position size and fills are managed manually."))
    message = EmailMessage()
    message["From"], message["To"] = sender, recipient
    message["Message-ID"] = f"<{item['id']}@{sender.rsplit('@', 1)[-1]}>"
    message["Subject"] = f"[NIFTY Manual Scanner] {kind} | {strategy}"
    message.set_content("\n".join(lines))
    return message


def deliver(state: dict, path: Path, token: str) -> int:
    ready = [
        item
        for item in state["outbox"]
        if item.get("claim") == token
        and item.get("status") == "DELIVERY_UNCERTAIN"
        and item.get("smtp_stage") == "ARMED_NO_NETWORK"
    ]
    if not ready:
        return 0
    sender, recipient, secret = (
        os.environ.get(name) for name in ("EMAIL_SENDER", "EMAIL_RECEIVER", "EMAIL_PASSWORD")
    )
    if not all((sender, recipient, secret)):
        raise ScannerError("SMTP_CONFIGURATION_MISSING")
    failed = False
    for item in ready:
        if entry_delivery_expired(item, datetime.now(IST)):
            item["smtp_stage"] = "EXPIRED_AFTER_ARM_RECONCILE"
            save(path, state)
            continue
        message = delivery_message(item, sender, recipient)
        # Persist this marker locally as well as the previously committed
        # uncertain state. A failed persistence step cannot cause a resend.
        item["smtp_stage"] = "LOCAL_SEND_STARTED"
        save(path, state)
        try:
            with smtplib.SMTP_SSL(
                "smtp.gmail.com", 465, timeout=20, context=ssl.create_default_context()
            ) as smtp:
                smtp.login(os.environ.get("EMAIL_USERNAME") or sender, secret)
                if smtp.send_message(message):
                    raise ScannerError("SMTP_RECIPIENT_REJECTED")
        except (smtplib.SMTPException, OSError, ScannerError) as error:
            item["smtp_error_type"] = type(error).__name__
            failed = True
        else:
            item.update(status="SENT", smtp_stage="ACCEPTED_BY_SMTP", sent_at=datetime.now(IST).isoformat())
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
    version: str = "nifty-v3-unified-reference"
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
    pathway: str = "micro"
    mode: str = "shadow"
    risk: dict | None = None
    release: dict | None = None
    forward_test: bool = False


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
MODEL = LIVE_RISK = RELEASE_APPROVAL = None
STOP_POINTS = 12.0
ENTRY_APPROVAL_ENV = "NIFTY_V3_APPROVE_ENTRIES"
ENGINE_SCHEMA = 3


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
    """Return extrema at i only when both neighboring windows are closed."""
    result = []
    for i in range(radius, len(bars)-radius):
        val = directional_extent(bars[i], side)
        if val > max(directional_extent(x, side) for x in bars[i-radius:i]) and val >= max(
                directional_extent(x, side) for x in bars[i+1:i+radius+1]):
            result.append((i, side*val))
    return result


def scales(bars, prior):
    if len(bars) < 3:
        return None
    tail = bars[-30:]
    tr = [max(b.high-b.low, abs(b.high-a.close), abs(b.low-a.close)) for a,b in pairwise(tail)]
    intraday = median(tr)
    # prior 3-minute candles warm the open without requiring a full 15-minute bar.
    three = [b.high-b.low for b in prior.get(3, [])[-8:]]
    complete = [max(x.high for x in tail[i:i+3])-min(x.low for x in tail[i:i+3])
                for i in range(0,len(tail)-2,3)]
    a = median((three+complete)[-10:]) if three or complete else intraday*1.8
    a10 = median([b.high-b.low for b in prior.get(10, [])[-6:]] +
                 [max(x.high for x in tail[i:i+10])-min(x.low for x in tail[i:i+10])
                  for i in range(0,len(tail)-9,10)]) if prior.get(10) or len(tail)>=10 else a*1.8
    return max(1.0,a), max(1.0,intraday), max(a,a10)


def broad_context(bars, scale, previous=0):
    z=bars[-30:]
    net=z[-1].close-z[0].open
    travel=sum(abs(b.close-a.close) for a,b in pairwise(z))
    efficiency=abs(net)/max(travel,0.01)
    h=max(b.high for b in z); l=min(b.low for b in z)
    first=z[:max(2,len(z)//2)];second=z[max(2,len(z)//2):] or z[-1:]
    shift=median([b.close for b in second])-median([b.close for b in first])
    # Require displacement and persistent shift; a single opposing candle cannot flip the label.
    proposed=1 if net>0.7*scale and shift>0.25*scale else -1 if net<-0.7*scale and shift<-0.25*scale else 0
    if proposed==0 and previous and previous*net>=-0.5*scale:
        protected=previous
    elif previous and proposed==-previous and abs(shift)<0.55*scale:
        protected=previous
    else:
        protected=proposed
    regime=("BULLISH" if proposed==1 else "BEARISH" if proposed==-1 else "SIDEWAYS")
    if efficiency<0.18 and abs(shift)<0.5*scale:regime="SIDEWAYS"
    return dict(regime=regime, protected=protected, displacement=net, efficiency=efficiency,
                zone_width=h-l, median_shift=shift)


def price_geometry(bars, prior, side, spot, anchor, a, a10, pattern, levels=(), regime=None):
    """Target levels use already-known 3/10m swings and measured local expansion.
    Projections are explicitly labelled; no target is a predicted realized fill.
    """
    # Prior meaningful extremes plus causal pivots. 3-min bars are grouped by session.
    three=aggregate(bars,bars[0].start,3)
    ten=aggregate(bars,bars[0].start,10)
    values=[]
    for series,width in ((three,3),(ten,10)):
        for _,v in local_pivots(series[-24:],side):
            values.append((v,f"{width}M_SWING"))
        if len(series)>=2:
            values.append((side*max(directional_extent(b,side) for b in series[-12:]),f"{width}M_EXTREME"))
    for k,series in prior.items():
        if series:
            values.append((side*max(directional_extent(b,side) for b in series),f"PRIOR_{k}M_EXTREME"))
    # Distinguish marginal intra-zone obstacles from credible structural objectives.
    offsets=sorted((side*(v-spot),v,label) for v,label in values if side*(v-spot)>=0.25*a)
    # An OI barrier is potential, not proven. Use it in audit/ranking rather than fabricate targets.
    near_oi=sorted(side*(v-spot) for v in levels if side*(v-spot)>0)
    close=bars[-1].close
    local=bars[-min(20,len(bars)):]
    swing=max(b.high for b in local)-min(b.low for b in local)
    measured=max(1.05*a,min(2.5*a,0.6*swing))
    if offsets:
        d1,v1,b1=offsets[0]
        # A known nearby obstacle is not ignored merely to get a bigger target.
        if d1>1.75*a:
            d1=0.8*a;v1=spot+side*d1;b1="MEASURED_LOCAL_OBJECTIVE"
    else:
        d1=max(0.7*a,0.5*measured);v1=spot+side*d1;b1="MEASURED_LOCAL_OBJECTIVE"
    farther=[(d,v,l) for d,v,l in offsets if d>=d1+0.45*a]
    if farther and farther[0][0]<=3*a:
        d2,v2,b2=farther[0]
    else:
        d2=max(d1+0.6*a,measured);v2=spot+side*d2;b2="MEASURED_EXTENSION"
    range_pos=None
    if regime=="SIDEWAYS" and pattern not in ("RANGE_BREAKOUT","OPENING_EXPANSION"):
        # A range-edge reaction is a bounded excursion until the far edge is accepted.
        # Never project a breakout past a known range simply to enlarge a target.
        box=bars[-min(30,len(bars)):]
        near=side*min(-directional_extent(b,-side) for b in box)
        far=side*max(directional_extent(b,side) for b in box)
        space=side*(far-near)
        range_pos=side*(spot-near)/max(space,0.01)
        to_far=side*(far-spot)
        if to_far>0:
            # First objective at midrange or the first known structural obstacle;
            # second at the opposite interior edge, not beyond resistance/support.
            d2=min(d2,max(0,to_far-0.10*a))
            d1=min(d1,max(0.50*d2,0.0))
            v1=spot+side*d1;v2=spot+side*d2
            b1="RANGE_INTERIOR_OBJECTIVE";b2="RANGE_FAR_EDGE"
    return dict(spot_targets=[round(v1,2),round(v2,2)],distances=[d1,d2],target_basis=[b1,b2],
                potential_oi_barrier=near_oi[0] if near_oi else None, local_range=swing,range_position=range_pos,
                protected_level=anchor)


def defended_obstacle(bars,side,spot,a,m):
    """Nearby independently defended opposing price zone, known before trigger.
    No OI-only veto, no distant-level break requirement.
    """
    if len(bars)<12:return None
    local=bars[-90:];piv=local_pivots(local,side,2)
    tolerance=min(20,max(10,0.5*a));distance_max=max(0.65*m,0.40*a)
    nearest_level=None
    for j,v in reversed(piv):
        d=side*(v-spot)
        if not 0<d<=distance_max:continue
        for i,old in reversed(piv):
            if not i<=j-3 or abs(old-v)>tolerance:continue
            between=local[i+1:j]
            retreat=max((side*(old-(b.low if side==1 else b.high)) for b in between),default=0)
            if retreat>=0.85*a:
                if nearest_level is None or d<nearest_level[0]:nearest_level=(d,v,iso(local[j].start))
                break
    return nearest_level


def discover_price(bars, prior, slot, spot=None, previous=0):
    """Evaluate all recent causal 1-minute reaction completions, one common path.
    The fresh quote may confirm or invalidate a completed pattern, never create a fictitious candle.
    """
    if len(bars)<3:
        return dict(regime="UNAVAILABLE",protected=previous,opportunities=[],gap="INSUFFICIENT_CLOSED_BARS")
    # Don't silently interpolate missing minutes. Allow reconstructing after a short missing prefix,
    # but require the entire contiguous recent window used by the detector.
    last=bars[-1]
    if last.start+MINUTE!=slot:
        return dict(regime="UNAVAILABLE",protected=previous,opportunities=[],gap="MISSING_CLOSED_MINUTES")
    # Rebuild only from contiguous post-gap observations. A missing early bar must not poison all day.
    cuts=[i for i,(a,b) in enumerate(pairwise(bars),1) if b.start-a.start!=MINUTE]
    history_gap=None
    if cuts:
        history_gap=iso(bars[cuts[-1]].start);bars=bars[cuts[-1]:]
        if len(bars)<6:
            return dict(regime="UNAVAILABLE",protected=previous,opportunities=[],gap="RECOVERING_CLOSED_MINUTES")
    a,m,a10=scales(bars,prior)
    ctx=broad_context(bars,a,previous)
    spot=last.close if spot is None else spot
    out=[];blocked=[]
    n=len(bars)
    zone=min(20.0,max(10.0,0.55*a))
    retreat_min=max(0.22*a,0.45*m)
    # Build evidence as of each completed minute; age from its completion, never bar open.
    for side in (1,-1):
        anti=-side
        obstacle=defended_obstacle(bars,side,spot,a,m)
        def extreme(b): return b.low if side==1 else b.high
        def directional(b): return side*(b.close-b.open)
        def emit(pattern,j,anchor,trigger,strength,known,**why):
            if not 0<=j<n or known>slot or slot-known>6*MINUTE:return
            push=side*(spot-anchor)
            if push < -0.15*m or push>1.55*a:return
            # Extension filter relative to genuine price trigger, independent of broad trend.
            if side*(spot-trigger)>0.8*a or side*(spot-trigger)<-0.33*a:return
            if side*(spot-last.close)<-0.4*a:return
            # Causal follow-through relative to recent CLOSED prices. One wick in a noisy zone
            # is discovery, not actionable local direction. A fresh quote can confirm rather than
            # forcing a distant structural break; it must already be moving away from the test.
            recent=bars[max(0,n-4):n-1]
            pressure=side*(spot-median([b.close for b in recent])) if recent else 0.0
            if pressure<0.10*m:return
            strength+=min(pressure/a,0.6)*0.15
            # Ensure the most recent evidence has not reversed; distinguish a defended edge from an
            # ordinary midrange pause and penalize stale prior support when price has reached the other edge.
            edge_window=bars[max(0,j-24):j+1]
            near=side*min(-directional_extent(b,-side) for b in edge_window)
            far=side*max(directional_extent(b,side) for b in edge_window)
            width=side*(far-near)
            location=side*(anchor-near)
            # In a range or countertrend setup, demand an actual local boundary, not a retest in its center.
            counter=ctx["protected"]!=side or ctx["regime"]=="SIDEWAYS"
            if counter and pattern not in ("OPENING_EXPANSION","RANGE_BREAKOUT"):
                if location>max(0.40*a,0.28*width):return
                if side*(spot-near)>0.76*width and width>0:return
            # A contact on the latest few bars is better evidence than a stale reaction at the other edge.
            age=(slot-known)/MINUTE
            strength-=0.06*age
            # No direction merely from a broad trend: recent reaction must have persisted.
            if side*(spot-extreme(bars[j]))<retreat_min and pattern not in ("RANGE_BREAKOUT","OPENING_EXPANSION"):return
            ep=fingerprint(iso(bars[0].start),side,pattern,iso(bars[j].start))[:20]
            geom=price_geometry(bars,prior,side,spot,anchor,a,a10,pattern,regime=ctx["regime"])
            # If an independently defended obstacle is closer than one local noise excursion,
            # wait for acceptance through it rather than enter at a support/resistance wall.
            if obstacle is not None:
                blocked.append(dict(side=side,pattern=pattern,test_at=iso(bars[j].start),
                                    reason="DEFENDED_OPPOSING_LEVEL_NEARBY",distance=obstacle[0],level=obstacle[1]));return
            if geom["distances"][0]<0.28*a or geom["distances"][1]<0.7*a:
                blocked.append(dict(side=side,pattern=pattern,test_at=iso(bars[j].start),reason="INSUFFICIENT_STRUCTURAL_ROOM"));return
            out.append(dict(id=ep,episode=ep,side=side,pattern=pattern,anchor=anchor,
                trigger_level=trigger,trigger_at=iso(known),test_at=iso(bars[j].start),
                score=round(strength,5),a=a,m=m,a10=a10,geometry=geom,why=why,
                local_context="CONTINUATION" if ctx["protected"]==side else
                "REVERSAL" if ctx["protected"]==-side else "RANGE_TRANSITION"))
        piv=local_pivots(bars,anti)
        # Current testing extreme can be the most recent closed bar, and tests must be separated.
        for j in range(max(1,n-6),n):
            b=bars[j]; edge=extreme(b); follow=bars[j+1:]
            if side*(spot-edge)<retreat_min or any(side*(extreme(x)-edge)<-0.15*m for x in follow):continue
            # Actual closed rejection, then a close or fresh quote confirming retreat. No requirement for identical ticks.
            off=side*(b.close-edge)
            if off<0.22*m and not any(side*(x.close-edge)>=retreat_min for x in follow):continue
            trigger=next((x.close for x in [b,*follow] if side*(x.close-edge)>=retreat_min),None)
            if trigger is None:continue
            tb=next(x for x in [b,*follow] if x.close==trigger)
            known=tb.start+MINUTE
            pri=[(i,v) for i,v in piv if max(1,j-90)<=i<=j-3 and abs(v-edge)<=zone]
            if pri:
                # The first qualified test is a real pivot known before the later contact.
                # Select the strongest separated defended level, not an arbitrary adjacent micro-pivot.
                def independent(x):
                    i,v=x;mid=bars[i+1:j]
                    runup=max((side*((z.high if side==1 else z.low)-v) for z in mid),default=0.0)
                    return runup-abs(v-edge)
                i,v=max(pri,key=independent)
                between=bars[i+1:j]
                excursion=max((side*((x.high if side==1 else x.low)-v) for x in between),default=0)
                # The prior test must have been defended, not simply one tick at a rolling extreme.
                if excursion>=0.75*a and side*(spot-v)>=-0.2*m:
                    strength=1.0+min(side*(spot-edge)/a,0.8)*0.45+min(excursion/a,2)*0.12
                    # A defended retest against a broad movement is assessed independently.
                    role="DOUBLE_REVERSAL" if ctx["protected"]!=side else "DEFENDED_CONTINUATION"
                    cluster=bars[max(0,j-3):j]
                    reference=median([x.close for x in cluster])
                    # Confirm reversal pressure independently; a weaker double test must not veto a separate continuation.
                    if role!="DOUBLE_REVERSAL" or side*(spot-reference)>=0.15*m:
                        emit(role,j,(v+edge)/2,trigger,strength,known,prior_test=iso(bars[i].start),
                             prior_level=v,independent_excursion=excursion,zone_tolerance=zone)
            # Higher-low / lower-high resumption can occur without double identical tests.
            pre=bars[max(0,j-18):j]
            if len(pre)>=6:
                impulse=side*(pre[-1].close-pre[0].open)
                preceding=side*max(directional_extent(x,side) for x in pre)
                correction=side*(preceding-edge)
                lower=[v for i,v in piv if max(0,j-20)<=i<j-1]
                defended=bool(lower and side*(edge-lower[-1])>=-0.15*m)
                recover=side*(spot-edge)
                push=side*(spot-b.close)
                if impulse>=0.85*a and 0.4*a<=correction<=min(2.1*a,1.05*impulse) and defended and (follow or push>=0.25*m):
                    emit("PULLBACK_CONTINUATION",j,edge,trigger,0.88+min(impulse/a,2)*0.15+min(recover/a,1)*0.18,
                         known,impulse=impulse,pullback=correction,defended_swing=lower[-1])
        # Opening expansion, compressed-range release, and failed-break reversal, all causal.
        for j in range(max(3,n-5),n):
            b=bars[j]; pre=bars[:j] if j<9 else bars[max(0,j-18):j]
            if len(pre)<3:continue
            rim=side*max(directional_extent(x,side) for x in pre)
            opposite=side*min(-directional_extent(x,-side) for x in pre)
            width=side*(rim-opposite)
            travel=sum(abs(y.close-x.close) for x,y in pairwise(pre))
            eff=abs(pre[-1].close-pre[0].open)/max(travel,0.01)
            advance=side*(b.close-rim)
            continued=side*(spot-rim)
            if advance>=0.14*m and continued>=0 and side*(b.close-b.open)>=0.35*m and continued<=1.0*a:
                opening=j<9
                compressed=width<=2.6*a and eff<=0.5
                if opening or compressed:
                    anchor=opposite if width<=1.4*a else rim-side*0.4*a
                    emit("OPENING_EXPANSION" if opening else "RANGE_BREAKOUT",j,anchor,b.close,
                         0.93+min(advance/a,0.6)*0.35,b.start+MINUTE,width=width,efficiency=eff)
            # Failed breakout: closed excursion outside a known zone and close back inside.
            boundary=side*min(-directional_extent(x,-side) for x in pre)
            edge=extreme(b)
            if side*(boundary-edge)>=0.15*m and side*(b.close-boundary)>=0.15*m and side*(spot-boundary)>=0.25*m:
                if len(pre)>=6 and width<=3.5*a:
                    emit("FAILED_BREAKOUT",j,edge,b.close,1.02+min(side*(spot-edge)/a,1)*0.28,
                         b.start+MINUTE,prior_boundary=boundary,false_break=side*(boundary-edge))
    # Keep strongest per side per setup, deterministic; do not select an arbitrary side when ambiguous.
    out.sort(key=lambda x:(x["score"],x["trigger_at"],x["id"]),reverse=True)
    seen=set(); unique=[]
    for x in out:
        tag=(x["side"],x["test_at"])
        if tag not in seen:unique.append(x);seen.add(tag)
    local=unique[0]["side"] if unique else 0
    if unique and any(x["side"]!=local and unique[0]["score"]-x["score"]<0.12 for x in unique):
        local=0
    return {**ctx,"local_direction":local,"opportunities":unique[:10],"blocked_setups":blocked[:12],"gap":None,
            "metrics":{"a":a,"m":m,"a10":a10,"zone":zone},"spot":spot,"history_gap":history_gap}


def valid_chain(raw, snapshot, rules):
    if not raw or raw.get("source")!=snapshot.get("source"):
        return None,"MISSING_CURRENT_CHAIN"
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


def row_participation(new, old, refreshed_mid):
    if not old:return None
    oi=optional(new.get("oi"),minimum=0);oi0=optional(old.get("oi"),minimum=0)
    b0=optional(old.get("bid"),minimum=.01);a0=optional(old.get("ask"),minimum=.01)
    if oi is None or not oi0 or not b0 or not a0 or a0<b0:return None
    mid0=(a0+b0)/2; change=refreshed_mid-mid0; d=100*(oi-oi0)/oi0
    label=("LONG_BUILDUP" if d>0 and change>0 else "COVERING" if d<0 and change>0 else
           "WRITING" if d>0 and change<0 else "LIQUIDATION" if d<0 and change<0 else "UNCHANGED")
    return dict(oi_change_pct=d,mid_change=change,previous_mid=mid0,classification=label)


def evaluate_entries(snapshot,state,config,price,model=None):
    r=config.rules; slot=snapshot["scan"];at=snapshot["now"]
    base=dict(candidates=[],slot=iso(slot),price_direction=price.get("regime"),
              local_direction=price.get("local_direction",0),opportunities=price.get("opportunities",[]),
              blocked_setups=price.get("blocked_setups",[]))
    if price.get("gap"):return {**base,"decision":price["gap"]}
    if not slot<=at<min(slot+INTERVAL,snapshot["entry_end"]):return {**base,"decision":"STALE_DISPATCH_OR_ENTRY_CUTOFF"}
    if not price["opportunities"]:return {**base,"decision":"PRICE_SETUP_BLOCKED" if price.get("blocked_setups") else "NO_LOCAL_TRIGGER"}
    if not price.get("local_direction"):return {**base,"decision":"COMPETING_LOCAL_DIRECTIONS"}
    spot=fresh_read(snapshot.get("spot"),"last_price",slot,at,r)
    if not spot:return {**base,"decision":"STALE_SPOT"}
    raw=snapshot.get("chain");chain,why=valid_chain(raw,snapshot,r)
    if why:return {**base,"decision":why}
    prior=previous_chain(raw,state.get("captures",[]),snapshot,r)
    if prior is None:return {**base,"decision":"MISSING_PREVIOUS_COMPARABLE_CHAIN"}
    rows=record_rows(raw); old=record_rows(prior)
    refresh=snapshot.get("refresh") or {}
    try:
        rt=timestamp(refresh["received_at"]);quotes=refresh["quotes"]
    except INPUT_ERRORS:return {**base,"decision":"REFRESH_UNAVAILABLE"}
    if not at<=rt<min(slot+INTERVAL,snapshot["entry_end"]):return {**base,"decision":"REFRESH_OUTSIDE_SLOT"}
    latest=fresh_read(quotes.get(INDEX),"last_price",slot,rt,r)
    if not latest or latest.at<spot.at or abs((latest.at-capture_time(raw)).total_seconds())>r.fresh:
        return {**base,"decision":"REFRESH_SPOT_STALE"}
    grid=sorted(set(snapshot.get("listed_grid") or chain.grid))
    # Recompute the full causal decision at the refreshed spot. An ATM change is not a blanket veto.
    checked=discover_price(snapshot["bars"],snapshot["warmup"],slot,latest.price,price.get("protected",0))
    options=checked.get("opportunities",[])
    if not options:return {**base,"decision":"REFRESH_PRICE_INVALIDATED"}
    if checked.get("local_direction")!=price.get("local_direction"):
        return {**base,"decision":"REFRESH_DIRECTION_CHANGED_OR_AMBIGUOUS"}
    side=checked["local_direction"];leg="CE" if side==1 else "PE"
    current_levels=[]
    wing=window_for(grid,latest.price)
    other="PE" if side==1 else "CE"
    # Potential OI barriers ranked among nearby strikes; no demand for every leg before evaluating.
    for k in wing:
        op=chain.legs.get((k,leg))
        if op and op.oi is not None:current_levels.append((op.oi,k))
    levels=[k for _,k in sorted(current_levels,reverse=True)[:2]]
    base.update(oi_route=raw.get("oi_basis","OPTION_CHAIN"),oi_time_basis=raw.get("time_basis","legacy_receipt"),
                previous_oi_at=iso(capture_time(prior)),current_oi_at=iso(capture_time(raw)),
                current_atm=nearest(grid,latest.price) if grid else None,refreshed_opportunities=options,
                oi_barriers=levels)
    ranked=[]
    for setup in options:
        if setup["side"]!=side:continue
        if setup["episode"] in state.get("retired_episodes",[]) or (
            state.get("last_exit_at") and setup["test_at"]<=state["last_exit_at"]):
            base["candidates"].append(dict(setup_id=setup["id"],reason="FRESH_INDEPENDENT_SETUP_REQUIRED"));continue
        last_closed=state.get("last_closed_setup") or {}
        if last_closed.get("side")==side and last_closed.get("anchor") is not None and abs(
                setup["anchor"]-last_closed["anchor"])<=checked["metrics"]["zone"]:
            after=[b for b in snapshot["bars"] if b.start>=timestamp(last_closed["closed_at"])]
            excursion=max((side*((b.high if side==1 else b.low)-last_closed["anchor"]) for b in after),default=0)
            if excursion<0.8*setup["a"] and setup["pattern"] not in ("RANGE_BREAKOUT","FAILED_BREAKOUT"):
                base["candidates"].append(dict(setup_id=setup["id"],reason="SAME_ZONE_WITHOUT_NEW_INDEPENDENT_EXCURSION"));continue
        local_bars=[b for b in snapshot["bars"] if not checked.get("history_gap") or b.start>=timestamp(checked["history_gap"])]
        geom=price_geometry(local_bars,snapshot["warmup"],side,latest.price,setup["anchor"],
                            setup["a"],setup["a10"],setup["pattern"],levels,checked["regime"])
        for strike in strike_candidates(grid,latest.price,side):
            qrow=dict(setup_id=setup["id"],pattern=setup["pattern"],side=side,strike=strike,
                      spot=latest.price,refresh_at=iso(rt),geometry=geom,trigger_at=setup["trigger_at"])
            base["candidates"].append(qrow)
            def reject(reason):qrow["reason"]=reason
            opt=chain.legs.get((strike,leg))
            if not opt or side*(latest.price-strike)<=0:
                reject("MISSING_ITM_CONTRACT");continue
            meta=rows[opt.key];old_meta=old.get(opt.key)
            if old_meta and (old_meta["side"]!=leg or old_meta["strike"]!=strike or old_meta["lot_size"]!=opt.lot):
                reject("CONTRACT_IDENTITY_CHANGED");continue
            bid,ask=(fresh_read(quotes.get(opt.key),k,slot,rt,r) for k in ("bid","ask"))
            if not bid or not ask or ask.price<bid.price or ask.price<=STOP_POINTS:
                reject("MISSING_OR_INVALID_EXECUTABLE_QUOTE");continue
            if abs((bid.at-latest.at).total_seconds())>r.fresh:
                reject("QUOTE_SPOT_TIME_SKEW");continue
            spread=ask.price-bid.price
            if spread>min(r.spread_max,r.spread_fraction*ask.price):
                reject("WIDE_SPREAD");continue
            if opt.volume is None or opt.volume<opt.lot or any(
                (optional((quotes.get(opt.key) or {}).get(k),minimum=0) or 0)<opt.lot
                for k in ("bid_size","ask_size") if (quotes.get(opt.key) or {}).get(k) is not None):
                reject("INSUFFICIENT_LIQUIDITY");continue
            if not timely_chain_row(meta,raw,snapshot["open"],r) or not timely_chain_row(old_meta,prior,snapshot["open"],r):
                reject("STALE_OR_UNVERIFIABLE_CONTRACT_OI");continue
            part=row_participation(meta,old_meta,(bid.price+ask.price)/2)
            if part is None:
                reject("MISSING_COMPARABLE_CONTRACT_OI");continue
            qrow["participation"]=part
            prev_spot=optional(prior.get("spot_value"),minimum=.01)
            observed_move=side*(latest.price-prev_spot) if prev_spot is not None else None
            # A retest might arrive against 3m net price; don't reject merely for negative net OI.
            # Strong contrary fresh *option* evidence when underlying has actually moved this way matters.
            if observed_move is not None and observed_move>=0.35*setup["a"] and part["mid_change"] < -max(spread,0.20*observed_move):
                reject("CONTRADICTORY_PREMIUM_RESPONSE");continue
            greek=fresh_greeks(meta,slot,rt)
            greeks_time=meta.get("greeks_at") or meta.get("greeks_received_at") or raw.get("received_at")
            try:greek=greek and max(slot,rt-timedelta(seconds=r.fresh))<=timestamp(greeks_time)<=rt
            except INPUT_ERRORS:greek=False
            delta=opt.delta if greek and opt.delta is not None and 0.15<=side*opt.delta<=1 else None
            basis="GREEK_PROVIDER_OR_RECEIPT"
            if delta is None:
                # A measured sensitivity may substitute only from a real matched adjacent observation.
                slope=part["mid_change"]/observed_move if observed_move is not None and abs(observed_move)>=0.35*setup["a"] else None
                if slope is None or not 0.2<=slope<=1.0:
                    reject("NO_TRUSTWORTHY_PREMIUM_SENSITIVITY");continue
                delta=side*slope;basis="ADJACENT_OBSERVED_MID_RESPONSE"
            gamma=opt.gamma if greek and opt.gamma is not None and 0<=opt.gamma<=.05 else 0.0
            t1,t2=geom["distances"]
            if t1<0.28*setup["a"] or t2<0.7*setup["a"] or t2<=t1:
                reject("INSUFFICIENT_STRUCTURAL_ROOM");continue
            remaining=(snapshot["exit"]-rt)/MINUTE
            # Expected time from 3m volatility is a transparent heuristic, not calibrated probability.
            speed=max(setup["a"]/3,0.01)
            times=[max(3,d/speed) for d in (t1,t2)]
            # Don't create an objective that cannot reasonably be reached before end of session.
            if times[0]>remaining:
                reject("INSUFFICIENT_SESSION_ROOM");continue
            theta=optional(meta.get("theta_per_minute")) if greek else None
            tick_size=optional(meta.get("tick_size"),minimum=0.000001) or 0.01
            targets=[round(math.floor((bid.price+abs(delta)*d+0.5*gamma*d*d+min(0,theta or 0)*minutes+1e-9)/tick_size)*tick_size,4)
                     for d,minutes in zip((t1,t2),times)]
            if not ask.price<targets[0]<targets[1]:
                reject("NO_POSITIVE_PROJECTED_PREMIUM_ROOM");continue
            # Target distance relative to fixed stop is scored, not an added risk veto.
            gain1,gain2=(x-ask.price for x in targets)
            response=part["mid_change"]
            oi_support=math.tanh(part["oi_change_pct"]/5)*(1 if response>=0 else -1)
            quote_response=math.tanh(response/max(STOP_POINTS,spread))
            # Reward/time, responsiveness, fresh participation and spread all inform ranking.
            merit=setup["score"]+0.25*math.tanh(gain1/STOP_POINTS)+0.15*math.tanh(gain2/STOP_POINTS)
            merit+=0.12*quote_response+0.07*oi_support-0.15*spread/STOP_POINTS-0.05*min(times[1]/max(remaining,1),2)
            c=dict(key=opt.key,leg=leg,source=chain.source,expiry=chain.expiry,strike=strike,lot=opt.lot,
                   bid=bid.price,ask=ask.price,time=iso(bid.at),spread=spread,delta=delta,gamma=gamma,
                   iv=opt.iv,volume=opt.volume,sensitivity_basis=basis,greeks_time_basis=meta.get("greeks_at") or "receipt/unknown")
            plan=dict(entry=ask.price,premium_stop=premium_stop_reference(ask.price,STOP_POINTS),
                premium_targets=targets,spot_targets=geom["spot_targets"],target_basis=geom["target_basis"],
                stop=setup["anchor"]-side*max(2,0.12*setup["a"]),times=times,
                rr=[gain1/STOP_POINTS,gain2/STOP_POINTS],score=round(merit,6))
            qrow.update(reason="QUALIFIED",contract=c,plan=plan,setup=setup,score=plan["score"])
            ranked.append(qrow)
    if not ranked:return {**base,"decision":"NO_EXECUTABLE_STRIKE"}
    ranked.sort(key=lambda x:(x["score"],-x["contract"]["spread"],-abs(x["strike"]-latest.price)),reverse=True)
    for i,row in enumerate(ranked,1):row["rank"]=i
    return {**base,"decision":"QUALIFIED","selected":ranked[0]}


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
                partial="HALF_MANUAL",iv=c["iv"],trigger=s["trigger_level"],pattern=s["pattern"])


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
                   exit_fraction=fraction,reference_result_points=points,ambiguity=ambiguity,gap_from=p.get("gap_from"))
    state.update(last_exit_slot=iso(snapshot["scan"]),last_exit_at=iso(observed),
                 last_closed_setup={"side":p["side"],"anchor":p.get("protection",p["stop"]),
                                    "closed_at":iso(observed),"reason":reason})
    if p["status"]=="EXITED":state["position"]=None
    return dict(action=p["status"],reason=reason,premium=bid,ambiguity=ambiguity)


def manage_position(snapshot,state,price,r,events):
    p=state.get("position")
    if not p:return {"action":"FLAT"}
    if p.get("status")=="EXIT_UNCERTAIN":return {"action":"EXIT_UNCERTAIN"}
    at,slot=snapshot["now"],snapshot["scan"]; opened=timestamp(p["opened_at"])
    # Retain original plan for migrated positions. Don't silently recalculate their risk/targets.
    if any(p.get(k) is None for k in ("premium_stop","stop","target","target2")):
        state["migration_blocker"]="UNRESOLVED_ORIGINAL_RISK_PLAN";return {"action":"MIGRATION_BLOCKED"}
    side=p["side"]; tape=snapshot.get("position_tape") or {}
    same=(tape.get("source")==p.get("provider") and tape.get("key")==p.get("instrument_key") and tape.get("expiry")==p.get("expiry"))
    q=fresh_read(tape.get("quote"),"bid",slot,at,r) if same else None
    spot=fresh_read(tape.get("spot_quote"),"last_price",slot,at,r) if same else None
    if spot is None:spot=fresh_read(snapshot.get("spot"),"last_price",slot,at,r)
    cursor=timestamp(p.get("monitored_through",p["opened_at"]))
    options={b.start+MINUTE:b for b in snapshot.get("options",[]) if same and b.start>=opened and b.volume>0}
    bars=[b for b in snapshot.get("bars",[]) if b.start>=opened and b.start+MINUTE>cursor]
    previous_breach=p.get("breach_count",0)
    # Evaluate elapsed completed candles in chronological order, never use a current bid as an old bid.
    previous_known=timestamp(p["last_structure_at"]) if p.get("last_structure_at") else None
    for b in bars:
        known=b.start+MINUTE; ob=options.get(known)
        if previous_known and known-previous_known!=MINUTE:previous_breach=0
        p["last_structure_at"]=iso(known);previous_known=known
        if ob is None:p.setdefault("gap_from",iso(known))
        if ob and ob.low<=p["premium_stop"]:
            changed=timestamp(p["t1_at"]) if p.get("t1_at") else None
            if changed and ob.start<changed<known:
                # OHLC can include prices before T1 raised the stop. Do not retroactively apply the new stop.
                p.setdefault("gap_from",iso(changed));p["stop_order_ambiguity"]="T1_STOP_CHANGED_INSIDE_CANDLE"
            else:
                return close_position(snapshot,state,p,events,known,"PREMIUM_STOP_TRADE_TOUCH",None,b.close,
                                      "Trade OHLC low touched stop; bid/fill and within-bar ordering unknown")
        previous_breach=previous_breach+1 if side*(b.close-p["stop"])<=0 else 0
        p["breach_count"]=previous_breach
        p["monitored_through"]=iso(known)
        if previous_breach>=2:
            return close_position(snapshot,state,p,events,known,"STRUCTURAL_INVALIDATION",None,b.close,
                                  "Two completed closes beyond original protection; historical executable bid unavailable")
    # Record gap even if no bars at a missed scan. Current fresh bid stays actionable despite missing chain.
    if slot>cursor+MINUTE and not options:p.setdefault("gap_from",iso(cursor+MINUTE))
    if q and q.at>opened and iso(q.at)>p.get("last_quote_at",""):
        v=q.price;p["last_quote_at"]=iso(q.at)
        paired=spot and spot.at>opened and abs((spot.at-q.at).total_seconds())<=r.fresh
        sp=spot.price if paired else None
        if v<=p["premium_stop"]:
            return close_position(snapshot,state,p,events,q.at,"PREMIUM_STOP",v,sp)
        # A bid alone cannot prove a paired spot objective; spot alone cannot prove a premium objective.
        targets=p.get("premium_targets")
        if targets and len(targets)==2 and paired:
            known=max(q.at,spot.at)
            if not p.get("target1_hit") and side*(sp-p["target"])>=0 and v>=targets[0]:
                p.update(target1_hit=True,status="T1_REACHED",fraction=0.5,t1_premium_reference=v,
                         t1_premium_basis="OBSERVED_BID",t1_at=iso(known))
                old_stop=p["premium_stop"]; p["premium_stop"]=max(old_stop,premium_stop_reference(v,STOP_POINTS))
                position_event(state,events,"T1",p,at,"FIRST_OBJECTIVE",known,spot=sp,premium=v,
                               t1_premium_reference=v,t1_premium_basis="OBSERVED_BID",old_stop=old_stop,
                               new_stop=p["premium_stop"],gap_from=p.get("gap_from"))
            if p.get("target1_hit") and side*(sp-p["target2"])>=0 and v>=targets[1]:
                return close_position(snapshot,state,p,events,known,"SECOND_OBJECTIVE",v,sp)
        # Decay management: post-T1 persistent same-contract weakness only with local price structure failure.
        history=p.setdefault("bid_history",[]);history.append([iso(q.at),v,sp]);del history[:-3]
        if p.get("target1_hit") and len(history)==3 and all(x[2] is not None for x in history):
            consecutive=all(0<(timestamp(y[0])-timestamp(x[0])).total_seconds()<=240 for x,y in pairwise(history))
            weak=history[0][1]>history[1][1]>history[2][1] and history[0][1]-v>=0.4*STOP_POINTS
            # Detect adverse closes through latest *known* defended swing, not a one-candle wobble.
            known_bars=[b for b in snapshot.get("bars",[]) if b.start+MINUTE<=slot and b.start>=opened]
            pivots=local_pivots(known_bars[:-2],-side) if len(known_bars)>=6 else []
            if consecutive and weak and pivots:
                level=pivots[-1][1];reversal=all(side*(b.close-level)<0 for b in known_bars[-2:])
                if reversal:
                    return close_position(snapshot,state,p,events,q.at,"POST_T1_STRUCTURE_AND_PREMIUM_WEAKNESS",v,sp)
    if at>=snapshot["exit"] or opened.date()!=at.date():
        return close_position(snapshot,state,p,events,at,"SESSION_EXIT",q.price if q else None,spot.price if spot else None)
    return dict(action="HOLD" if q else "DATA_GAP",premium=q.price if q else None,
                premium_stop=p["premium_stop"],gap_from=p.get("gap_from"),fraction=p.get("fraction"),
                target_status="PAIRED" if p.get("premium_targets") else "LEGACY_TARGETS_UNVERIFIED")


def process_scan(raw_snapshot,prior_state,config=ScanConfig(),model=None):
    # Same held-contract tape may be supplied by deterministic offline replay adapter.
    supplied=prior_state.get("position")
    if supplied and not raw_snapshot.get("position_tape"):
        tape=(raw_snapshot.get("instrument_tapes") or {}).get(supplied.get("instrument_key"))
        if tape:raw_snapshot={**raw_snapshot,"position_tape":tape,"option_minutes":tape.get("option_minutes",[])}
    snapshot=normalize_snapshot(raw_snapshot)
    state=copy.deepcopy(prior_state);state.setdefault("outbox",[])
    slot=snapshot["scan"];day=snapshot["open"].date().isoformat();events=[]
    if state.get("v2_session")!=day or state.get("unified_schema")!=ENGINE_SCHEMA:
        state.update(v2_session=day,unified_schema=ENGINE_SCHEMA,captures=[],retired_episodes=[],trial_quote_watch={})
        # Retain active plan and unresolved outbox. Never reset them during migration.
        for k in ("price","last_slot","last_exit_slot","last_closed_setup","v2_provider_prices"):
            state.pop(k,None)
    if state.get("last_slot","")>iso(slot):
        return state,{"decision":"OUT_OF_ORDER_SCAN"},{"management":{"action":"NOT_PROCESSED"}},events
    raw=snapshot.get("chain")
    if raw:snapshot["chain"]=trial_chain_metadata(raw)
    tick=fresh_read(snapshot.get("spot"),"last_price",slot,snapshot["now"],config.rules)
    previous=(state.get("price") or {}).get("protected",0)
    price=discover_price(snapshot["bars"],snapshot["warmup"],slot,tick.price if tick else None,previous)
    state["price"]={**price,"session":iso(snapshot["open"]),"provider":snapshot.get("source")}
    active=state.get("position")
    if active and config.mode=="live":
        pending=next((e for e in state["outbox"] if e.get("kind")=="ENTRY" and e["position"]["id"]==active["id"]
                      and e.get("status") in ("PENDING","CLAIMED") and not e.get("attempted_at")),None)
        if pending and entry_delivery_expired(pending,snapshot["now"]):
            expire_unattempted_entry(state,pending,snapshot["now"])
    managed=manage_position(snapshot,state,price,config.rules,events)
    duplicate=state.get("last_slot")==iso(slot)
    decision=dict(decision="DUPLICATE_SCAN") if duplicate else evaluate_entries(snapshot,state,config,price,model)
    blocked=state.get("position") or state.get("migration_blocker") or state.get("last_exit_slot")==iso(slot) or any(
        e.get("status") in ("PENDING","CLAIMED","DELIVERY_UNCERTAIN") for e in state["outbox"])
    enabled=config.mode=="replay" or (config.mode=="live" and os.environ.get(ENTRY_APPROVAL_ENV)=="1")
    if decision.get("selected"):
        if blocked:decision["decision"]="POSITION_OR_OUTBOX_UNRESOLVED"
        elif not enabled:decision["decision"]="SHADOW_ENTRY_DISABLED"
        else:
            row=decision["selected"];p=open_position(row,snapshot,config)
            state["position"]=p; state.setdefault("retired_episodes",[]).append(row["setup"]["episode"])
            position_event(state,events,"ENTRY",p,timestamp(row["refresh_at"]),p["pattern"],
                           timestamp(row["refresh_at"]),quote_at=p["quote_at"],execution=p["entry_evidence"])
            decision["decision"]="ENTRY"
    # Bounded same-session OI snapshots. Not historical training.
    chain=snapshot.get("chain")
    try:
        validated,why=valid_chain(chain,snapshot,config.rules)
        if validated and not any(c.get("source")==chain.get("source") and
            slot_at(snapshot["open"],timestamp(c["received_at"]))==slot for c in state["captures"]):
            grid=sorted(set(snapshot.get("listed_grid") or validated.grid))
            keep=set(window_for(grid,tick.price)) if tick else set()
            if tick and grid:
                idx=grid.index(nearest(grid,tick.price));keep.update(grid[max(0,idx-4):idx+5])
            position=state.get("position") or {}
            compact=[row for row in record_rows(chain).values() if row["strike"] in keep or row["instrument_key"]==position.get("instrument_key")]
            state["captures"].append({**chain,"rows":compact,"spot_value":tick.price if tick else None})
            del state["captures"][:-8]
    except INPUT_ERRORS:
        decision["capture_status"]="INVALID_CAPTURE_NOT_RETAINED"
    state["last_slot"]=iso(slot)
    audit=dict(slot=iso(slot),dispatch_at=iso(snapshot["dispatch"]),decision_at=iso(snapshot["now"]),
               provider=snapshot.get("source"),regime=price.get("regime"),protected=price.get("protected"),
               local_direction=price.get("local_direction"),price_gap=price.get("gap"),price_context=price,
               management=managed,entry_mode="MODELED_REPLAY" if config.mode=="replay" else "APPROVED_LIVE" if enabled else "ENTRY_DISABLED",
               model_hash=None,rule_hash=fingerprint(vars(config.rules),ENGINE_SCHEMA))
    return state,decision,audit,events


def replay_session(snapshots, config=ScanConfig(), model=None, initial_state=None):
    state = initial_state or {"position": None, "outbox": []}
    results = []
    for snapshot in snapshots:
        state, decision, audit, events = process_scan(snapshot, state, config, model)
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
    item.update(status="EXPIRED", expired_at=iso(now), smtp_stage="EXPIRED_WITHOUT_ATTEMPT")
    position = state.get("position")
    if not position or position["id"] != item["position"]["id"]:
        return
    state.update(position=None, last_expired_entry=position["id"])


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


def upcoming_session(state, feed, day, expiry, errors):
    if not expiry or expiry == day.isoformat():
        return None
    calendar = state.setdefault("v2_next_session", {})
    if calendar.get("from") == day.isoformat():
        return calendar["day"]
    for offset in range(1, 8):
        future = day + timedelta(days=offset)
        try:
            session = feed.session(future)
        except INPUT_ERRORS:
            errors["next_session"] = "CALENDAR_UNAVAILABLE"
            return None
        if session:
            calendar.update({"from": day.isoformat(), "day": future.isoformat()})
            return calendar["day"]
    return None


def option_snapshot(state, feed, expiry, listed, spot, slot, clock, errors):
    """Retry within this slot, then keep comparable OI on the recovered route."""
    grid = sorted({item["strike"] for item in listed})
    wing = window_for(grid, spot.price)
    if not wing:
        errors["current_chain"] = "STRIKE_WINDOW_UNAVAILABLE"
        return None, []
    atm = nearest(grid, spot.price)
    center = grid.index(atm)
    # Retain one adjacent strike beyond the trading wing for ATM drift.
    band = set(grid[max(0, center - 4) : center + 5])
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
    return None, trace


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
                optional_call, errors, "initial_quote", quote_snapshot, feed, [INDEX, VIX], clock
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
        "candidate_minutes": {},
        "opening_map": state.get("map"),
        "adapter_errors": errors,
    }
    initial = captured["initial"]
    if initial:
        frame.update(spot=initial[0].get(INDEX), vix=initial[0].get(VIX), initial_received=iso(initial[1]))
    directory = captured["directory"]
    if directory:
        expiry, listed = directory
        spot_for_chain = fresh_read(frame.get("spot"), "last_price", slot, clock(), Rules())
        chain, trace = option_snapshot(state, feed, expiry, listed, spot_for_chain, slot, clock, errors) if (
            spot_for_chain and slot < min(closes, instant(opens.date(), 15, 0))
        ) else (None, [])
        calls = {row["strike"] for row in listed if row["side"] == "CE"}
        puts = {row["strike"] for row in listed if row["side"] == "PE"}
        frame.update(chain=chain, listed_grid=sorted(calls & puts), chain_transport=trace)
        if chain and not any(
            row.get("greeks_at") and row.get("tick_size") for row in record_rows(chain).values()
        ):
            frame["tier"] = "receipt_chain_unverified_greek_or_tick"
    else:
        chain, listed = None, []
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
    keys = []
    if chain and initial and slot < min(closes, instant(opens.date(), 15, 0)):
        spot = read_quote(initial[0].get(INDEX), "last_price", slot, clock())
        if spot and frame["listed_grid"]:
            keys = [
                row["instrument_key"]
                for side, leg in ((1, "CE"), (-1, "PE"))
                for strikes in [strike_candidates(frame["listed_grid"], spot.price, side)]
                for row in listed
                if row["side"] == leg and row["strike"] in strikes
            ]
    band_keys = list(record_rows(chain)) if chain else []
    watch = {
        key: item
        for key, item in (state.get("trial_quote_watch") or {}).items()
        if item["source"] == feed.source and item["until"] >= iso(slot)
    }
    if keys or watch or band_keys:
        refresh = optional_call(
            errors, "refresh", quote_snapshot, feed, [INDEX, *dict.fromkeys([*keys, *band_keys, *watch])], clock
        )
        if refresh:
            frame["refresh"] = {"received_at": iso(refresh[1]), "quotes": refresh[0]}
            if watch:
                frame["trial_quote_watch"] = watch
    if keys and os.environ.get("NIFTY_V3_CAPTURE_CANDIDATE_CANDLES") == "1":
        with ThreadPoolExecutor(max_workers=4) as workers:
            data = workers.map(lambda key: optional_call(errors, "candles_" + key, feed.candles, key), keys)
            for key, raw in zip(keys, data):
                valid = optional_call(errors, "candidate_schema_" + key, clip_bars, raw or [], opens, slot)
                frame["candidate_minutes"][key] = [b.serialize() for b in (valid or []) if b.volume > 0][-5:]
    frame["prior_session"] = warmup_for(state, feed, opens, errors)
    if position:
        frame["next_session"] = upcoming_session(state, feed, opens.date(), position.get("expiry"), errors)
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
        ScanConfig(mode=mode, risk=LIVE_RISK, release=RELEASE_APPROVAL, forward_test=False),
        MODEL,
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
        if not p.get("target1_hit"):
            p["premium_stop"] = p["initial_premium_stop"]
        else:
            p["premium_stop"] = max(p["premium_stop"],p["initial_premium_stop"])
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
        if not p or p["id"] != args.reconcile_flat or os.environ.get("MANUAL_FLAT_CONFIRMED") != "1":
            raise ScannerError("VERIFIED_POSITION_AND_FLAT_CONFIRMATION_REQUIRED")
        state.update(position=None, last_exit_at=iso(now))
        state.pop("migration_blocker", None)
        result = {"decision": "OPERATOR_RECONCILED_FLAT", "position_id": p["id"]}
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
