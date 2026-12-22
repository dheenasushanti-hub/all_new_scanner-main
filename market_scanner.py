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

VERSION = "2.1.0"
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
    lines = [f"{kind} | {strategy}", "Dec 22–24 rule-based forward test", f"Position ID {p['id']}"]
    if kind == "ENTRY":
        lines.extend(
            (
                f"Reference entry ask {p['entry_ask']:.2f}",
                f"Reference premium SL {p['premium_stop']:.2f}. Set your actual SL 12 points below your buy fill.",
                f"Underlying protective stop {p['stop']:g}",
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
    message["Subject"] = f"[V2 Forward Test] {kind} | {strategy}"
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
    version: str = "nifty-v2-reference"
    fresh: int = 60
    oi_min_seconds: int = 150
    oi_max_seconds: int = 210
    atr3: int = 10
    atr10: int = 6
    ref3: int = 20
    ref10: int = 12
    ref_min: int = 5
    zone_scale: float = 0.5
    zone_min: float = 10
    zone_max: float = 20
    buffer_scale: float = 0.15
    buffer_min: float = 2
    open_minutes: int = 21
    open_atr: float = 1
    body_ratio: float = 0.6
    strong_body_atr: float = 0.5
    wick_ratio: float = 0.25
    efficiency_max: float = 0.35
    overlap_min: float = 0.55
    range_z_max: float = 1
    compress3: float = 0.8
    compress10: float = 0.9
    double_min: int = 3
    double_max: int = 30
    pullback_bars: int = 5
    failed_bars: int = 3
    trigger_minutes: int = 6
    extension_atr: float = 0.75
    extension_target: float = 0.4
    oi_pairs: int = 5
    oi_lots: int = 10
    oi_median: float = 0.1
    oi_clip: float = 10
    oi_change: float = 1.8
    breadth: float = 0.6
    dominance: float = 0.15
    spread_max: float = 3
    spread_fraction: float = 0.025
    delta_min: float = 0.45
    delta_max: float = 0.95
    stop_min: float = 0.5
    stop_max: float = 2
    noise_multiple: float = 1.5
    rr1: float = 1.25
    rr2: float = 1.8
    horizon_max: int = 45
    trail_step: float = 0.25
    trail_distance: float = 0.5
    progress: float = 0.25
    residual_risk: float = 0.2
    quiet_minutes: int = 12
    expiry_minutes: int = 9
    fallback_decay: float = 0.02
    iv_shock: float = 1
    horizons: tuple = (6, 15, 30, 45)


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


FORWARD_TEST_DATES = frozenset(date(2026, 12, day) for day in (22, 23, 24))
FORWARD_TEST_RISK = {
    "basis": "OWNER_APPROVED_FORWARD_TEST",
    "partial": "HALF_MANUAL",
    "premium_stop_points": 12,
    "fees": 0,
    "entry_slip": 0,
    "exit_slip": 0,
}


def forward_test_active(config, snapshot):
    day = snapshot["open"].date()
    return (
        config.forward_test
        and config.mode in ("live", "replay")
        and day in FORWARD_TEST_DATES
        and snapshot["now"].date() == snapshot["dispatch"].date() == day
    )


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


def true_ranges(bars):
    previous = None
    for bar in bars:
        yield (
            bar.high - bar.low
            if previous is None or previous.start.date() != bar.start.date()
            else max(bar.high - bar.low, abs(bar.high - previous.close), abs(bar.low - previous.close))
        )
        previous = bar


def atr_series(bars, length):
    tr = list(true_ranges(bars))
    return [
        (bar.start, sum(tr[max(0, i + 1 - length) : i + 1]) / min(i + 1, length), i + 1 < length)
        for i, bar in enumerate(bars)
        if i >= 2
    ]


def overlap(a, b):
    width = min(a.high - a.low, b.high - b.low)
    if not width:
        return float(a.high == a.low == b.high == b.low)
    return max(0, min(a.high, b.high) - max(a.low, b.low)) / width


def metrics(three, ten, warmup, at, rules):
    values = {}
    for width, bars, length, limit in ((3, three, rules.atr3, rules.ref3), (10, ten, rules.atr10, rules.ref10)):
        # The oldest reference needs its own ATR window plus the prior
        # close for TR. Earlier bars cannot affect the current metric.
        tail = (warmup.get(width, []) + bars)[-(length + limit + 3) :]
        series = atr_series(tail, length)
        if not series:
            continue
        _, level, sparse = series[-1]
        past = [value for t, value, _ in series if t + width * MINUTE < at][-limit:]
        ref = median(past) if len(past) >= rules.ref_min else None
        values.update(
            {
                f"a{width}": level,
                f"ref{width}": ref,
                f"sparse{width}": sparse,
                f"ratio{width}": level / ref if ref else None,
                f"basis{width}": "prior_session" if not bars else "intraday_with_warmup",
            }
        )
    # A10 is supplementary. A3 can use actual prior-session warmup.
    a = max(values["a3"], 1) if "a3" in values else None
    values.update(a=a)
    if a is None:
        return values
    values.update(
        w=min(rules.zone_max, max(rules.zone_min, rules.zone_scale * a)),
        b=max(rules.buffer_min, rules.buffer_scale * a),
    )
    values["d"] = max(values["w"], 0.5 * a)
    recent = three[-7:]
    if len(recent) == 7 and recent[-1].start - recent[0].start == 18 * MINUTE:
        moves = [b.close - a.close for a, b in pairwise(recent)]
        total = sum(abs(move) for move in moves)
        values.update(
            er=abs(sum(moves)) / total if total else 0,
            o=sum(overlap(a, b) for a, b in pairwise(recent[1:])) / 5,
            z=sum(moves) / a,
        )
    r3, r10 = values.get("ratio3"), values.get("ratio10")
    values["compression"] = (
        None if r3 is None or r10 is None else r3 <= rules.compress3 and r10 <= rules.compress10
    )
    return values


def extreme(bar, side):
    return bar.high if side == 1 else bar.low


def impulse(bar, side, ratio):
    width = bar.high - bar.low
    return width > 0 and side * (bar.close - bar.open) >= ratio * width


def accepted(one, three, edge, side, a, buffer, rules):
    level = edge + side * buffer
    if (
        len(one) >= 2
        and one[-1].start - one[-2].start == MINUTE
        and all(side * (b.close - level) > 0 for b in one[-2:])
    ):
        return True
    return bool(
        three
        and one
        and three[-1].start + 2 * MINUTE == one[-1].start
        and side * (three[-1].close - level) > 0
        and side * (one[-1].close - level) > 0
        and side * (three[-1].close - three[-1].open) >= rules.strong_body_atr * a
        and impulse(three[-1], side, rules.body_ratio)
    )


def pivot_events(bars, width):
    if len(bars) < 3:
        return []
    left, mid, right = bars[-3:]
    if right.start - left.start != 2 * width * MINUTE:
        return []
    return [
        {
            "side": side,
            "level": extreme(mid, side),
            "origin": iso(mid.start),
            "known": iso(right.start + width * MINUTE),
            "width": width,
            "bar": mid.serialize(),
        }
        for side in (1, -1)
        if side * (extreme(mid, side) - extreme(left, side)) > 0
        and side * (extreme(mid, side) - extreme(right, side)) >= 0
    ]


def alternate(swings, pivot):
    if swings and swings[-1]["side"] == pivot["side"]:
        if pivot["side"] * (pivot["level"] - swings[-1]["level"]) > 0:
            swings[-1] = pivot
    else:
        swings.append(pivot)
    del swings[:-24]


def zone_add(state, level, role, width, source, origin, known, provisional=False, test=None):
    key = fingerprint(state["session"], source, role, origin, level)[:24]
    zone = {
        "id": key,
        "version": 1,
        "level": level,
        "role": role,
        "w": width,
        "sources": [[source, level, origin]],
        "known": known,
        "provisional": provisional,
        "tests": [test] if test else [],
        "retired_ids": [],
        "failures": [],
        "touches": [],
    }
    matches = [
        z
        for z in state["zones"]
        if z["role"] == role
        and role
        and not z.get("broken")
        and z["provisional"] == provisional
        and abs(z["level"] - level) <= z["w"] + width
    ]
    if not matches:
        state["zones"].append(zone)
        return zone
    oldest = matches[0]
    for other in [*matches[1:], zone]:
        oldest["sources"].extend(other["sources"])
        oldest["retired_ids"].extend([other["id"], *other["retired_ids"]])
        oldest["tests"].extend(other["tests"])
        oldest["touches"].extend(other["touches"])
        oldest["w"] = max(oldest["w"], other["w"])
        if other is not zone:
            state["zones"].remove(other)
    oldest["version"] += 1
    oldest["level"] = sum(part[1] for part in oldest["sources"]) / len(oldest["sources"])
    oldest["updated"] = known
    oldest["tests"].sort(key=lambda t: t["at"])
    return oldest


def defense(bar, level, w, side, rules):
    length = bar.high - bar.low
    if not length or bar.low > level + w or bar.high < level - w or side * (bar.close - level) < 0:
        return False
    if side * (bar.open - level) < -w:
        return False
    wick = min(bar.open, bar.close) - bar.low if side == 1 else bar.high - max(bar.open, bar.close)
    return wick >= max(2, rules.wick_ratio * length) or (
        impulse(bar, side, rules.body_ratio) and side * (bar.close - extreme(bar, -side)) >= 0.75 * length
    )


def test_event(bar, known, side):
    return {
        "at": iso(bar.start),
        "known": known,
        "extreme": extreme(bar, -side),
        "trigger": extreme(bar, side),
        "bar": bar.serialize(),
    }


def bars_between(bars, earlier, later):
    return [b for b in bars if earlier < iso(b.start) < later]


def independent_test(first, second, between, z, side, m, r):
    separation = timestamp(second["at"]) - timestamp(first["at"])
    return (
        r.double_min * MINUTE <= separation <= r.double_max * MINUTE
        and abs(second["extreme"] - first["extreme"]) <= 2 * z["w"]
        and any(side * (b.close - z["level"]) >= m["d"] for b in between)
    )


def track_zones(state, one, three, m, r, at):
    bar = one[-1]
    known = iso(at)
    for z in list(state["zones"]):
        role = z["role"]
        if role == 0:
            if not (bar.low <= z["level"] + z["w"] and bar.high >= z["level"] - z["w"]):
                continue
            z["role"] = role = 1 if bar.open >= z["level"] else -1
            z["version"] += 1
        if z.get("broken"):
            if z.get("retested") or z["broken"] >= known:
                continue
            if defense(bar, z["level"], z["w"], -role, r):
                z["retested"] = known
                fresh = zone_add(
                    state,
                    z["level"],
                    -role,
                    z["w"],
                    "role_reversal",
                    z["id"],
                    known,
                    test=test_event(bar, known, -role),
                )
                fresh["role_reversal_at"] = known
            continue
        edge = z["level"] - role * z["w"]
        if accepted(one, three, edge, -role, m["a"], m["b"], r):
            z["broken"] = known
            z["version"] += 1
            continue
        if role * (bar.close - edge) < -m["b"]:
            z.setdefault("attempt", test_event(bar, known, -role))
        elif "attempt" in z:
            attempt = z.pop("attempt")
            if abs(timestamp(attempt["known"]) - at) <= r.failed_bars * MINUTE:
                displacement = three[-1].close - three[-2].open if len(three) >= 2 else 0
                impulse_side = (1 if displacement > 0 else -1) if abs(displacement) >= m["a"] else 0
                z["failures"].append(
                    {
                        **attempt,
                        "returned": known,
                        "retest": None,
                        "prior": state["p"] or impulse_side or state.get("opening", 0),
                    }
                )
        touches = z["touches"]
        if (
            bar.low <= z["level"] + z["w"]
            and bar.high >= z["level"] - z["w"]
            and role * (bar.close - edge) >= 0
        ):
            between = bars_between(one, touches[-1], iso(bar.start)) if touches else []
            if (
                not touches
                or any(role * (b.close - z["level"]) >= m["d"] for b in between)
                or sum(b.low > z["level"] + z["w"] or b.high < z["level"] - z["w"] for b in between) >= 2
            ):
                touches.append(iso(bar.start))
        if defense(bar, z["level"], z["w"], role, r):
            event = test_event(bar, known, role)
            if not z["tests"]:
                z["tests"].append(event)
            elif z["tests"][-1]["at"] < event["at"]:
                first = z["tests"][-1]
                between = bars_between(one, first["at"], event["at"])
                if independent_test(first, event, between, z, role, m, r):
                    z["tests"].append(event)
                    if z["provisional"]:
                        z.update(provisional=False, version=z["version"] + 1, promoted=known)
                elif timestamp(event["at"]) - timestamp(first["at"]) > r.double_max * MINUTE:
                    z["tests"].append(event)
            for attempt in z["failures"]:
                between = bars_between(one, attempt["at"], event["at"])
                if (
                    not attempt["retest"]
                    and attempt["returned"] < known
                    and between
                    and at - timestamp(attempt["returned"]) <= r.double_max * MINUTE
                    and any(role * (b.close - z["level"]) >= m["d"] for b in between)
                ):
                    attempt["retest"] = event
    active = [z for z in state["zones"] if not z.get("broken")]
    by_role = {role: [z for z in active if z["role"] == role] for role in (-1, 1)}
    for z in active:
        z["conflict"] = any(
            abs(other["level"] - z["level"]) <= other["w"] + z["w"] for other in by_role.get(-z["role"], ())
        )


def trend_update(state, one, three, m, r, at, opens):
    p = state["p"]
    at_three = bool(three and three[-1].start + INTERVAL == at)
    if p and at_three and len(one) >= 2:
        limit = state["protection"] - p * m["b"]
        if p * (three[-1].close - limit) < 0 and all(p * (b.close - limit) < 0 for b in one[-2:]):
            state.update(
                reversal={"p": p, "at": iso(at), "level": state["protection"], "trend_id": state["trend_id"]},
                p=0,
                protection=None,
            )
            state["protection_events"].append({"at": iso(at), "kind": "INVALIDATED", "side": p, "level": limit})
            return
    if len(three) >= 2 and at - opens < r.open_minutes * MINUTE:
        first, second = three[:2]
        displacement = second.close - first.open
        side = 1 if displacement > 0 else -1
        if side * (first.close - first.open) > 0 and side * displacement >= r.open_atr * m["a"]:
            state["opening"] = side
            if (
                not p
                and not state.get("reversal")
                and at == second.start + INTERVAL
                and side * (second.close - extreme(first, side)) > m["b"]
                and side * (second.close - second.open) > 0
            ):
                new_trend(
                    state,
                    side,
                    side * min(side * extreme(b, -side) for b in (first, second)),
                    iso(at),
                    "opening",
                )
                return
    swings = state["pivots"]["3"]
    for side in (1, -1):
        if p and side != p:
            continue
        highs = [event for event in swings if event["side"] == side][-2:]
        lows = [event for event in swings if event["side"] == -side][-2:]
        if len(highs) < 2 or len(lows) < 2:
            continue
        if (
            side * (highs[-1]["level"] - highs[0]["level"]) < m["b"]
            or side * (lows[-1]["level"] - lows[0]["level"]) < m["b"]
        ):
            continue
        low = lows[-1]
        swing = next((item for item in reversed(highs) if item["origin"] < low["origin"]), None)
        if not swing or not accepted(one, three, swing["level"], side, m["a"], m["b"], r):
            continue
        if not p or side * (low["level"] - state["protection"]) > 0:
            new_trend(state, side, low["level"], iso(at), low["origin"])
        return
    if p:
        for z in state["zones"]:
            retest_at = z.get("role_reversal_at")
            if not retest_at or retest_at >= iso(at) or z["role"] != p or z.get("broken"):
                continue
            last = next((test for test in z["tests"] if test["known"] == retest_at), None)
            if (
                last
                and p * (last["extreme"] - state["protection"]) > 0
                and accepted(one, three, last["trigger"], p, m["a"], m["b"], r)
            ):
                new_trend(state, p, last["extreme"], iso(at), last["at"])
                break


def new_trend(state, side, level, known, origin):
    if state["p"] != side:
        state["trend_id"] = fingerprint(state["session"], side, known, origin)[:24]
    state.update(p=side, protection=level)
    state["protection_events"].append(
        {"at": known, "kind": "PROTECTED", "side": side, "level": level, "origin": origin}
    )


def track_range(state, one, three, m, rules, at):
    box = state.get("box")
    three_boundary = bool(three and three[-1].start + INTERVAL == at)
    bar = one[-1]
    if box:
        for side, name in ((1, "high"), (-1, "low")):
            edge = box[name]
            if accepted(one, three, edge, side, m["a"], box["b"], rules):
                if box.get("qualified"):
                    state["broken_box"] = {**box, "break_side": side, "broken": iso(at)}
                state["box"] = box = None
                break
            excursion = side * (extreme(bar, side) - edge) > box["b"]
            inside = box["low"] <= bar.close <= box["high"]
            if excursion:
                box.setdefault("attempt", [side, iso(at)])
            if "attempt" in box and inside:
                attempt_side, when = box.pop("attempt")
                last = box["failures"][-1] if box["failures"] else None
                if at - timestamp(when) <= MINUTE and (
                    not last
                    or any(
                        last[0] * ((box["high"] if last[0] == 1 else box["low"]) - b.close) >= m["d"]
                        and iso(b.start) >= last[1]
                        for b in one
                    )
                ):
                    box["failures"].append([attempt_side, iso(at)])
            elif "attempt" in box and at - timestamp(box["attempt"][1]) > MINUTE:
                box.pop("attempt")
    if not three_boundary:
        return
    if box and not box["qualified"] and at - timestamp(box["known"]) >= 18 * MINUTE:
        state["box"] = box = None
    if box is None and len(three) >= 5:
        sample = three[-5:]
        lo, hi = min(b.low for b in sample), max(b.high for b in sample)
        state["box"] = {
            "id": fingerprint(state["session"], iso(at), lo, hi)[:24],
            "known": iso(at),
            "low": lo,
            "high": hi,
            "b": m["b"],
            "qualified": False,
            "failures": [],
        }
    if box and range_shape(box, bar.close, m, rules):
        wait = 2 if state.get("broken_box") else 1
        if at - timestamp(box["known"]) >= wait * INTERVAL and (
            m["compression"] is True or len(box["failures"]) >= 2
        ):
            box["qualified"] = True


def range_shape(box, close, m, r):
    return bool(
        box
        and "er" in m
        and m["er"] <= r.efficiency_max
        and m["o"] >= r.overlap_min
        and abs(m["z"]) <= r.range_z_max
        and box["low"] - box["b"] <= close <= box["high"] + box["b"]
    )


def classify_regime(state, close, m, r):
    if state.get("gap") or close is None:
        return "INSUFFICIENT_DATA"
    pending = state.get("pending")
    if pending and pending.get("confirmed"):
        return "CONFIRMED_BULLISH_REVERSAL" if pending["side"] == 1 else "CONFIRMED_BEARISH_REVERSAL"
    if pending:
        return "PENDING_BULLISH_REVERSAL" if pending["side"] == 1 else "PENDING_BEARISH_REVERSAL"
    box = state.get("box")
    if box and range_shape(box, close, m, r):
        return "SIDEWAYS" if box["qualified"] else "MIXED"
    if state["p"]:
        return "CONTINUOUS_BULLISH" if state["p"] == 1 else "CONTINUOUS_BEARISH"
    return "MIXED" if state.get("reversal") or "er" in m else "OPENING_DISCOVERY"


def zone_obstacles(state, side):
    return [
        {"low": z["level"] - z["w"], "high": z["level"] + z["w"], "id": z["id"], "basis": "PRICE"}
        for z in state["zones"]
        if not z.get("broken") and not z["provisional"] and z["role"] in (-side, 0)
    ]


def save_setup(
    state,
    pattern,
    side,
    anchors,
    level,
    adverse,
    at,
    m,
    r,
    *,
    zone=None,
    neckline=None,
    origin=None,
    history=(),
):
    key = fingerprint(state["session"], pattern, side, zone and zone["id"], anchors, state["trend_id"])[:24]
    if key in state["setups"]:
        return
    history = [bar for bar in history if bar.start + MINUTE <= at]
    impulse_range = max([level, adverse, *[b.high for b in history]]) - min(
        [level, adverse, *[b.low for b in history]]
    )
    swings = [p for p in state["pivots"].get("1", []) if p["known"] <= iso(at) and p["origin"] < anchors[0]]
    pullback = None
    for i in range(len(swings) - 1, 0, -1):
        top, base = swings[i], swings[i - 1]
        if top["side"] == side and base["side"] == -side:
            prior_impulse = side * (top["level"] - base["level"])
            if prior_impulse > 0:
                pullback = max(0, side * (top["level"] - adverse)) / prior_impulse
            break
    obstacles = zone_obstacles(state, side)
    if neckline is not None:
        obstacles.append({"low": neckline, "high": neckline, "id": key + "-neckline", "basis": "NECKLINE"})
    if state["p"] == -side:
        protected = state["protection"]
        obstacles.append(
            {"low": protected, "high": protected, "id": state["trend_id"], "basis": "OPPOSING_PROTECTION"}
        )
    if (box := state.get("box")) and box["qualified"] and pattern != "S6":
        edge = box["high"] if side == 1 else box["low"]
        obstacles.append({"low": edge, "high": edge, "id": box["id"], "basis": "RANGE"})
    state["setups"][key] = {
        "id": key,
        "pattern": pattern,
        "side": side,
        "status": "FORMING",
        "level": level,
        "anchor": adverse,
        "formed": iso(at),
        "origin": origin or anchors[-1],
        "episode": fingerprint(state["session"], side, pattern, anchors, zone and zone["id"])[:24],
        "anchors": anchors,
        "trend_id": state["trend_id"],
        "a": m["a"],
        "b": m["b"],
        "height": impulse_range,
        "pullback": pullback,
        "zone": copy.deepcopy(zone),
        "neckline": neckline,
        "obstacles": obstacles,
    }


def discover_setups(state, one, three, m, r, at, opens, pathway):
    """Discover structural hypotheses anew for either pathway, then evaluate its own trigger."""
    available = iso(at)
    last = one[-1]
    prev = one[:-1]
    pending = state.get("pending")
    close_before = prev[-1].close if prev else last.open
    if pending and (
        at - timestamp(pending["known"]) > r.double_max * MINUTE
        or state["p"] == -pending["side"]
        and accepted(one, three, pending["level"], state["p"], m["a"], m["b"], r)
        and state["p"] * (last.close - pending["level"]) >= m["d"]
    ):
        state.pop("pending")
        pending = None
    if pending and not pending["confirmed"]:
        side = pending["side"]
        setup = state["setups"].get(pending["setup"])
        if (
            setup
            and state["p"] != -side
            and state.get("reversal", {}).get("p") == -side
            and accepted(one, three, pending["level"], side, m["a"], setup["b"], r)
        ):
            pending["confirmed"] = True
            pending["confirmed_at"] = available
            if not state["p"]:
                new_trend(state, side, setup["anchor"], available, setup["origin"])
    for side in (1, -1):
        p = state["p"]
        if (
            pathway == "confirmed"
            and len(three) == 2
            and state.get("opening") == side
            and p == side
            and at - opens < r.open_minutes * MINUTE
        ):
            opening_edge = extreme(three[0], side)
            adverse = side * min(side * extreme(b, -side) for b in three)
            save_setup(
                state,
                "S1",
                side,
                [iso(opens), iso(three[1].start)],
                opening_edge,
                adverse,
                at,
                m,
                r,
                neckline=opening_edge,
                history=one[-6:],
            )
        pivots = state["pivots"]["1"]
        favorable = next((x for x in reversed(pivots) if x["side"] == side and x["known"] < available), None)
        base = next(
            (
                x
                for x in reversed(pivots)
                if x["side"] == -side
                and x["known"] < available
                and (not favorable or x["origin"] < favorable["origin"])
            ),
            None,
        )
        if base and favorable and at - timestamp(base["known"]) <= r.double_max * MINUTE and len(prev) >= 3:
            adverse = side * min(side * base["level"], *(side * extreme(b, -side) for b in prev[-3:]))
            base_bar = parse_bars([base["bar"]], at)[0]
            defended = defense(base_bar, base["level"], m["w"], side, r)
            opening = at - opens < r.open_minutes * MINUTE and len(three) >= 2 and state.get("opening") == side
            if defended and opening:
                opening_edge = extreme(three[0], side)
                save_setup(
                    state,
                    "S1",
                    side,
                    [base["origin"], favorable["origin"]],
                    favorable["level"],
                    adverse,
                    at,
                    m,
                    r,
                    neckline=opening_edge,
                    history=prev[-3:],
                )
            if defended and p == side and not (state.get("box") or {}).get("qualified"):
                broad = next(
                    (
                        x["level"]
                        for x in reversed(state["pivots"]["3"])
                        if x["side"] == side and x["origin"] < base["origin"]
                    ),
                    favorable["level"],
                )
                save_setup(
                    state,
                    "S2",
                    side,
                    [base["origin"], favorable["origin"]],
                    favorable["level"],
                    adverse,
                    at,
                    m,
                    r,
                    neckline=broad,
                    history=prev[-3:],
                )
        if pathway == "confirmed" and p == side and not (state.get("box") or {}).get("qualified"):
            swings = state["pivots"].get("3", [])
            swing = next((item for item in reversed(swings) if item["side"] == side), None)
            defended = next((item for item in reversed(swings) if item["side"] == -side), None)
            if (
                swing
                and defended
                and swing["origin"] < defended["origin"]
                and defended["known"] < available
                and accepted(one, three, swing["level"], side, m["a"], m["b"], r)
            ):
                save_setup(
                    state,
                    "S2",
                    side,
                    [swing["origin"], defended["origin"]],
                    swing["level"],
                    defended["level"],
                    at,
                    m,
                    r,
                    neckline=swing["level"],
                    history=one[-6:],
                )
        for z in state["zones"]:
            if z["role"] != side:
                continue
            tests = [item for item in z["tests"] if item["known"] <= available]
            if tests:
                latest = tests[-1]
                if (
                    not z.get("broken")
                    and p == side
                    and not z["provisional"]
                    and at - timestamp(latest["at"]) <= (r.pullback_bars + 1) * MINUTE
                ):
                    save_setup(
                        state,
                        "S3",
                        side,
                        [latest["at"]],
                        latest["trigger"],
                        latest["extreme"],
                        timestamp(latest["known"]),
                        m,
                        r,
                        zone=z,
                        history=prev[-3:],
                    )
                if len(tests) >= 2:
                    first, second = tests[-2:]
                    between = bars_between(one, first["at"], second["at"])
                    opening_exhaustion = (
                        len(three) >= 2 and side * (three[-1].close - three[-2].open) <= -m["a"]
                    )
                    opposing = (
                        p == -side
                        or state.get("reversal", {}).get("p") == -side
                        or (not p and (state.get("opening", 0) == -side or opening_exhaustion))
                    )
                    if (
                        not z.get("broken")
                        and opposing
                        and between
                        and at - timestamp(second["known"]) <= r.double_max * MINUTE
                        and independent_test(first, second, between, z, side, m, r)
                    ):
                        neckline = side * max(side * extreme(b, side) for b in between)
                        adverse = side * min(side * first["extreme"], side * second["extreme"])
                        save_setup(
                            state,
                            "S4",
                            side,
                            [first["at"], second["at"]],
                            second["trigger"],
                            adverse,
                            timestamp(second["known"]),
                            m,
                            r,
                            zone=z,
                            neckline=neckline,
                            history=between,
                        )
            for failure in z["failures"]:
                retest = failure["retest"]
                if (
                    not retest
                    or failure["prior"] != -side
                    or at - timestamp(retest["known"]) > r.double_max * MINUTE
                ):
                    continue
                between = bars_between(one, failure["at"], retest["at"])
                neckline = side * max([side * retest["trigger"], *[side * extreme(b, side) for b in between]])
                adverse = side * min(side * failure["extreme"], side * retest["extreme"])
                save_setup(
                    state,
                    "S5",
                    side,
                    [failure["at"], retest["at"]],
                    retest["trigger"],
                    adverse,
                    timestamp(retest["known"]),
                    m,
                    r,
                    zone=z,
                    neckline=neckline,
                    history=between,
                )
        broken = state.get("broken_box")
        box = state.get("box")
        if broken and at - timestamp(broken["broken"]) <= r.trigger_minutes * MINUTE:
            box = broken
        if box and box["qualified"] and p != -side and len(prev) >= 3:
            edge = box["high"] if side == 1 else box["low"]
            recent = prev[-3:]
            local = max(b.high for b in recent) - min(b.low for b in recent)
            if abs(close_before - edge) <= m["w"] and local <= m["a"]:
                adverse = side * min(side * extreme(b, -side) for b in recent)
                save_setup(state, "S6", side, [box["known"]], edge, adverse, at, m, r, history=recent)

    for setup in state["setups"].values():
        if setup["status"] not in {"FORMING", "ARMED"}:
            continue
        age = at - timestamp(setup["formed"])
        pattern, side = setup["pattern"], setup["side"]
        max_age = r.pullback_bars if pattern == "S3" else r.double_max
        if (
            age > max_age * MINUTE
            or setup.get("trigger_at")
            and at - timestamp(setup["trigger_at"]) > r.trigger_minutes * MINUTE
        ):
            transition(setup, "EXPIRED")
            continue
        if side * (last.close - setup["anchor"]) < -setup["b"] or (
            setup.get("trigger_at") and side * (last.close - setup["level"]) <= 0
        ):
            transition(setup, "INVALIDATED")
            continue
        if pattern in ("S1", "S2", "S3", "S6") and state["p"] == -side:
            transition(setup, "INVALIDATED")
            continue
        if pattern in ("S3", "S4", "S5") and age <= timedelta(0):
            continue
        broad = setup["neckline"] if setup["neckline"] is not None else setup["level"]
        broader = accepted(one, three, broad, side, m["a"], setup["b"], r)
        micro = (
            side * (last.close - setup["level"]) > setup["b"]
            and side * (close_before - setup["level"]) <= setup["b"]
        )
        if pattern in ("S1", "S2", "S6"):
            micro = micro and impulse(last, side, r.body_ratio)
        if pattern in ("S4", "S5") and (broader or micro):
            existing = state.get("pending")
            confirmation = bool(broader and state["p"] != -side and state.get("reversal", {}).get("p") == -side)
            if not existing or existing["setup"] != setup["id"] or confirmation:
                state["pending"] = {
                    "side": side,
                    "known": available,
                    "setup": setup["id"],
                    "level": broad,
                    "confirmed": confirmation,
                }
            if confirmation and not state["p"]:
                new_trend(state, side, setup["anchor"], available, setup["origin"])
        if pattern == "S4":
            micro = micro or broader
        if setup.get("trigger_at"):
            continue
        if pathway == "confirmed":
            if pattern == "S3":
                crossing = [
                    item
                    for item in setup["obstacles"]
                    if side * (setup["level"] - side * min(side * item["low"], side * item["high"])) >= 0
                    and side * (setup["anchor"] - side * min(side * item["low"], side * item["high"])) < 0
                ]
                passed = micro and all(
                    accepted(
                        one, three, side * max(side * z["low"], side * z["high"]), side, m["a"], setup["b"], r
                    )
                    for z in crossing
                )
            elif pattern in ("S4", "S5"):
                passed = broader and state["p"] != -side
            else:
                passed = broader and (pattern != "S1" or state.get("opening") == side and state["p"] == side)
        else:
            passed = micro
        if passed:
            if range_shape(state.get("box"), last.close, m, r) and pattern not in ("S4", "S5", "S6"):
                continue
            setup.update(
                trigger_at=available,
                trigger_spot=last.close,
                trigger_level=(broad if pathway == "confirmed" else setup["level"]),
                structural_confirmation=broader,
            )
            if broader:
                setup["obstacles"] = [
                    z
                    for z in setup["obstacles"]
                    if side * (last.close - side * max(side * z["low"], side * z["high"])) <= setup["b"]
                ]


def update_price_state(snapshot, previous, rules, pathway):
    opens, cutoff = snapshot["open"], snapshot["scan"]
    session = iso(opens)
    state = (
        copy.deepcopy(previous)
        if previous and previous["session"] == session
        else {
            "session": session,
            "cursor": session,
            "p": 0,
            "protection": None,
            "trend_id": None,
            "pivots": {"1": [], "3": [], "10": []},
            "zones": [],
            "setups": {},
            "protection_events": [],
        }
    )
    if state.get("provider") not in (None, snapshot.get("source")) and timestamp(state["cursor"]) > opens:
        state["gap"] = {"at": state["cursor"], "reason": "PRICE_SOURCE_SWITCH"}
        state["regime"] = "INSUFFICIENT_DATA"
        return state
    state["provider"] = snapshot.get("source")
    indexed = {b.start: b for b in snapshot["bars"]}
    cursor = timestamp(state["cursor"])
    expected = [opens + i * MINUTE for i in range(int((cutoff - opens) / MINUTE))]
    if snapshot["price_issue"] or any(t not in indexed for t in expected if t < cursor):
        state["gap"] = {"at": state["cursor"], "reason": "INCOMPLETE_SPOT_PREFIX"}
        state["regime"] = "INSUFFICIENT_DATA"
        return state
    state.pop("gap", None)
    one = [indexed[t] for t in expected if t < cursor]
    three, ten = aggregate(one, opens, 3), aggregate(one, opens, 10)
    for t in expected[len(one) :]:
        if t not in indexed:
            state["gap"] = {"at": iso(t), "reason": "MISSING_SPOT_MINUTE"}
            break
        one.append(indexed[t])
        at = t + MINUTE
        for width, bars in ((3, three), (10, ten)):
            if (at - opens) % (width * MINUTE) == timedelta(0):
                bars.extend(aggregate(one[-width:], opens, width))
        m = metrics(three, ten, snapshot["warmup"], at, rules)
        state["cursor"] = iso(at)
        if m["a"] is None:
            continue
        if not state.get("seeded") and three:
            mapping = snapshot.get("opening_map") or {}
            prior = mapping.get("prior")
            if prior:
                for role, index in ((-1, 2), (1, 3), (0, 4)):
                    value = optional(prior[index], minimum=0.01)
                    if value is not None:
                        zone_add(state, value, role, m["w"], "prior_session", prior[0], iso(opens))
            if three:
                for role in (-1, 1):
                    zone_add(
                        state,
                        extreme(three[0], -role),
                        role,
                        m["w"],
                        "opening_range",
                        iso(opens),
                        iso(opens + INTERVAL),
                    )
                state["seeded"] = True
        for width, bars in ((1, one), (3, three), (10, ten)):
            if not bars or bars[-1].start + width * MINUTE != at:
                continue
            for pivot in pivot_events(bars, width):
                alternate(state["pivots"][str(width)], pivot)
                if width != 1:
                    zone_add(
                        state,
                        pivot["level"],
                        -pivot["side"],
                        m["w"],
                        f"pivot_{width}",
                        pivot["origin"],
                        pivot["known"],
                    )
                elif defense(bars[-2], pivot["level"], m["w"], -pivot["side"], rules):
                    zone_add(
                        state,
                        pivot["level"],
                        -pivot["side"],
                        m["w"],
                        "pivot_1",
                        pivot["origin"],
                        pivot["known"],
                        True,
                        test_event(bars[-2], pivot["known"], -pivot["side"]),
                    )
        track_zones(state, one, three, m, rules, at)
        trend_update(state, one, three, m, rules, at, opens)
        track_range(state, one, three, m, rules, at)
        discover_setups(state, one, three, m, rules, at, opens, pathway)
        if three and three[-1].start + INTERVAL == at:
            state.setdefault("regimes", {})[iso(at)] = classify_regime(state, one[-1].close, m, rules)
        state["last_metrics"] = m
    m = metrics(three, ten, snapshot["warmup"], cutoff, rules)
    state["metrics"] = m
    fifteen = aggregate(one, opens, 15)
    state["context_15m"] = fifteen[-1].serialize() if fifteen else None
    state["regime"] = classify_regime(state, one[-1].close if one else None, m, rules)
    return state


# Contract evidence, risk and the frozen forecast interface.


def fresh_read(raw, key, slot, at, rules):
    return read_quote(raw, key, max(slot, at - timedelta(seconds=rules.fresh)), at)


def midpoint(option):
    return (option.bid + option.ask) / 2 if option.bid and option.ask and option.ask >= option.bid else None


def raw_oi(now, before):
    return None if before is None or before <= 0 or now is None else 100 * (now - before) / before


def record_rows(record):
    return {
        row["instrument_key"]: row
        for item in record["rows"]
        for row in [dict(zip(record["columns"], item, strict=True)) if isinstance(item, list) else item]
    }


def capture_time(record):
    return timestamp(record.get("event_at") or record["received_at"])


def window_for(grid, spot):
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    i = grid.index(nearest(grid, spot))
    return grid[max(0, i - 3) : i + 4]


def strike_candidates(grid, spot, side):
    if not grid:
        return []
    index = grid.index(nearest(grid, spot))
    indexes = [index - side, index - 2 * side]
    return [grid[i] for i in indexes] if all(0 <= i < len(grid) for i in indexes) else []


def adjacent(new, old, opens, r):
    return (
        new.source == old.source
        and new.expiry == old.expiry
        and new.at.date() == old.at.date() == opens.date()
        and slot_at(opens, new.at) - slot_at(opens, old.at) == INTERVAL
        and r.oi_min_seconds <= (new.at - old.at).total_seconds() <= r.oi_max_seconds
    )


def quote_basis(now, prior, new_row, old_row, new_at, old_at, rules):
    m0, m1 = midpoint(prior), midpoint(now)
    if m0 is not None and m1 is not None:
        return m1 - m0, m0, "MID"
    if now.last is None or prior.last is None:
        return None, None, None
    try:
        times = [timestamp(row["market_at"]) for row in (new_row, old_row)]
    except INPUT_ERRORS:
        return None, None, None
    if all(0 <= (cap - at).total_seconds() <= rules.fresh for cap, at in zip((new_at, old_at), times)):
        return now.last - prior.last, prior.last, "LTP"
    return None, None, None


def pair_changes(new, old, wing, rows, previous_rows, r):
    pairs = {}
    for strike in wing:
        changes = []
        for leg in LEGS:
            n, o = new.legs.get((strike, leg)), old.legs.get((strike, leg))
            if not n or not o or n.key != o.key or n.lot != o.lot:
                break
            tick = optional(rows[n.key].get("tick_size"), minimum=0.000001)
            if tick is None or not o.oi:
                break
            reference = [option.oi for k in wing if (option := old.legs.get((k, leg))) and option.oi]
            if not reference or o.oi < max(r.oi_lots * o.lot, r.oi_median * median(reference)):
                break
            g = raw_oi(n.oi, o.oi)
            p, base, basis = quote_basis(n, o, rows[n.key], previous_rows[o.key], new.at, old.at, r)
            if g is None or p is None:
                break
            movement = 0 if abs(p) + 1e-10 < tick else 1 if p > 0 else -1
            classification = (
                (
                    "LONG_BUILDUP"
                    if p > 0 and g > 0
                    else "COVERING"
                    if p > 0 and g < 0
                    else "WRITING"
                    if p < 0 and g > 0
                    else "LIQUIDATION"
                    if p < 0 and g < 0
                    else "UNCHANGED"
                )
                if movement
                else "UNCHANGED"
            )
            changes.append(
                {
                    "key": n.key,
                    "leg": leg,
                    "g": g,
                    "change": p,
                    "direction": movement,
                    "previous": base,
                    "basis": basis,
                    "tick": tick,
                    "classification": classification,
                    "oi": n.oi,
                    "previous_oi": o.oi,
                }
            )
        if len(changes) == 2:
            pairs[strike] = changes
    return pairs


def directional_oi(pairs, wing, spot, side, threshold):
    scores, relevant, new_participation = {}, 0, 0
    relevant_keys = set(sorted(wing, key=lambda k: (abs(k - spot), k))[:5])
    for strike, changes in pairs.items():
        contributions = [
            side * (1 if leg["leg"] == "CE" else -1) * leg["direction"] * min(abs(leg["g"]), threshold.oi_clip)
            for leg in changes
        ]
        qualified = any(
            c > 0 and abs(leg["g"]) >= threshold.oi_change for c, leg in zip(contributions, changes)
        )
        scores[strike] = {
            "f": sum(contributions) / 2,
            "qualified": qualified,
            "legs": changes,
            "contributions": contributions,
        }
        relevant += int(qualified and strike in relevant_keys)
        new_participation += int(strike in relevant_keys and any(
            contribution > 0 and leg["g"] >= threshold.oi_change
            for contribution, leg in zip(contributions, changes)
        ))
    values = [row["f"] for row in scores.values()]
    breadth = sum(v > 0 for v in values) / len(values) if values else 0
    center = median(values) if values else 0
    return {
        "f": center,
        "breadth": breadth,
        "relevant": relevant,
        "new_participation": new_participation,
        "scores": scores,
        "passes": center > 0 and breadth >= threshold.breadth and relevant >= 2,
    }


def oi_levels(chain, wing, rules):
    calls = [
        chain.legs[k, "CE"].oi for k in wing if (k, "CE") in chain.legs and chain.legs[k, "CE"].oi is not None
    ]
    puts = [
        chain.legs[k, "PE"].oi for k in wing if (k, "PE") in chain.legs and chain.legs[k, "PE"].oi is not None
    ]
    result = []
    if not calls or not puts:
        return result
    for k in wing:
        if (k, "CE") not in chain.legs or (k, "PE") not in chain.legs:
            continue
        c, p = chain.legs[k, "CE"].oi, chain.legs[k, "PE"].oi
        if c is None or p is None or c + p == 0:
            continue
        d = (p - c) / (p + c)
        role = (
            1
            if d >= rules.dominance and p >= median(puts)
            else -1
            if d <= -rules.dominance and c >= median(calls)
            else 0
        )
        if role:
            result.append(
                {
                    "id": fingerprint(chain.source, chain.expiry, k, role)[:24],
                    "low": k,
                    "high": k,
                    "basis": "OI",
                    "role": role,
                    "dominance": d,
                }
            )
    return result


def calculate_oi_evidence(snapshot, captures, spot, rules):
    raw = snapshot.get("chain")
    at, slot, opens = snapshot["now"], snapshot["scan"], snapshot["open"]
    empty = {}
    if not raw or raw.get("source") != snapshot.get("source"):
        return empty, "MISSING_CURRENT_CHAIN"
    new = Chain.read(raw)
    observed = capture_time(raw)
    if new.expiry < opens.date().isoformat() or not raw.get("request_ok", True) or raw.get("cached"):
        return empty, "INELIGIBLE_OR_CACHED_CHAIN"
    if (
        not slot <= new.at <= at
        or (at - new.at).total_seconds() > rules.fresh
        or not slot <= observed <= new.at
        or (at - observed).total_seconds() > rules.fresh
    ):
        return empty, "STALE_CURRENT_CHAIN"
    current = Chain(observed, new.source, new.expiry, new.legs)
    past = []
    route = raw.get("oi_basis", "OPTION_CHAIN")
    incompatible = False
    for rec in captures:
        old = Chain.read(rec)
        prior = Chain(capture_time(rec), old.source, old.expiry, old.legs)
        if adjacent(current, prior, opens, rules) and not rec.get("cached") and rec.get("request_ok", True):
            if rec.get("oi_basis", "OPTION_CHAIN") == route:
                past.append((rec, prior))
            else:
                incompatible = True
    if len(past) != 1:
        if not past and incompatible:
            return empty, "MISSING_PREVIOUS_COMPARABLE_CHAIN"
        return empty, "MISSING_PREVIOUS_CHAIN" if not past else "AMBIGUOUS_PREVIOUS_CHAIN"
    old_raw, old = past[0]
    grid = sorted(set(snapshot.get("listed_grid") or new.grid))
    wing = window_for(grid, spot)
    if not wing:
        return empty, "INCOMPLETE_SEVEN_STRIKE_CHAIN"
    rows = record_rows(raw)
    old_rows = record_rows(old_raw)
    pairs = pair_changes(current, old, wing, rows, old_rows, rules)
    atm = nearest(grid, spot)
    levels = oi_levels(current, wing, rules)
    a = snapshot.get("price_scale")
    if a:
        w = min(rules.zone_max, max(rules.zone_min, rules.zone_scale * a))
        buffer = max(rules.buffer_min, rules.buffer_scale * a)
        minutes = snapshot["bars"]
        threes = aggregate(minutes, snapshot["open"], 3)
        for level in levels:
            strike, role = level["low"], level["role"]
            changes = pairs.get(strike, ())
            aligned = any(
                change["direction"] == role * (1 if change["leg"] == "CE" else -1)
                and ((change["leg"] == "PE") == (role == 1)) == (change["g"] > 0)
                for change in changes
                if change["g"] != 0
            )
            level["defended"] = bool(
                aligned
                and minutes
                and any(defense(bar, strike, w, role, rules) for bar in minutes[-3:])
                and not accepted(minutes, threes, strike - role * w, -role, a, buffer, rules)
            )
    trend = {side: directional_oi(pairs, wing, spot, side, rules) for side in (1, -1)}
    prior_pair = next(
        (
            (rec, chain)
            for rec in captures
            for chain in [Chain.read(rec)]
            if not rec.get("cached")
            and rec.get("request_ok", True)
            and rec.get("oi_basis", "OPTION_CHAIN") == route
            and adjacent(old, Chain(capture_time(rec), chain.source, chain.expiry, chain.legs), opens, rules)
        ),
        None,
    )
    for side, data in trend.items():
        data["acceleration"] = None
        data["migration"] = None
        data["barrier_missing"] = True
        if prior_pair:
            oldest_raw, oldest = prior_pair
            prior_spot = optional(old_raw.get("spot_value"), minimum=0.01)
            prior_wing = window_for(grid, prior_spot) if prior_spot else []
            common = sorted(set(wing) & set(prior_wing))
            previous_pairs = pair_changes(old, oldest, common, old_rows, record_rows(oldest_raw), rules)
            shared = set(previous_pairs) & set(pairs)
            if len(shared) >= rules.oi_pairs:
                new_score = directional_oi({k: pairs[k] for k in shared}, common, spot, side, rules)
                old_score = directional_oi({k: previous_pairs[k] for k in shared}, common, spot, side, rules)
                data["acceleration"] = new_score["f"] - old_score["f"]
            new_front = [
                z["low"]
                for z in oi_levels(current, common, rules)
                if z["role"] == -side and side * (z["low"] - spot) > 0
            ]
            old_front = [
                z["low"]
                for z in oi_levels(old, common, rules)
                if z["role"] == -side and side * (z["low"] - prior_spot) > 0
            ]
            if new_front and old_front:
                data["migration"] = side * (
                    side * min(side * k for k in new_front) - side * min(side * k for k in old_front)
                )
                data["barrier_missing"] = False
    historical_residuals = {}
    if prior_pair and old_raw.get("spot_value") is not None and prior_pair[0].get("spot_value") is not None:
        oldest_record, oldest_chain = prior_pair
        for identity, current_option in old.legs.items():
            prior_option = oldest_chain.legs.get(identity)
            if prior_option and prior_option.key == current_option.key:
                result = option_residual(
                    oldest_record["spot_value"],
                    old_raw["spot_value"],
                    midpoint(prior_option),
                    midpoint(current_option),
                    prior_option.delta,
                    prior_option.gamma,
                )
                if result is not None:
                    historical_residuals[current_option.key] = result
    context = {
        "prior_spot": old_raw.get("spot_value"),
        "prior_residuals": historical_residuals,
        "grid": grid,
        "wing": wing,
        "atm": atm,
        "new": current,
        "old": old,
        "levels": levels,
        "trend": trend,
        "rows": rows,
        "old_rows": old_rows,
        "pair_count": len(pairs),
        "time_basis": raw.get("time_basis", "legacy_receipt"),
        "observed_at": iso(observed),
    }
    return context, None if len(pairs) >= rules.oi_pairs and atm in pairs else "INSUFFICIENT_OI_PAIRS"


def qualify_contract(oi, strike, side, spot, quotes, at, slot, risk, r):
    manual = risk.get("partial") == "HALF_MANUAL"
    leg = "CE" if side == 1 else "PE"
    option = oi["new"].legs.get((strike, leg))
    pair = oi["trend"][side]["scores"].get(strike)
    if not option or not pair or not pair["qualified"] or pair["f"] <= 0 or side * (spot - strike) <= 0:
        return None, "NO_MATCHED_ITM_PARTICIPATION"
    own = next(g for g in pair["legs"] if g["leg"] == leg)
    if own["direction"] != 1:
        return None, "OWN_PREMIUM_NOT_RISING"
    raw = quotes.get(option.key)
    bid, ask = (fresh_read(raw, k, slot, at, r) for k in ("bid", "ask"))
    if not bid or not ask or ask.price < bid.price:
        return None, "INVALID_OR_STALE_QUOTE"
    spread = ask.price - bid.price
    if spread > min(r.spread_max, r.spread_fraction * ask.price) + 1e-10:
        return None, "WIDE_SPREAD"
    if (
        own["basis"] == "MID"
        and bid.price <= own["previous"]
        or own["basis"] == "LTP"
        and bid.price + 1e-10 < own["previous"] + own["tick"]
    ):
        return None, "BID_DOES_NOT_CONFIRM"
    minimum_depth = option.lot if manual else risk["lots"] * option.lot
    if (
        option.volume is None
        or option.volume < option.lot
        or any(
            raw.get(k) is not None and (optional(raw[k], minimum=0) or 0) < minimum_depth
            for k in ("bid_size", "ask_size")
        )
    ):
        return None, "INSUFFICIENT_LIQUIDITY"
    if (
        option.delta is None
        or not r.delta_min <= side * option.delta <= r.delta_max
        or option.gamma is None
        or option.gamma < 0
        or option.iv is None
        or option.iv <= 0
    ):
        return None, "INVALID_GREEKS"
    metadata = oi["rows"][option.key]
    observed = timestamp(oi["observed_at"])
    greek_time_basis = "PROVIDER_TIMESTAMP"
    try:
        greek_time = timestamp(metadata["greeks_at"])
    except INPUT_ERRORS:
        if not manual or oi["new"].source != "UPSTOX" or metadata.get("greeks_at") is not None:
            return None, "GREEK_TIMESTAMP_UNVERIFIED"
        if metadata.get("greeks_received_at"):
            greek_time = timestamp(metadata["greeks_received_at"])
            greek_time_basis = "UPSTOX_GREEKS_RECEIPT"
        else:
            greek_time, greek_time_basis = observed, "UPSTOX_CHAIN_RECEIPT"
    if (
        not max(slot, at - timedelta(seconds=r.fresh)) <= greek_time <= at
        or (max(bid.at, observed, greek_time) - min(bid.at, observed, greek_time)).total_seconds() > r.fresh
    ):
        return None, "STALE_OR_SKEWED_GREEKS"
    return {
        "key": option.key,
        "strike": strike,
        "leg": leg,
        "lot": option.lot,
        "units": None if manual else minimum_depth,
        "bid": bid.price,
        "ask": ask.price,
        "time": iso(bid.at),
        "spread": spread,
        "delta": option.delta,
        "gamma": option.gamma,
        "iv": option.iv,
        "greek_time_basis": greek_time_basis,
        "theta_per_minute": optional(metadata.get("theta_per_minute")),
        "vega_per_pp": optional(metadata.get("vega_per_pp"), minimum=0),
        "volume": option.volume,
        "tick": own["tick"],
        "f": pair["f"],
        "prior_mid": own["previous"] if own["basis"] == "MID" else None,
        "mid_change": (bid.price + ask.price) / 2 - own["previous"] if own["basis"] == "MID" else None,
        "premium_response": bid.price - own["previous"],
        "oi": pair["legs"],
        "expiry": oi["new"].expiry,
        "source": oi["new"].source,
    }, None


def safe_risk(risk):
    if not isinstance(risk, dict):
        return None
    try:
        normalized = {
            name: number(risk[name], minimum=0)
            for name in ("fees", "entry_slip", "exit_slip", "max_loss", "max_daily")
        }
        lots = number(risk["lots"], minimum=1)
        policy = risk["partial"]
        if (
            not lots.is_integer()
            or not normalized["max_loss"]
            or not normalized["max_daily"]
            or not isinstance(risk["basis"], str)
            or not risk["basis"]
        ):
            return None
        if not (lots >= 2 and policy == "HALF_LOTS" or lots == 1 and policy in ("HOLD_TO_T2", "EXIT_AT_T1")):
            return None
        return {**normalized, "lots": int(lots), "partial": policy, "basis": risk["basis"]}
    except INPUT_ERRORS:
        return None


def stress(contract, minutes, r):
    mid = (contract["ask"] + contract["bid"]) / 2
    theta = contract.get("theta_per_minute")
    vega = contract.get("vega_per_pp")
    decay = (
        abs(theta) * minutes
        if theta is not None
        else max(contract["tick"], r.fallback_decay * mid) * minutes / 15
    )
    iv = vega * r.iv_shock if vega is not None else r.fallback_decay * mid
    return decay, iv


def floor_tick(value, tick):
    from decimal import ROUND_FLOOR, Decimal

    unit = Decimal(str(tick))
    return float((Decimal(str(value)) / unit).to_integral_value(rounding=ROUND_FLOOR) * unit)


def premium_stop_reference(premium, points):
    from decimal import Decimal

    return float(Decimal(str(premium)) - Decimal(str(points)))


def projected_bid(contract, displacement, minutes, risk, rules):
    decay, iv = stress(contract, minutes, rules)
    return max(0, contract["bid"] + abs(contract["delta"]) * displacement - decay - iv - risk["exit_slip"])


def horizon_for(distance, a):
    return max(3, 3 * math.ceil(distance / a))


def structure_stop(setup, entry, close3, r):
    side, a, b, anchor = (setup[k] for k in ("side", "a", "b", "anchor"))
    stop = anchor - side * b
    zone = setup.get("zone")
    boundary = zone["level"] - side * (zone["w"] + b) if zone else anchor
    reason = "ANCHOR_STOP"
    if close3 is not None and (
        side * (close3 - stop) >= 0
        and side * (close3 - anchor) <= 0
        and side * (entry - close3) >= r.stop_min * a
        and side * (close3 - boundary) <= 0
    ):
        stop, reason = close3, "COMPLETED_3M_REFERENCE"
    return stop, reason


def target_geometry(setup, live, current_price, r):
    side, b = setup["side"], setup["b"]
    origin = setup["trigger_level"]
    frozen = setup.get("objectives")
    obstacles = [*setup["obstacles"], *live]
    merged = []
    for lo, hi, identity in sorted(
        (min(side * z["low"], side * z["high"]), max(side * z["low"], side * z["high"]), z["id"])
        for z in obstacles
    ):
        if hi < side * origin - b:
            continue
        if merged and lo <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], hi)
            merged[-1][2].append(identity)
        else:
            merged.append([lo, hi, [identity]])
    if any(lo <= side * origin + b and hi >= side * origin - b for lo, hi, _ in merged):
        return None, "UNACCEPTED_TRIGGER_OBSTACLE"
    projected = [(lo, ids, "BARRIER") for lo, _, ids in merged]
    if frozen:
        projected.extend((side * item["price"] + b, item["ids"], item["basis"]) for item in frozen)
    elif len(projected) < 2:
        for mult in (1, 2):
            level = side * origin + mult * setup["height"]
            if not any(lo - b < level < hi + b for lo, hi, _ in merged):
                projected.append((level, [], "MEASURED"))
    targets = []
    for distance, ids, basis in sorted(projected, key=lambda item: (item[0], item[2] != "BARRIER")):
        price = side * (distance - b)
        if targets and side * (price - targets[-1]["price"]) < b:
            continue
        if side * (price - current_price) <= 0:
            return None, "NEAREST_TARGET_ALREADY_TRAVERSED"
        targets.append({"price": price, "basis": basis, "ids": ids})
    if len(targets) < 2:
        return None, "INSUFFICIENT_TARGETS"
    return targets[:2], None


def option_noise(option_minutes, contract, at):
    closed = [b for b in option_minutes if b.start + MINUTE <= at and b.volume > 0][-5:]
    entire = (
        len(closed) == 5
        and closed[-1].start - closed[0].start == 4 * MINUTE
        and at - closed[-1].start <= 6 * MINUTE
    )
    return (median(true_ranges(closed)), "CANDLES") if entire else (2 * contract["spread"], "SPREAD_FALLBACK")


def build_risk_plan(
    setup,
    targets,
    entry,
    close3,
    contract,
    risk,
    remaining_budget,
    minutes_left,
    option_minutes,
    at,
    r,
    forecast_times=None,
):
    side, a = setup["side"], setup["a"]
    stop, stop_basis = structure_stop(setup, entry, close3, r)
    stop_distance = side * (entry - stop)
    if not r.stop_min * a <= stop_distance <= r.stop_max * a:
        return None, "STRUCTURAL_STOP_DISTANCE"
    distances = [side * (item["price"] - entry) for item in targets]
    times = [horizon_for(d, a) for d in distances]
    if forecast_times:
        times = [max(t, ft) for t, ft in zip(times, forecast_times, strict=True)]
    if not 0 < distances[0] < distances[1] or max(times) > min(minutes_left, r.horizon_max):
        return None, "TARGET_NOT_FEASIBLE"
    estimated_entry = contract["ask"] + risk["entry_slip"]
    bids = [projected_bid(contract, d, h, risk, r) for d, h in zip(distances, times)]
    rewards = [bid - estimated_entry - risk["fees"] for bid in bids]
    model_loss = estimated_entry - projected_bid(contract, -stop_distance, 3, risk, r)
    noise, noise_basis = option_noise(option_minutes, contract, at)
    min_premium_distance = max(
        model_loss, r.noise_multiple * noise, 2 * contract["spread"], 2 * contract["tick"]
    )
    manual_stop = risk.get("premium_stop_points")
    premium_stop = (
        premium_stop_reference(estimated_entry, manual_stop)
        if manual_stop is not None
        else floor_tick(estimated_entry - min_premium_distance, contract["tick"])
    )
    loss = max(model_loss, estimated_entry - premium_stop + risk["exit_slip"]) + risk["fees"]
    total = loss * contract["units"] if contract["units"] is not None else None
    audit = {
        "entry": estimated_entry,
        "stop": stop,
        "stop_basis": stop_basis,
        "premium_stop": premium_stop,
        "stop_distance": stop_distance,
        "targets": targets,
        "times": times,
        "distances": distances,
        "bid_targets": bids,
        "rewards": rewards,
        "risk": loss,
        "model_loss": model_loss,
        "total_risk": total,
        "total_exposure": (estimated_entry + risk["fees"]) * contract["units"]
        if contract["units"] is not None
        else None,
        "noise": noise,
        "noise_basis": noise_basis,
        "rr": [x / loss for x in rewards],
        "stop_stress": list(stress(contract, 3, r)),
        "target_stress": [list(stress(contract, h, r)) for h in times],
    }
    if premium_stop <= 0 or premium_stop >= contract["bid"]:
        return audit, "PREMIUM_STOP_INVALID"
    if manual_stop is not None and min_premium_distance > manual_stop + 1e-10:
        return audit, "REQUIRED_PREMIUM_STOP_EXCEEDS_12_POINTS"
    if total is not None and total > min(risk["max_loss"], remaining_budget):
        return audit, "RISK_BUDGET_EXCEEDED"
    if rewards[0] < r.rr1 * loss or rewards[1] < r.rr2 * loss or rewards[1] <= rewards[0]:
        return audit, "PREMIUM_REWARD_RISK"
    return audit, None


REGIMES = (
    "OPENING_DISCOVERY",
    "CONTINUOUS_BULLISH",
    "CONTINUOUS_BEARISH",
    "PENDING_BULLISH_REVERSAL",
    "PENDING_BEARISH_REVERSAL",
    "CONFIRMED_BULLISH_REVERSAL",
    "CONFIRMED_BEARISH_REVERSAL",
    "SIDEWAYS",
    "MIXED",
    "INSUFFICIENT_DATA",
)
NUMERIC_FEATURES = (
    "m1",
    "m3",
    "m6",
    "acceleration",
    "body1",
    "loc1",
    "range1",
    "body3",
    "loc3",
    "range3",
    "er",
    "overlap",
    "z",
    "ratio3",
    "ratio10",
    "compression_release",
    "support",
    "resistance",
    "trigger_distance",
    "barrier_distance",
    "base_progress",
    "pullback",
    "defense_count",
    "defense_separation",
    "defense_wick",
    "defense_body",
    "test_improvement",
    "test_progress",
    "accepted",
    "failed_attempts",
    "range_percentile",
    "opening",
    "alignment",
    "age",
    "expiry_minutes",
    "cutoff_minutes",
    "chain_f",
    "breadth",
    "candidate_f",
    "relevant",
    "ce_g",
    "pe_g",
    "oi_acceleration",
    "barrier_migration",
    "barrier_missing",
    "dominance",
    "zone_oi_support",
    "spread",
    "delta",
    "gamma",
    "iv",
    "iv_change",
    "theta_stress",
    "volume",
    "mid_change",
    "bid_vs_prior",
    "residual",
    "residual_acceleration",
    "d1",
    "d2",
    "dsl",
    "planned_r",
    "rr1",
    "rr2",
    "remaining",
    "stress",
    "costs",
    "session_elapsed",
    "session_remaining",
)
FEATURE_SCHEMA = "opportunity-v2.0.0"
FEATURE_ORDER = (
    NUMERIC_FEATURES
    + tuple(f"{name}_missing" for name in NUMERIC_FEATURES)
    + tuple(f"setup_S{i}" for i in range(1, 7))
    + tuple(f"regime_{name}" for name in REGIMES)
)
FULL_TIER = "timestamped_level1_chain_and_candles"
INSTRUMENT_SCHEMA = "nifty-listed-contract-v2"
MODEL = None
LIVE_RISK = None
RELEASE_APPROVAL = None


def price_pressure(snapshot, setup, m):
    one = {b.start + MINUTE: b for b in snapshot["bars"]}
    at, a, s = snapshot["scan"], m["a"], setup["side"]
    if not a or at not in one:
        return {name: None for name in ("m1", "m3", "m6", "acceleration")}
    last = one[at].close
    prices = {lag: one.get(at - lag * MINUTE) for lag in (1, 3, 6)}
    returns = {f"m{lag}": s * (last - bar.close) / a if bar else None for lag, bar in prices.items()}
    returns["acceleration"] = 2 * returns["m3"] - returns["m6"] if prices[3] and prices[6] else None
    return returns


def extract_features(snapshot, price, setup, spot, oi, contract, plan, risk, r):
    m = price["metrics"]
    a, s = m["a"], setup["side"]
    direction = oi["trend"][s]
    at, opens = snapshot["scan"], snapshot["open"]
    one = snapshot["bars"]
    three = aggregate(one, opens, 3)
    f = price_pressure(snapshot, setup, m)
    for width, bars in ((1, one), (3, three)):
        if bars:
            bar = bars[-1]
            length = bar.high - bar.low
            f.update(
                {
                    f"body{width}": s * (bar.close - bar.open) / length if length else 0,
                    f"loc{width}": s * (bar.close - (bar.high + bar.low) / 2) / length if length else 0,
                    f"range{width}": length / a,
                }
            )
    f.update(er=m.get("er"), overlap=m.get("o"), z=m.get("z"), ratio3=m.get("ratio3"), ratio10=m.get("ratio10"))
    last_m = snapshot.get("previous_metrics") or {}
    if m.get("ratio3") is not None and last_m.get("ratio3") is not None:
        f["compression_release"] = m["ratio3"] - last_m["ratio3"]
    for name, role in (("support", 1), ("resistance", -1)):
        levels = [
            abs(spot - z["level"]) / a for z in price["zones"] if not z.get("broken") and z["role"] == role
        ]
        f[name] = min(levels) if levels else None
    zone = setup.get("zone") or {}
    tests = zone.get("tests", [])[-2:]
    if tests:
        bar = parse_bars([tests[-1]["bar"]], at + MINUTE)[0]
        length = bar.high - bar.low
        f.update(
            defense_wick=(min(bar.open, bar.close) - bar.low if s == 1 else bar.high - max(bar.open, bar.close))
            / length,
            defense_body=s * (bar.close - bar.open) / length,
            test_progress=s * (spot - tests[-1]["trigger"]) / a,
        )
    if len(tests) == 2:
        f.update(
            defense_separation=(timestamp(tests[-1]["at"]) - timestamp(tests[0]["at"])) / MINUTE,
            test_improvement=s * (tests[-1]["extreme"] - tests[0]["extreme"]) / a,
        )
    box = price.get("box")
    if box and box["high"] > box["low"]:
        f["range_percentile"] = (spot - box["low"]) / (box["high"] - box["low"])
    target = plan["targets"][0]["price"]
    initial = s * (target - setup["trigger_level"])
    legs = {item["leg"]: item for item in contract["oi"]}
    previous = oi["old"].legs.get((contract["strike"], contract["leg"]))
    current_mid = (contract["bid"] + contract["ask"]) / 2
    prior_spot = oi.get("prior_spot")
    current_residual = option_residual(
        prior_spot,
        spot,
        contract.get("prior_mid"),
        current_mid,
        previous.delta if previous else None,
        previous.gamma if previous else None,
    )
    previous_residual = oi.get("prior_residuals", {}).get(contract["key"])
    decay, iv = stress(contract, 15, r)
    expiry = date.fromisoformat(contract["expiry"])
    cutoff = snapshot["exit"]
    f.update(
        trigger_distance=s * (spot - setup["trigger_level"]) / a,
        barrier_distance=s * (target - spot) / a,
        base_progress=s * (spot - setup["anchor"]) / a,
        pullback=setup.get("pullback"),
        defense_count=len(tests),
        accepted=int(setup.get("structural_confirmation", False)),
        failed_attempts=len(zone.get("failures", [])),
        opening=price.get("opening", 0) * s,
        alignment=price["p"] * s,
        age=(at - timestamp(setup["formed"])) / MINUTE,
        expiry_minutes=(instant(expiry, 15, 30) - at) / MINUTE,
        cutoff_minutes=(snapshot["entry_end"] - at) / MINUTE,
        chain_f=direction["f"],
        breadth=direction["breadth"],
        candidate_f=contract["f"],
        relevant=direction["relevant"],
        ce_g=legs["CE"]["g"],
        pe_g=legs["PE"]["g"],
        oi_acceleration=direction["acceleration"],
        barrier_migration=direction["migration"] / a if direction["migration"] is not None else None,
        barrier_missing=int(direction["barrier_missing"]),
        dominance=next((z["dominance"] * s for z in oi["levels"] if z["low"] == contract["strike"]), None),
        zone_oi_support=next(
            (z["dominance"] * s for z in oi["levels"] if zone and abs(z["low"] - zone["level"]) <= zone["w"]),
            None,
        ),
        spread=contract["spread"] / contract["ask"],
        delta=abs(contract["delta"]),
        gamma=contract["gamma"],
        iv=contract["iv"],
        iv_change=(contract["iv"] - previous.iv) if previous and previous.iv else None,
        theta_stress=decay / current_mid,
        volume=contract["volume"],
        mid_change=contract["mid_change"],
        bid_vs_prior=contract["bid"] - contract["prior_mid"] if contract["prior_mid"] is not None else None,
        residual=current_residual,
        residual_acceleration=(current_residual - previous_residual)
        if current_residual is not None and previous_residual is not None
        else None,
        d1=plan["distances"][0] / a,
        d2=plan["distances"][1] / a,
        dsl=plan["stop_distance"] / a,
        planned_r=plan["risk"],
        rr1=plan["rr"][0],
        rr2=plan["rr"][1],
        remaining=s * (target - spot) / initial if initial > 0 else None,
        stress=decay + iv,
        costs=risk["entry_slip"] + risk["exit_slip"] + risk["fees"] + contract["spread"],
        session_elapsed=(at - opens) / MINUTE,
        session_remaining=(cutoff - at) / MINUTE,
    )
    f.update({f"setup_S{i}": int(setup["pattern"] == f"S{i}") for i in range(1, 7)})
    f.update({f"regime_{name}": int(price["regime"] == name) for name in REGIMES})
    return {name: f.get(name) for name in (*NUMERIC_FEATURES, *FEATURE_ORDER[len(NUMERIC_FEATURES) * 2 :])}


def option_residual(previous_spot, spot, previous_mid, mid, delta, gamma):
    if any(value is None for value in (previous_spot, spot, previous_mid, mid, delta, gamma)):
        return None
    change = spot - previous_spot
    return mid - previous_mid - delta * change - 0.5 * gamma * change * change


def feature_vector(features, transform):
    answer, missing = [], []
    for name in NUMERIC_FEATURES:
        value = features.get(name)
        lo, hi, mean, sd = (number(x) for x in transform[name])
        if hi < lo or sd < 0:
            raise ValueError("INVALID_FEATURE_TRANSFORM")
        missing.append(float(value is None))
        answer.append(0 if value is None or not sd else (min(hi, max(lo, number(value))) - mean) / sd)
    return answer + missing + [number(features[name]) for name in FEATURE_ORDER[len(NUMERIC_FEATURES) * 2 :]]


def linear(head, x):
    return number(head["intercept"]) + sum(number(w) * v for w, v in zip(head["weights"], x, strict=True))


def logistic(score):
    return 1 / (1 + math.exp(-max(-700, min(700, score))))


def calibrated(p, spec):
    p = max(1e-12, min(1 - 1e-12, p))
    slope, intercept = spec
    return logistic(number(slope, minimum=0) * math.log(p / (1 - p)) + number(intercept))


def model_scope(model, snapshot, config, provider, expiry):
    if not model:
        return "MODEL_UNAVAILABLE"
    if model["hash"] != fingerprint({k: v for k, v in model.items() if k != "hash"}):
        return "MODEL_HASH_MISMATCH"
    if (
        model["schema"] != FEATURE_SCHEMA
        or model["feature_order"] != list(FEATURE_ORDER)
        or model["tier"] != FULL_TIER
        or snapshot.get("tier") != FULL_TIER
        or model["instrument_schema"] != INSTRUMENT_SCHEMA
        or model["rule_hash"] != fingerprint(vars(config.rules))
        or model["risk_hash"] != fingerprint(config.risk)
    ):
        return "MODEL_SCHEMA_OR_TIER"
    now = snapshot["now"]
    if not timestamp(model["valid_from"]) <= now <= timestamp(model["valid_until"]):
        return "MODEL_OUTSIDE_VALIDITY"
    if provider not in model["providers"] or expiry not in model["expiries"]:
        return "MODEL_OUTSIDE_INSTRUMENT_SCOPE"
    provenance = model["provenance"]
    blocks = [provenance[name] for name in ("training", "validation", "holdout")]
    if (
        not model["validated"]
        or any(
            len(provenance[k]) != 64 or any(c not in "0123456789abcdef" for c in provenance[k])
            for k in ("data_hash", "report_hash")
        )
        or any(
            len(days) < minimum
            or days != sorted(set(days))
            or any(date.fromisoformat(day).isoformat() != day for day in days)
            for days, minimum in zip(blocks, (36, 12, 12), strict=True)
        )
        or max(blocks[0]) >= min(blocks[1])
        or max(blocks[1]) >= min(blocks[2])
        or date.fromisoformat(max(blocks[2])) >= timestamp(model["valid_from"]).date()
        or provenance["modeled_trades"] < 30
        or not provenance["passed_gates"]
    ):
        return "MODEL_PROVENANCE_UNVALIDATED"
    return None


def predict_heads(model, features, horizons):
    """Evaluate immutable numerical heads. Live callers apply model scope first."""
    x = feature_vector(features, model["transform"])
    forecasts = []
    prior1 = prior2 = prior_exec1 = prior_exec2 = 0
    for h in horizons:
        heads = model["heads"][str(h)]
        scores = [linear(head, x) for head in heads["classes"]]
        if len(scores) != 5:
            raise ValueError("MODEL_INVALID_CLASSES")
        weights = [math.exp(k - max(scores)) for k in scores]
        p1, p2 = (weights[0] + weights[1]) / sum(weights), weights[0] / sum(weights)
        p1 = max(prior1, calibrated(p1, heads["p1_cal"]))
        p2 = min(p1, max(prior2, calibrated(p2, heads["p2_cal"])))
        e1 = max(prior_exec1, calibrated(logistic(linear(heads["exec1"], x)), heads["exec1_cal"]))
        e2 = min(e1, max(prior_exec2, calibrated(logistic(linear(heads["exec2"], x)), heads["exec2_cal"])))
        stall = calibrated(logistic(linear(heads["stall"], x)), heads["stall_cal"])
        bounds = [number(v) for v in heads["r_range"]]
        if len(bounds) != 2 or bounds[0] > bounds[1]:
            raise ValueError("MODEL_INVALID_PAYOFF_RANGE")
        payoff = max(bounds[0], min(bounds[1], linear(heads["payoff"], x)))
        forecasts.append(
            {
                "h": h,
                "p1": p1,
                "p2": p2,
                "exec1": e1,
                "exec2": e2,
                "stall": stall,
                "net_r": payoff,
                "t1_mass": p1 - prior1,
                "t2_mass": p2 - prior2,
            }
        )
        prior1, prior2, prior_exec1, prior_exec2 = p1, p2, e1, e2
    return forecasts


def forecast_opportunity(model, features, snapshot, config, provider, expiry):
    try:
        reason = model_scope(model, snapshot, config, provider, expiry)
        if reason:
            return None, reason
        return predict_heads(model, features, config.rules.horizons), None
    except INPUT_ERRORS:
        return None, "MODEL_MALFORMED"


def forecast_horizon(forecasts, model, left, feasible, r):
    thresholds = model["thresholds"]
    p1, p2, stall, payoff = (number(thresholds[k]) for k in ("p1", "p2", "stall", "net_r"))
    if (
        p1 not in (0.5, 0.6, 0.7)
        or p2 not in (0.25, 0.35, 0.45)
        or stall not in (0.25, 0.35)
        or payoff not in (0, 0.1)
    ):
        return None
    for f in forecasts:
        h = f["h"]
        if (
            not max(feasible) <= h <= left
            or f["p1"] < p1
            or f["p2"] < p2
            or f["stall"] > stall
            or f["net_r"] < payoff
            or f["net_r"] <= 0
        ):
            continue
        available = [row for row in forecasts if row["h"] <= h]
        times = [math.ceil(sum(row["h"] * row[f"t{i}_mass"] for row in available) / f[f"p{i}"]) for i in (1, 2)]
        return {**f, "conditional_times": times}
    return None


# Position management and pure scan transaction.

OPPORTUNITY_TRANSITIONS = {
    "FORMING": {"ARMED", "EXPIRED", "INVALIDATED"},
    "ARMED": {"TRIGGERED", "EXPIRED", "INVALIDATED"},
    "TRIGGERED": {"MANAGING"},
    "MANAGING": {"CONSUMED"},
    "CONSUMED": set(),
    "EXPIRED": set(),
    "INVALIDATED": set(),
}


def transition(setup, status):
    if status != setup["status"] and status not in OPPORTUNITY_TRANSITIONS[setup["status"]]:
        raise ScannerError("INVALID_OPPORTUNITY_TRANSITION")
    setup["status"] = status


def position_event(state, events, kind, position, now, reason, observed, **details):
    identity = fingerprint(position["id"], kind, iso(observed) if kind == "ADJUST_SL" else None)[:24]
    if identity in position.setdefault("event_ids", []):
        return
    position["event_ids"].append(identity)
    event = {
        "id": identity,
        "kind": kind,
        "reason": reason,
        "created_at": iso(now),
        "detected_at": iso(now),
        "observed_at": iso(observed),
        "position": copy.deepcopy(position),
        "status": "PENDING",
        **details,
    }
    events.append(event)
    if position.get("delivery") == "live" and all(row["id"] != identity for row in state["outbox"]):
        state["outbox"].append(copy.deepcopy(event))


def remaining_economics(position, quote, spot, target, r):
    p, side = position, position["side"]
    if not quote or not p.get("risk_policy"):
        return None
    stop = side * (spot - p["stop"])
    distance = side * (target - spot)
    if min(stop, distance) <= 0:
        return None
    risk = p["risk_policy"]
    current = quote["bid"] - risk["exit_slip"]
    bid = projected_bid(quote, distance, horizon_for(distance, p["a"]), risk, r)
    protective = min(projected_bid(quote, -stop, 3, risk, r), p["premium_stop"] - risk["exit_slip"])
    return {"reward": bid - current, "risk": max(quote["tick"], current - protective)}


def progress_flags(p, at, spot, bid, quote, price, context, r):
    side = p["side"]
    a = p.get("a")
    if a is None or not p.get("risk_policy"):
        return None, {}
    if side * (spot - p.get("progress_spot", p["entry_spot"])) >= r.progress * a:
        p.update(progress_spot=spot, last_progress=iso(at))
    quiet = at - timestamp(p.get("last_progress", p["opened_at"]))
    expiry = date.fromisoformat(p["expiry"])
    next_session = context.get("next_session")
    limit = r.expiry_minutes if expiry.isoformat() in (at.date().isoformat(), next_session) else r.quiet_minutes
    near = p.get("t1_spot", p["entry_spot"])
    target = p["target2"] if p.get("target1_hit") else p["target"]
    progress = max(0, side * (spot - near)) / max(0.01, side * (target - near))
    if horizon_for(side * (target - spot), a) * MINUTE > context["exit"] - at or (
        at - timestamp(p["opened_at"]) >= r.horizon_max * MINUTE and quiet >= limit * MINUTE
    ):
        return "TIME_FEASIBILITY", {"progress": progress}
    if (at - context["open"]) % INTERVAL:
        return None, {}
    regime = price.get("regimes", {}).get(iso(at))
    continuous_slot = p.get("health_at") == iso(at - INTERVAL)
    p["quiet_slots"] = (
        (p.get("quiet_slots", 0) if continuous_slot else 0) + 1 if regime in ("SIDEWAYS", "MIXED") else 0
    )
    net = (
        None
        if bid is None
        else bid - p["risk_policy"]["exit_slip"] - p["entry_estimate"] - p["risk_policy"]["fees"]
    )
    last = p.get("health_quote")
    residuals = []
    deterioration = None
    remaining = remaining_economics(p, quote, spot, target, r)
    if quote:
        mid = (quote["bid"] + quote["ask"]) / 2
        if last and continuous_slot:
            residual = option_residual(last["spot"], spot, last["mid"], mid, last["delta"], last["gamma"])
            if residual is not None:
                residuals = [*last["residuals"], residual][-2:]
            if len(residuals) == 2 and last["net"] is not None and net is not None:
                deterioration = sum(residuals) <= -max(
                    2 * quote["spread"], r.residual_risk * p["unit_risk"]
                ) and (last["net"] - net > quote["spread"])
        p["health_quote"] = {
            "mid": mid,
            "net": net,
            "spot": spot,
            "delta": quote["delta"],
            "gamma": quote["gamma"],
            "residuals": residuals,
        }
    else:
        p.pop("health_quote", None)
    p["health_at"] = iso(at)
    decay = deterioration is True and remaining and remaining["reward"] <= remaining["risk"]
    p["decay_slots"] = (p.get("decay_slots", 0) if continuous_slot else 0) + 1 if decay else 0
    evidence = {
        "progress": progress,
        "minutes_since_progress": quiet / MINUTE,
        "residuals": residuals,
        "net": net,
        "deterioration": deterioration,
        "remaining": remaining,
        "regime": regime,
    }
    if (
        p["quiet_slots"] >= 2
        and quiet >= limit * MINUTE
        and progress < r.progress
        and (net is not None and net <= 0 or deterioration is True)
    ):
        return "NO_PROGRESS", evidence
    return ("DECAY_RISK" if p["decay_slots"] >= 2 else None), evidence


def advance_stop(position, protection, spot, quote, r):
    side, a = position["side"], position.get("a")
    if a is None or not protection:
        return None
    buffer = max(r.buffer_min, r.buffer_scale * a)
    candidate = protection["level"] - side * buffer
    if (
        side * (candidate - position["stop"]) < r.trail_step * a
        or side * (spot - candidate) < r.trail_distance * a
    ):
        return None
    old, old_premium = position["stop"], position["premium_stop"]
    position["stop"] = candidate
    if quote and position.get("risk_policy"):
        risk = position["risk_policy"]
        t, v = stress(quote, 3, r)
        noise = 2 * quote["spread"]
        cushion = max(r.noise_multiple * noise, 2 * quote["spread"], 2 * quote["tick"])
        distance = abs(quote["delta"]) * (side * (spot - candidate))
        premium = quote["bid"] - max(distance + t + v + risk["exit_slip"], cushion)
        if position.get("target1_hit"):
            floor = position["entry_estimate"] + risk["fees"] + risk["exit_slip"]
            if quote["bid"] - floor >= cushion:
                premium = max(premium, floor)
        premium = floor_tick(premium, quote["tick"])
        if old_premium + max(2 * quote["tick"], quote["spread"]) < premium < quote["bid"]:
            position["premium_stop"] = premium
    return {
        "old_stop": old,
        "new_stop": candidate,
        "old_premium_stop": old_premium,
        "new_premium_stop": position["premium_stop"],
        "cause": protection,
    }


def management_quote(raw, at, slot, r):
    bid = fresh_read(raw, "bid", slot, at, r)
    if bid is None:
        return None
    ask = read_quote(raw, "ask", bid.at, bid.at)
    meta = raw.get("contract") or {}
    full = None
    delta, gamma, tick = (
        optional(meta.get("delta")),
        optional(meta.get("gamma"), minimum=0),
        optional(meta.get("tick"), minimum=0.000001),
    )
    try:
        greek_at = timestamp(meta["greeks_at"])
    except INPUT_ERRORS:
        greek_at = None
    if (
        ask
        and ask.price >= bid.price
        and delta is not None
        and gamma is not None
        and tick is not None
        and greek_at is not None
        and max(slot, at - timedelta(seconds=r.fresh)) <= greek_at <= at
    ):
        full = {
            "bid": bid.price,
            "ask": ask.price,
            "spread": ask.price - bid.price,
            "delta": delta,
            "gamma": gamma,
            "iv": optional(meta.get("iv"), minimum=0),
            "greek_time_basis": meta.get("greek_time_basis", "PROVIDER_TIMESTAMP"),
            "tick": tick,
            "theta_per_minute": optional(meta.get("theta_per_minute")),
            "vega_per_pp": optional(meta.get("vega_per_pp"), minimum=0),
        }
    return bid, full


def trial_premium_weakness(snapshot, position, r):
    """Audit premium weakness on adjacent, same-contract paired observations."""
    slot, at = snapshot["scan"], snapshot["now"]
    previous = position.get("weakness_sample")
    cached = position.get("premium_weakness")
    if cached and cached["slot"] == iso(slot) and cached["status"] != "UNAVAILABLE":
        return cached
    unavailable = {"slot": iso(slot), "status": "UNAVAILABLE"}
    tape = snapshot.get("position_tape") or {}
    if (tape.get("source"), tape.get("key"), tape.get("expiry")) != (
        position["provider"],
        position["instrument_key"],
        position["expiry"],
    ):
        position["premium_weakness"] = unavailable
        return unavailable
    quote = management_quote(tape.get("quote"), at, slot, r)
    spot = fresh_read(tape.get("spot_quote"), "last_price", slot, at, r)
    opened = timestamp(position["opened_at"])
    if (
        not quote
        or not quote[1]
        or not spot
        or min(quote[0].at, spot.at) <= opened
        or (abs((quote[0].at - spot.at).total_seconds()) > r.fresh)
    ):
        position["premium_weakness"] = unavailable
        return unavailable
    reading, quote_data = quote
    if not 0 < position["side"] * quote_data["delta"] <= 1:
        position["premium_weakness"] = unavailable
        return unavailable
    sample = {
        "slot": iso(slot),
        "quote_at": iso(reading.at),
        "spot_at": iso(spot.at),
        "spot": spot.price,
        "mid": (quote_data["bid"] + quote_data["ask"]) / 2,
        "bid": reading.price,
        "delta": quote_data["delta"],
        "gamma": quote_data["gamma"],
        "iv": quote_data["iv"],
        "residual": None,
    }
    result = {
        "slot": iso(slot),
        "status": "WARMUP",
        "greek_time_basis": quote_data["greek_time_basis"],
        "after_t1": bool(position.get("target1_hit")),
    }
    if previous and previous["slot"] == iso(slot - INTERVAL):
        residual = option_residual(
            previous["spot"],
            sample["spot"],
            previous["mid"],
            sample["mid"],
            previous["delta"],
            previous["gamma"],
        )
        sample["residual"] = residual
        old_residual = previous.get("residual")
        bid_change = sample["bid"] - previous["bid"]
        threshold = max(2 * quote_data["spread"], r.residual_risk * position["unit_risk"])
        persistent = (
            old_residual is not None
            and old_residual < 0
            and residual < 0
            and (old_residual + residual <= -threshold and bid_change < 0)
        )
        result.update(
            status="PERSISTENT_WEAKNESS" if persistent else "OBSERVED",
            residual=residual,
            prior_residual=old_residual,
            bid_change=bid_change,
            spot_change=sample["spot"] - previous["spot"],
            spread=quote_data["spread"],
            iv_change=sample["iv"] - previous["iv"]
            if sample["iv"] is not None and previous["iv"] is not None
            else None,
        )
    position.update(weakness_sample=sample, premium_weakness=result)
    return result


def manage_position(snapshot, state, price, r, events):
    p = state.get("position")
    if p is None:
        return {"action": "FLAT"}
    if p.get("status") == "EXIT_UNCERTAIN":
        return {"action": "EXIT_UNCERTAIN", "position_id": p["id"]}
    trial = p.get("forward_test") is True
    at, slot, opened = snapshot["now"], snapshot["scan"], timestamp(p["opened_at"])
    side = p["side"]
    sp = snapshot.get("position_tape") or {}
    same_identity = (
        sp.get("source") == p.get("provider")
        and sp.get("key") == p.get("instrument_key")
        and sp.get("expiry") == p.get("expiry")
    )
    opt = (
        {b.start + MINUTE: b for b in snapshot["options"] if b.start >= opened and b.volume > 0}
        if same_identity
        else {}
    )
    spot = {b.start + MINUTE: b for b in snapshot["bars"] if b.start >= opened}
    quote_read = management_quote(sp.get("quote"), at, slot, r) if same_identity else None
    spot_tick = fresh_read(sp.get("spot_quote"), "last_price", slot, at, r) if same_identity else None
    quote, greeks = quote_read if quote_read else (None, None)
    paired_quote = bool(
        quote
        and spot_tick
        and (
            quote.at == spot_tick.at
            or trial
            and spot_tick.at > opened
            and abs((quote.at - spot_tick.at).total_seconds()) <= r.fresh
        )
    )
    replay = p.get("delivery") == "replay"
    cursor = timestamp(p.get("monitored_through", p["opened_at"]))
    first_full = opened.replace(second=0, microsecond=0)
    if first_full < opened:
        first_full += MINUTE
    first = max(first_full + MINUTE, cursor.replace(second=0, microsecond=0) + MINUTE)
    observations = [
        (first + i * MINUTE, spot.get(first + i * MINUTE), opt.get(first + i * MINUTE), None, None, None)
        for i in range(max(0, int((slot - first) / MINUTE) + 1))
        if first + i * MINUTE <= slot
    ]
    if quote and quote.at > opened and quote.at.isoformat() > p.get("last_quote_at", ""):
        observations.append(
            (
                max(quote.at, spot_tick.at) if paired_quote else quote.at,
                None,
                None,
                spot_tick.price if paired_quote else None,
                quote.price,
                greeks,
            )
        )
        if trial and paired_quote and quote.at < spot_tick.at:
            # The bid is actionable evidence of a stop before the spot quote
            # becomes available for a paired target evaluation.
            observations.append((quote.at, None, None, None, quote.price, greeks))
    if (
        spot_tick
        and spot_tick.at > opened
        and spot_tick.at.isoformat() > p.get("last_spot_quote_at", "")
        and (not quote or spot_tick.at != quote.at)
    ):
        observations.append((spot_tick.at, None, None, spot_tick.price, None, None))
    observations.sort(key=lambda row: row[0])
    if at >= snapshot["exit"] or opened.date() != at.date():
        observations.append(
            (
                max(snapshot["exit"], at if opened.date() != at.date() else snapshot["exit"]),
                None,
                None,
                None,
                None,
                None,
            )
        )
        observations.sort(key=lambda row: row[0])
    gap = None
    health = {}
    invalidations = {
        row["at"]: row
        for row in price.get("protection_events", [])
        if row["kind"] == "INVALIDATED" and row["side"] == side
    }
    for t, bar, option_bar, spot_value, bid, modern in observations:
        deadline = t >= snapshot["exit"] or opened.date() != at.date()
        if bid is not None:
            p["last_quote_at"] = iso(quote.at if trial else t)
        if spot_value is not None:
            p["last_spot_quote_at"] = iso(spot_tick.at if trial else t)
        if bar:
            spot_value = bar.close
        underlying_stop = (
            bar is not None
            and side * (extreme(bar, -side) - p["stop"]) <= 0
            or bar is None
            and spot_value is not None
            and side * (spot_value - p["stop"]) <= 0
        )
        premium_stop = (
            option_bar is not None
            and option_bar.low <= p["premium_stop"]
            or bid is not None
            and bid <= p["premium_stop"]
        )
        touched = (
            [
                i
                for i in (1, 2)
                if (
                    side * ((extreme(bar, side) if bar else spot_value) - p["target" if i == 1 else "target2"])
                    >= 0
                )
            ]
            if spot_value is not None
            else []
        )
        if (
            bar is not None
            or option_bar is not None
            or first <= t <= slot
            and not deadline
            and bid is None
            and spot_value is None
        ):
            if bar is None or option_bar is None:
                gap = gap or iso(t)
            elif not gap:
                p["monitored_through"] = iso(t)
        reason = (
            "UNDERLYING_STOP"
            if underlying_stop
            else "PREMIUM_STOP"
            if premium_stop
            else "SESSION_EXIT"
            if deadline
            else None
        )
        if (
            not reason
            and gap is None
            and state.get("daily_loss", 0) >= (p.get("risk_policy") or {}).get("max_daily", math.inf)
        ):
            reason = "DAILY_RISK_LIMIT"
        details = {
            "spot": spot_value,
            "premium": bid,
            "quote_at": iso(quote.at if trial else t) if bid is not None else None,
            "execution": "BID_OBSERVATION" if bid is not None else "UNKNOWN",
            "ambiguity": bool((underlying_stop or premium_stop) and touched),
            "gap_from": gap,
            "structural_touches": touched,
        }
        if premium_stop and bid is None:
            details["execution"] = "POSSIBLE_LTP_TOUCH"
        if reason:
            return terminate_position(snapshot, state, p, events, t, reason, details, replay)
        invalidation = invalidations.get(iso(t))
        if gap and not (trial and bid is not None and spot_value is not None):
            if trial and invalidation:
                return terminate_position(snapshot, state, p, events, t, "PROTECTED_TREND_INVALIDATED", details, replay)
            continue
        if spot_value is None:
            if not trial and (
                bid is not None
                and spot_tick
                and abs((spot_tick.at - t).total_seconds()) <= r.fresh
                and t >= slot
                and p.get("health_at") != iso(slot)
            ):
                reason, health = progress_flags(p, slot, spot_tick.price, bid, modern, price, snapshot, r)
                if reason:
                    return terminate_position(
                        snapshot, state, p, events, t, reason, {**details, "health": health}, replay
                    )
            continue
        net = None
        if bid is not None and p.get("risk_policy"):
            net = bid - p["risk_policy"]["exit_slip"] - p["entry_estimate"] - p["risk_policy"]["fees"]
        # Candles establish structural touches. A paired option candle preserves
        # coverage, while the absence of a bid keeps premium attainment unknown.
        if touched and (option_bar is not None or bid is not None):
            if not trial and net is not None and net < 0:
                return terminate_position(
                    snapshot, state, p, events, t, "TARGET_TOUCH_AT_NET_LOSS", details, replay
                )
            if 1 in touched and not p.get("target1_hit"):
                units = p.get("remaining_units")
                partial = p.get("partial")
                management_details = {}
                if trial:
                    closed = None
                    reference = bid if bid is not None else option_bar.close
                    old = p["premium_stop"]
                    p["premium_stop"] = max(
                        old, premium_stop_reference(reference, p["risk_policy"]["premium_stop_points"])
                    )
                    p.update(
                        fraction=0.5,
                        t1_premium_reference=reference,
                        t1_premium_basis="OBSERVED_BID" if bid is not None else "OPTION_BAR_CLOSE",
                    )
                    management_details = {
                        "exit_fraction": 0.5,
                        "old_premium_stop": old,
                        "new_premium_stop": p["premium_stop"],
                        "t1_premium_reference": reference,
                        "t1_premium_basis": p["t1_premium_basis"],
                    }
                elif partial == "HALF_LOTS" and units:
                    closed = (units // p["lot_size"] // 2) * p["lot_size"]
                    p["remaining_units"] -= closed
                elif partial == "EXIT_AT_T1":
                    closed = units
                else:
                    closed = None if p.get("migrated") and partial is None else 0
                p.update(target1_hit=True, t1_spot=p["target"], status="T1_REACHED")
                reached = (
                    None
                    if bid is None or not p.get("premium_targets")
                    else bid - p["risk_policy"]["exit_slip"] >= p["premium_targets"][0]
                )
                position_event(
                    state,
                    events,
                    "T1",
                    p,
                    at,
                    "FIRST_OBJECTIVE",
                    t,
                    **details,
                    observed_net=net,
                    premium_target_reached=reached,
                    modeled_partial_units=closed,
                    **management_details,
                )
                if partial == "EXIT_AT_T1":
                    return finish_position(snapshot, state, p, t, "T1", details, replay)
            if 2 in touched and p.get("target1_hit"):
                if trial:
                    terminal_premium = bid if bid is not None else option_bar.close
                    details.update(trial_exit_evidence(p, terminal_premium, bid is not None))
                    p["fraction"] = 0
                reached = (
                    None
                    if bid is None or not p.get("premium_targets")
                    else bid - p["risk_policy"]["exit_slip"] >= p["premium_targets"][1]
                )
                position_event(
                    state,
                    events,
                    "T2",
                    p,
                    at,
                    "SECOND_OBJECTIVE",
                    t,
                    **details,
                    observed_net=net,
                    premium_target_reached=reached,
                )
                return finish_position(snapshot, state, p, t, "T2", details, replay)
        if invalidation:
            return terminate_position(
                snapshot, state, p, events, t, "PROTECTED_TREND_INVALIDATED", details, replay
            )
        if trial:
            continue
        if bar is not None and option_bar is not None:
            favorable = extreme(bar, side)
            if (
                p.get("a")
                and side * (favorable - p.get("progress_spot", p["entry_spot"])) >= r.progress * p["a"]
            ):
                p.update(progress_spot=favorable, last_progress=iso(t))
        is_slot_bar = bar is not None and (t - snapshot["open"]) % INTERVAL == timedelta(0)
        is_current_quote = bid is not None and t >= slot
        use_quote_later = is_slot_bar and t == slot and quote and spot_tick and quote.at > t
        if is_slot_bar and not use_quote_later or is_current_quote:
            health_at = slot if is_current_quote else t
            if p.get("health_at") != iso(health_at):
                reason, health = progress_flags(p, health_at, spot_value, bid, modern, price, snapshot, r)
                if reason:
                    return terminate_position(
                        snapshot, state, p, events, t, reason, {**details, "health": health}, replay
                    )
        protection = next(
            (
                row
                for row in price.get("protection_events", [])
                if row["at"] == iso(t)
                and row["kind"] == "PROTECTED"
                and row["side"] == side
                and timestamp(row["origin"]) >= opened
            ),
            None,
        )
        if adjustment := advance_stop(p, protection, spot_value, modern, r):
            position_event(
                state, events, "ADJUST_SL", p, at, "PROTECTED_PIVOT_ADVANCED", t, **details, **adjustment
            )
    if gap:
        p.update(status="DATA_GAP", gap_from=gap)
        return {"action": "DATA_GAP", "missing_at": gap}
    p.pop("gap_from", None)
    p["status"] = "T1_REACHED" if p.get("target1_hit") else "OPEN"
    return {"action": "HOLD", "health": health}


def finish_position(snapshot, state, p, observed, reason, details, replay):
    setup = state.get("price", {}).get("setups", {}).get(p.get("setup_id"))
    if setup and setup["status"] == "MANAGING":
        transition(setup, "CONSUMED")
    state.update(last_exit_slot=iso(snapshot["scan"]), last_exit_at=iso(observed))
    # A model event is evidence for an alert; actual fills and flat status
    # remain unknown for a live position until operator confirmation.
    reference_only = p.get("forward_test") and p.get("reported_fill_at") is None
    status = "EXITED" if replay or reference_only or p.get("delivery") != "live" else "EXIT_UNCERTAIN"
    p.update(status=status, terminal_event=reason, terminal_at=iso(observed))
    if status == "EXITED":
        state["position"] = None
    if p.get("total_risk") and reason not in ("T1", "T2"):
        policy = p.get("risk_policy") or {}
        bid = details.get("premium")
        estimated = (
            bid - p.get("entry_estimate", p["entry_ask"]) - policy.get("exit_slip", 0) - policy.get("fees", 0)
            if bid is not None
            else None
        )
        loss = (
            p["total_risk"]
            if estimated is None
            else max(0, -estimated * p.get("remaining_units", p.get("units", 0)))
        )
        if status == "EXIT_UNCERTAIN":
            loss = max(loss, p["total_risk"])
        state["daily_loss"] = state.get("daily_loss", 0) + loss
    return {"action": status, "reason": reason, **details}


def trial_exit_evidence(p, premium, bid_observed):
    t1 = p.get("t1_premium_reference")
    points = premium - p["entry_estimate"] if premium is not None else None
    if points is not None and t1 is not None:
        points = 0.5 * (t1 - p["entry_estimate"]) + 0.5 * points
    return {
        "exit_fraction": p.get("fraction", 1.0),
        "exit_premium_reference": premium,
        "exit_premium_basis": "OBSERVED_BID"
        if bid_observed
        else "OPTION_BAR_CLOSE"
        if premium is not None
        else "UNKNOWN",
        "reference_result_points": points,
    }


def terminate_position(snapshot, state, p, events, t, reason, details, replay):
    if p.get("forward_test"):
        premium = details.get("premium")
        details = {**details, **trial_exit_evidence(p, premium, premium is not None)}
        p["fraction"] = 0
    position_event(state, events, "SL/EXIT", p, snapshot["now"], reason, t, **details)
    return finish_position(snapshot, state, p, t, reason, details, replay)


def select_candidate(rows, pathway):
    def rank(row):
        contract, plan = row["contract"], row["plan"]
        return (
            row["forecast"]["net_r"] if pathway == "micro" else 0,
            contract["f"],
            plan["rr"][0],
            -contract["spread"],
            contract["volume"],
            -abs(row["spot"] - contract["strike"]),
        )

    return sorted(rows, key=rank, reverse=True)


def advance_opportunity(setup, snapshot, price, evidence, barriers, spot, r, pathway="micro"):
    at, slot = snapshot["now"], snapshot["scan"]
    side = setup["side"]
    age = (at - timestamp(setup["trigger_at"])) / MINUTE
    if age > r.trigger_minutes:
        transition(setup, "EXPIRED")
        return None, "EXPIRED_OPPORTUNITY"
    if timestamp(setup["trigger_at"]) <= slot - INTERVAL:
        transition(setup, "EXPIRED")
        return None, "MISSED_TRIGGER_SLOT"
    pressure = price_pressure(snapshot, setup, price["metrics"]).get("acceleration")
    oi_acceleration = evidence.get("acceleration")
    tests = (setup.get("zone") or {}).get("tests", [])
    improving = len(tests) >= 2 and side * (tests[-1]["extreme"] - tests[-2]["extreme"]) > 0
    if pathway == "micro" and (pressure or 0) <= 0 and (oi_acceleration or 0) <= 0 and not improving:
        return None, "FORMING_WITHOUT_DIRECTIONAL_PRESSURE"
    targets, reason = target_geometry(setup, barriers, setup["trigger_level"], r)
    if reason:
        return None, reason
    setup.setdefault("objectives", copy.deepcopy(targets))
    transition(setup, "ARMED")
    extension = side * (spot - setup["trigger_level"])
    original = side * (setup["objectives"][0]["price"] - setup["trigger_level"])
    if extension <= 0:
        return None, "LOST_TRIGGER"
    if extension > min(r.extension_atr * setup["a"], r.extension_target * original):
        return None, "EXCESS_EXTENSION"
    return target_geometry(setup, barriers, spot, r)


def arm_forming_setups(snapshot, price, rules):
    if price.get("gap") or not price["metrics"].get("a"):
        return
    for setup in price["setups"].values():
        if setup["status"] != "FORMING" or setup.get("trigger_at"):
            continue
        side = setup["side"]
        acceleration = price_pressure(snapshot, setup, price["metrics"])["acceleration"]
        tests = (setup.get("zone") or {}).get("tests", [])
        strengthening = len(tests) >= 2 and side * (tests[-1]["extreme"] - tests[-2]["extreme"]) > 0
        if (acceleration or 0) <= 0 and not strengthening:
            continue
        proposed = {**setup, "trigger_level": setup["level"]}
        targets, reason = target_geometry(proposed, [], setup["level"], rules)
        stop, _ = structure_stop(setup, setup["level"], None, rules)
        if (
            not reason
            and rules.stop_min * setup["a"] <= side * (setup["level"] - stop) <= rules.stop_max * setup["a"]
        ):
            transition(setup, "ARMED")
            setup["armed_at"] = iso(snapshot["scan"])
            setup["provisional_objectives"] = targets


def trial_entry_block(snapshot, price, setup, spot, rules):
    """Keep protected trend causal, while admitting a defended local reversal."""
    side = setup["side"]
    pending = price.get("pending")
    neckline = setup.get("neckline")
    local_reversal = (
        setup["pattern"] in ("S4", "S5")
        and setup.get("zone") is not None
        and neckline is not None
        and side * (spot - neckline) > 0
        and accepted(snapshot["bars"], aggregate(snapshot["bars"], snapshot["open"], 3),
                     neckline, side, setup["a"], setup["b"], rules)
    )
    box = price.get("box")
    if box and box["qualified"]:
        inside = box["low"] - box["b"] <= spot <= box["high"] + box["b"]
        return "SIDEWAYS_RANGE" if inside else "RANGE_BREAK_AWAITING_CONFIRMATION"
    if (
        box
        and snapshot["bars"]
        and not price["p"]
        and range_shape(box, snapshot["bars"][-1].close, price["metrics"], rules)
    ):
        return "CHOPPY_RANGE"
    recent = price.get("broken_box")
    if recent and snapshot["scan"] - timestamp(recent["broken"]) <= rules.trigger_minutes * MINUTE:
        break_side = recent["break_side"]
        edge = recent["high"] if break_side == 1 else recent["low"]
        if (side != break_side or break_side * (spot - edge) <= recent["b"]) and not local_reversal:
            return "RECENT_RANGE_BREAK_UNCONFIRMED_AT_QUOTE"
    if (price["p"] == -side or (pending and pending["side"] == side and not pending.get("confirmed"))) and (
        not local_reversal
    ):
        return "COUNTERTREND_REVERSAL_UNCONFIRMED"
    return None


def select_trial_candidate(rows, rules):
    def rank(row):
        c, plan = row["contract"], row["plan"]
        reward_margin = min(plan["rr"][0] / rules.rr1, plan["rr"][1] / rules.rr2)
        return reward_margin, -max(plan["times"]), c["premium_response"] / c["ask"], -c["spread"], c["f"]

    return sorted(rows, key=rank, reverse=True)


def review_strikes(snapshot, captures, rules):
    """Expose market evidence for the listed strikes without qualifying an entry."""
    result = {"basis": "OI_SCORE_ONLY", "candidates": []}
    slot, at = snapshot["scan"], snapshot["now"]
    if at >= snapshot["entry_end"]:
        return {**result, "status": "ENTRY_CUTOFF"}
    if not (spot := fresh_read(snapshot.get("spot"), "last_price", slot, at, rules)):
        return {**result, "status": "STALE_SPOT"}
    raw = snapshot.get("chain")
    try:
        chain = Chain.read(raw) if raw and raw.get("source") == snapshot.get("source") else None
        metadata = record_rows(raw) if chain else {}
        grid = sorted(set(snapshot.get("listed_grid") or (chain.grid if chain else [])))
        evidence, reason = calculate_oi_evidence(snapshot, captures, spot.price, rules)
    except INPUT_ERRORS:
        return {**result, "status": "INVALID_CHAIN_DATA"}
    if not window_for(grid, spot.price):
        return {**result, "status": reason or "STRIKE_GRID_UNAVAILABLE"}

    refresh = snapshot.get("refresh") or {}
    quotes = refresh.get("quotes") or {}
    try:
        refreshed_at = timestamp(refresh["received_at"])
    except INPUT_ERRORS:
        refreshed_at = None
    refresh_ok = refreshed_at is not None and at <= refreshed_at < min(slot + INTERVAL, snapshot["entry_end"])
    refreshed_spot = (
        fresh_read(quotes.get(INDEX), "last_price", slot, refreshed_at, rules) if refresh_ok else None
    )
    if not refreshed_spot or refreshed_spot.at < spot.at:
        refresh_status = "REFRESH_SPOT_UNAVAILABLE"
    elif nearest(grid, refreshed_spot.price) != nearest(grid, spot.price):
        refresh_status = "REFRESH_ATM_CHANGED"
    else:
        refresh_status = "OK"

    for side, leg in ((1, "CE"), (-1, "PE")):
        direction = evidence.get("trend", {}).get(side, {})
        comparable = []
        for strike in strike_candidates(grid, spot.price, side):
            option = chain.legs.get((strike, leg)) if chain else None
            info = metadata.get(option.key, {}) if option else {}
            quote = quotes.get(option.key) if option and refresh_status == "OK" else None
            bid = fresh_read(quote, "bid", slot, refreshed_at, rules) if quote else None
            ask = fresh_read(quote, "ask", slot, refreshed_at, rules) if quote else None
            score = direction.get("scores", {}).get(strike)
            blockers = []
            if reason:
                blockers.append(reason)
            elif not direction["passes"]:
                blockers.append("NO_DIRECTIONAL_CHAIN_OI")
            elif not score:
                blockers.append("MISSING_CANDIDATE_PAIR")
            elif not score["qualified"] or score["f"] <= 0:
                blockers.append("NO_MATCHED_ITM_PARTICIPATION")
            if not option:
                blockers.append("CONTRACT_MISSING_FROM_CHAIN")
            elif optional(info.get("tick_size"), minimum=0.000001) is None:
                blockers.append("TICK_SIZE_UNVERIFIED")
            if refresh_status != "OK":
                blockers.append(refresh_status)
            elif not bid or not ask or ask.price < bid.price:
                blockers.append("INVALID_OR_STALE_QUOTE")
            elif ask.price - bid.price > min(rules.spread_max, rules.spread_fraction * ask.price) + 1e-10:
                blockers.append("WIDE_SPREAD")
            if side * (spot.price - strike) <= 0 or (
                refreshed_spot and side * (refreshed_spot.price - strike) <= 0
            ):
                blockers.append("CONTRACT_NOT_ITM")
            row = {
                "side": leg,
                "strike": strike,
                "instrument_key": option.key if option else None,
                "bid": bid.price if bid else None,
                "ask": ask.price if ask else None,
                "quote_at": iso(bid.at) if bid else None,
                "oi_score": score["f"] if score else None,
                "greeks_at": info.get("greeks_at"),
                "evidence_blockers": blockers,
            }
            if not blockers:
                comparable.append(row)
            result["candidates"].append(row)
        scores = sorted({row["oi_score"] for row in comparable}, reverse=True)
        for row in comparable:
            row["oi_rank"] = scores.index(row["oi_score"]) + 1
    return {
        **result,
        "status": reason or ("OK" if result["candidates"] else "STRIKE_GRID_UNAVAILABLE"),
        "atm": nearest(grid, spot.price),
        "expiry": chain.expiry if chain else None,
        "spot": spot.price,
        "refreshed_spot": refreshed_spot.price if refreshed_spot else None,
        "refresh_status": refresh_status,
    }


def evaluate_entries(snapshot, state, config, model):
    r, price = config.rules, state["price"]
    slot, at = snapshot["scan"], snapshot["now"]
    base = {"candidates": [], "slot": iso(slot)}
    triggers = [
        s for s in price["setups"].values() if s["status"] in ("FORMING", "ARMED") and s.get("trigger_at")
    ]
    base["opportunities"] = [
        {
            "id": s["id"],
            "episode": s["episode"],
            "side": s["side"],
            "pattern": s["pattern"],
            "trigger_at": s["trigger_at"],
            "status": s["status"],
        }
        for s in triggers
    ]
    if price.get("gap"):
        return {**base, "decision": "INSUFFICIENT_CLOSED_BARS", "price_gap": price["gap"]}
    if not triggers:
        return {**base, "decision": "NO_STRUCTURAL_BREAK"}
    if price.get("metrics", {}).get("a") is None or slot - snapshot["open"] < 2 * INTERVAL:
        return {**base, "decision": "INSUFFICIENT_CLOSED_BARS"}
    if not slot <= at < min(slot + INTERVAL, snapshot["entry_end"]):
        return {**base, "decision": "STALE_DISPATCH_OR_ENTRY_CUTOFF"}
    if not (spot := fresh_read(snapshot.get("spot"), "last_price", slot, at, r)):
        return {**base, "decision": "STALE_SPOT"}
    trial = forward_test_active(config, snapshot)
    if trial:
        eligible = []
        for setup in triggers:
            blocker = trial_entry_block(snapshot, price, setup, spot.price, r)
            if blocker:
                base["candidates"].append({"setup_id": setup["id"], "side": setup["side"], "reason": blocker})
            else:
                eligible.append(setup)
        triggers = eligible
        if not triggers:
            return {**base, "decision": "MARKET_CONTEXT_BLOCKED"}
    oi, reason = calculate_oi_evidence(
        {**snapshot, "price_scale": price["metrics"]["a"]}, state.get("captures", []), spot.price, r
    )
    if reason:
        return {
            **base,
            "decision": reason,
            "oi_time_basis": oi.get("time_basis"),
            "oi_pair_count": oi.get("pair_count", 0),
            "oi_barriers": oi.get("levels", []),
        }
    base.update(
        oi={str(k): v for k, v in oi["trend"].items()},
        oi_time_basis=oi["time_basis"],
        oi_barriers=oi["levels"],
        oi_observed_at=oi["observed_at"],
        oi_pair_count=oi["pair_count"],
    )
    risk = FORWARD_TEST_RISK if trial else safe_risk(config.risk)
    if not risk:
        return {
            **base,
            "decision": "RISK_POLICY_UNAPPROVED",
            "forecast_status": "MODEL_UNAVAILABLE" if not model else "NOT_EVALUATED",
        }
    refresh = snapshot.get("refresh") or {}
    try:
        refreshed_at = timestamp(refresh["received_at"])
    except INPUT_ERRORS:
        return {**base, "decision": "REFRESH_UNAVAILABLE"}
    if not at <= refreshed_at < min(slot + INTERVAL, snapshot["entry_end"]):
        return {**base, "decision": "REFRESH_OUTSIDE_SLOT", "refresh_at": iso(refreshed_at)}
    quotes = refresh["quotes"]
    latest = fresh_read(quotes.get(INDEX), "last_price", slot, refreshed_at, r)
    if (
        not latest
        or latest.at < spot.at
        or (abs((latest.at - timestamp(oi["observed_at"])).total_seconds()) > r.fresh)
    ):
        return {**base, "decision": "REFRESH_SPOT_STALE", "refresh_at": iso(refreshed_at)}
    if nearest(oi["grid"], latest.price) != oi["atm"]:
        return {**base, "decision": "REFRESH_ATM_CHANGED", "refresh_at": iso(refreshed_at)}
    threes = aggregate(snapshot["bars"], snapshot["open"], 3)
    previous_close = threes[-1].close if threes else None
    remaining = (snapshot["exit"] - refreshed_at) / MINUTE
    budget = None if trial else max(0, risk["max_daily"] - state.get("daily_loss", 0))
    ranked = []
    triggers.sort(key=lambda s: (s["trigger_at"], s["id"]))
    for setup in triggers:
        sid, side = setup["id"], setup["side"]
        scores = oi["trend"][side]
        common = {
            "setup_id": sid,
            "episode": setup["episode"],
            "pattern": setup["pattern"],
            "side": side,
            "formed": setup["formed"],
            "trigger_at": setup["trigger_at"],
            "trigger_level": setup["trigger_level"],
            "protection": price["protection"],
            "age_seconds": (refreshed_at - timestamp(setup["trigger_at"])).total_seconds(),
        }
        if trial and (context_blocker := trial_entry_block(snapshot, price, setup, latest.price, r)):
            base["candidates"].append({**common, "reason": context_blocker})
            continue
        if setup["episode"] in state.get("retired_episodes", []):
            base["candidates"].append({**common, "reason": "STRUCTURAL_EPISODE_RETIRED"})
            continue
        if state.get("last_exit_at") and setup["trigger_at"] <= state["last_exit_at"]:
            base["candidates"].append({**common, "reason": "FRESH_STRUCTURE_REQUIRED"})
            continue
        if not scores["passes"]:
            base["candidates"].append({**common, "reason": "NO_DIRECTIONAL_CHAIN_OI"})
            continue
        pending = price.get("pending")
        reversal_unconfirmed = price["p"] == -side or (
            pending and pending["side"] == side and not pending.get("confirmed")
        )
        if trial and reversal_unconfirmed and not scores["new_participation"]:
            base["candidates"].append({**common, "reason": "COUNTERTREND_OI_ONLY_UNWINDING"})
            continue
        barriers = [z for z in oi["levels"] if z["role"] == -side]
        if trial and price["p"] == -side and price["protection"] is not None:
            barriers.append({"low": price["protection"], "high": price["protection"],
                             "id": price["trend_id"], "basis": "OPPOSING_PROTECTION"})
        targets, reason = advance_opportunity(
            setup, snapshot, price, scores, barriers, spot.price, r, config.pathway
        )
        if reason:
            base["candidates"].append({**common, "reason": reason})
            continue
        targets, reason = advance_opportunity(
            setup, {**snapshot, "now": refreshed_at}, price, scores, barriers, latest.price, r, config.pathway
        )
        if reason:
            base["candidates"].append({**common, "reason": reason})
            continue
        strikes = strike_candidates(oi["grid"], spot.price, side)
        if len(strikes) != 2 or any(k not in oi["wing"] or k not in scores["scores"] for k in strikes):
            base["candidates"].append({**common, "reason": "MISSING_CANDIDATE_PAIR"})
            continue
        if risk["partial"] == "EXIT_AT_T1":
            base["candidates"].append({**common, "reason": "POLICY_INCOMPATIBLE_WITH_T2"})
            continue
        for strike in strikes:
            row = {**common, "strike": strike, "spot": latest.price, "refresh_at": iso(refreshed_at)}
            if side * (spot.price - strike) <= 0:
                base["candidates"].append({**row, "reason": "ORIGINAL_CONTRACT_NOT_ITM"})
                continue
            contract, reason = qualify_contract(
                oi, strike, side, latest.price, quotes, refreshed_at, slot, risk, r
            )
            if reason:
                base["candidates"].append({**row, "reason": reason})
                continue
            if abs((timestamp(contract["time"]) - latest.at).total_seconds()) > r.fresh:
                base["candidates"].append({**row, "reason": "REFRESH_QUOTE_SKEW"})
                continue
            try:
                option_minutes = clip_bars(
                    (snapshot.get("candidate_minutes") or {}).get(contract["key"], []), snapshot["open"], slot
                )
            except INPUT_ERRORS:
                option_minutes = []
                row["option_candle_status"] = "INVALID_CANDLES_USING_SPREAD_FALLBACK"
            plan, reason = build_risk_plan(
                setup,
                targets,
                latest.price,
                previous_close,
                contract,
                risk,
                budget,
                remaining,
                option_minutes,
                slot,
                r,
            )
            row.update(contract=contract, plan=plan)
            if reason:
                base["candidates"].append({**row, "reason": reason})
                continue
            features = extract_features(snapshot, price, setup, latest.price, oi, contract, plan, risk, r)
            row["features"] = features
            row["pre_forecast_eligible"] = True
            if config.pathway == "micro" and not trial:
                forecasts, reason = forecast_opportunity(
                    model,
                    features,
                    {**snapshot, "now": refreshed_at},
                    config,
                    contract["source"],
                    contract["expiry"],
                )
                if reason:
                    base["candidates"].append({**row, "reason": reason})
                    continue
                chosen = forecast_horizon(forecasts, model, remaining, plan["times"], r)
                row["forecasts"] = forecasts
                if not chosen:
                    base["candidates"].append({**row, "reason": "FORECAST_THRESHOLDS"})
                    continue
                plan, reason = build_risk_plan(
                    setup,
                    targets,
                    latest.price,
                    previous_close,
                    contract,
                    risk,
                    budget,
                    remaining,
                    option_minutes,
                    slot,
                    r,
                    chosen["conditional_times"],
                )
                row.update(forecast=chosen, plan=plan)
                if reason:
                    base["candidates"].append({**row, "reason": reason})
                    continue
            row["reason"] = "QUALIFIED"
            ranked.append(row)
            base["candidates"].append(row)
    if not ranked:
        return {**base, "decision": "NO_QUALIFIED_ENTRY"}
    if len({row["side"] for row in ranked}) > 1:
        return {**base, "decision": "COMPETING_DIRECTIONS"}
    ordered = select_trial_candidate(ranked, r) if trial else select_candidate(ranked, config.pathway)
    for order, row in enumerate(ordered, 1):
        row["rank"] = order
    return {**base, "decision": "QUALIFIED", "selected": ordered[0]}


def open_position(row, setup, snapshot, config, model):
    c, plan = row["contract"], row["plan"]
    opened = timestamp(row["refresh_at"])
    trial = forward_test_active(config, snapshot)
    risk = FORWARD_TEST_RISK if trial else safe_risk(config.risk)
    return {
        "id": fingerprint(setup["id"], c["key"], row["refresh_at"])[:24],
        "setup_id": setup["id"],
        "status": "OPEN",
        "delivery": "replay" if config.mode == "replay" else config.mode,
        "strategy": VERSION,
        **({"forward_test": True, "fraction": 1.0} if trial else {}),
        "provider": c["source"],
        "instrument_key": c["key"],
        "instrument_type": c["leg"],
        "strike": c["strike"],
        "expiry": c["expiry"],
        "side": setup["side"],
        "opened_at": iso(opened),
        "quote_at": c["time"],
        "delivery_deadline": iso(min(snapshot["scan"] + INTERVAL, snapshot["entry_end"])),
        "monitored_through": iso(opened),
        "entry_spot": row["spot"],
        "entry_ask": c["ask"],
        "entry_mid": (c["bid"] + c["ask"]) / 2,
        "entry_estimate": plan["entry"],
        "stop": plan["stop"],
        "premium_stop": plan["premium_stop"],
        "initial_stop": plan["stop"],
        "initial_premium_stop": plan["premium_stop"],
        "protection": row["protection"],
        "target": plan["targets"][0]["price"],
        "target2": plan["targets"][1]["price"],
        "premium_targets": plan["bid_targets"],
        "risk_policy": risk,
        "a": setup["a"],
        "unit_risk": plan["risk"],
        "total_risk": plan["total_risk"],
        "units": c["units"],
        "remaining_units": c["units"],
        "lot_size": c["lot"],
        "partial": risk["partial"],
        "reward_risk": plan["rr"],
        "iv": c["iv"],
        "parameter_hash": fingerprint(vars(config.rules), risk),
        "model_hash": model and model["hash"] if not trial else None,
        "trigger": setup["trigger_level"],
        "entry_evidence": "MODELED_ASK",
    }


def release_entry_allowed(config, model, snapshot):
    approval = config.release
    if config.mode != "live" or config.pathway != "micro" or not approval or not model:
        return False
    try:
        completed = approval["complete_shadow_dates"]
        if (
            len(completed) < 10
            or completed != sorted(set(completed))
            or min(completed) <= max(model["provenance"]["holdout"])
            or date.fromisoformat(completed[-1]) >= snapshot["open"].date()
        ):
            return False
        return bool(
            approval["entry_approved"] is True
            and approval["owner_approval_reference"]
            and approval["engineering_approved"] is True
            and approval["historical_gates_passed"] is True
            and approval["migration_reconciled"] is True
            and approval["provider_quality_approved"] is True
            and approval["model_hash"] == model["hash"]
            and approval["risk_hash"] == fingerprint(config.risk)
            and approval["rule_hash"] == fingerprint(vars(config.rules))
        )
    except INPUT_ERRORS:
        return False


def process_scan(raw_snapshot, prior_state, config=ScanConfig(), model=None):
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
    trial = forward_test_active(config, snapshot)
    if trial and snapshot.get("chain"):
        snapshot["chain"] = trial_chain_metadata(snapshot["chain"])
    events = []
    slot = snapshot["scan"]
    day = snapshot["open"].date().isoformat()
    if state.get("v2_session") != day:
        state.update(v2_session=day, captures=[], daily_loss=0, retired_episodes=[], trial_quote_watch={})
        for field in ("last_slot", "last_exit_slot", "last_exit_at"):
            state.pop(field, None)
    if state.get("last_slot", "") > iso(slot):
        return state, {"decision": "OUT_OF_ORDER_SCAN"}, {}, events
    previous_price = state.get("price")
    snapshot["previous_metrics"] = (previous_price or {}).get("metrics")
    price = update_price_state(snapshot, previous_price, config.rules, config.pathway)
    state["price"] = price
    arm_forming_setups(snapshot, price, config.rules)
    management = manage_position(snapshot, state, price, config.rules, events)
    managed = state.get("position")
    if managed and managed.get("forward_test") and management["action"] in ("HOLD", "DATA_GAP"):
        management["premium_weakness"] = trial_premium_weakness(snapshot, managed, config.rules)
        management["protected_alignment"] = managed["side"] * price["p"]
        management["regime"] = price["regime"]
    blocked = (
        state.get("position")
        or state.get("migration_blocker")
        or state.get("last_exit_slot") == iso(slot)
        or any(event.get("status") in ("DELIVERY_UNCERTAIN", "PENDING", "CLAIMED") for event in state["outbox"])
    )
    duplicate = state.get("last_slot") == iso(slot)
    if duplicate:
        decision = {"decision": "DUPLICATE_SCAN"}
        strike_review = {"status": "DUPLICATE_SCAN", "candidates": []}
    else:
        decision = evaluate_entries(snapshot, state, config, model)
        strike_review = review_strikes(snapshot, state.get("captures", []), config.rules)
    if "selected" in decision:
        if blocked:
            decision["decision"] = "POSITION_OR_OUTBOX_UNRESOLVED"
        elif config.mode != "replay" and not (trial or release_entry_allowed(config, model, snapshot)):
            decision["decision"] = "SHADOW_ENTRY_DISABLED"
        else:
            row = decision["selected"]
            setup = price["setups"][row["setup_id"]]
            transition(setup, "TRIGGERED")
            p = open_position(row, setup, snapshot, config, model)
            state["position"] = p
            position_event(
                state,
                events,
                "ENTRY",
                p,
                timestamp(row["refresh_at"]),
                setup["pattern"],
                timestamp(row["refresh_at"]),
                quote_at=p["quote_at"],
                execution=p["entry_evidence"],
            )
            transition(setup, "MANAGING")
            decision["decision"] = "ENTRY"
            if trial:
                until = iso(timestamp(row["refresh_at"]) + 15 * MINUTE)
                watch = state.setdefault("trial_quote_watch", {})
                for candidate in decision["candidates"]:
                    if candidate.get("setup_id") == row["setup_id"] and candidate.get("reason") == "QUALIFIED":
                        c = candidate["contract"]
                        watch[c["key"]] = {"source": c["source"], "expiry": c["expiry"], "until": until}
    if state.get("trial_quote_watch"):
        state["trial_quote_watch"] = {
            key: item for key, item in state["trial_quote_watch"].items() if item["until"] >= iso(slot)
        }
    terminal = {"CONSUMED", "EXPIRED", "INVALIDATED"}
    state["retired_episodes"] = sorted(
        set(state.get("retired_episodes", []))
        | {setup["episode"] for setup in price["setups"].values() if setup["status"] in terminal}
    )
    if snapshot.get("chain"):
        record = snapshot["chain"]
        received = timestamp(record["received_at"])
        records = state.setdefault("captures", [])
        if (
            slot <= received < slot + INTERVAL
            and received <= snapshot["now"]
            and not any(
                c["source"] == record["source"]
                and slot_at(snapshot["open"], timestamp(c["received_at"])) == slot
                for c in records
            )
        ):
            spot = fresh_read(snapshot.get("spot"), "last_price", slot, snapshot["now"], config.rules)
            records.append({**record, "spot_value": spot.price if spot else None})
            del records[:-8]
    state["last_slot"] = iso(slot)
    audit = {
        "slot": iso(slot),
        "dispatch_at": iso(snapshot["dispatch"]),
        "decision_at": iso(snapshot["now"]),
        "provider": snapshot.get("source"),
        "protected": price["p"],
        "protection": price["protection"],
        "regime": price["regime"],
        "price_gap": price.get("gap"),
        "rule_hash": fingerprint(vars(config.rules)),
        "model_hash": model and model.get("hash"),
        "management": management,
        "pathway": config.pathway,
        "quote_tier": snapshot.get("tier"),
        "strike_review": strike_review,
        "context_15m": price.get("context_15m"),
        "rule_ids": ["R01", "R02", "R03", "R04", "R05", "R06", "R07", "R08", "R09", "R10"],
        "zones": [[z["id"], z["version"], z["role"], z["level"], z.get("broken")] for z in price["zones"]],
        "opening_context": price.get("opening"),
        "opportunity_states": {
            status: sum(s["status"] == status for s in price["setups"].values())
            for status in OPPORTUNITY_TRANSITIONS
        },
        "position_events": [e["id"] for e in events],
        "entry_mode": "FORWARD_TEST"
        if trial and config.mode == "live"
        else "MODELED_REPLAY"
        if config.mode == "replay"
        else "APPROVED_LIVE"
        if release_entry_allowed(config, model, snapshot)
        else "ENTRY_DISABLED",
    }
    for key, setup in price["setups"].items():
        if setup["status"] in terminal:
            price["setups"][key] = {
                field: setup[field] for field in ("id", "episode", "status", "anchor", "origin", "b", "side", "pattern")
            }
    return state, decision, audit, events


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
        if now < created or now.date() != created.date() or now.date() not in FORWARD_TEST_DATES:
            return True
    deadline = item["position"].get("delivery_deadline")
    return now >= timestamp(deadline) if deadline else now - timestamp(item["created_at"]) > INTERVAL


def expire_unattempted_entry(state, item, now):
    item.update(status="EXPIRED", expired_at=iso(now), smtp_stage="EXPIRED_WITHOUT_ATTEMPT")
    position = state.get("position")
    if not position or position["id"] != item["position"]["id"]:
        return
    setup = (state.get("price") or {}).get("setups", {}).get(position.get("setup_id"))
    if setup and setup["status"] == "MANAGING":
        transition(setup, "CONSUMED")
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
            complete = {
                strike for strike in wing
                if all((item := leg.get((strike, kind))) and item.oi is not None and midpoint(item) is not None
                       for kind in LEGS)
            }
            if len(complete) < Rules().oi_pairs or atm not in complete or not {
                strike for strike, _ in candidates
            } <= complete:
                raise ScannerError("INCOMPLETE_FRESH_OPTION_PAIRS")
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
    watch = {
        key: item
        for key, item in (state.get("trial_quote_watch") or {}).items()
        if item["source"] == feed.source and item["until"] >= iso(slot)
    }
    if keys or watch:
        refresh = optional_call(
            errors, "refresh", quote_snapshot, feed, [INDEX, *dict.fromkeys([*keys, *watch])], clock
        )
        if refresh:
            frame["refresh"] = {"received_at": iso(refresh[1]), "quotes": refresh[0]}
            if watch:
                frame["trial_quote_watch"] = watch
    if keys:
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
    prior_price = state.get("price") or {}
    if (
        not p
        and frame.get("source") != prior_price.get("provider")
        and frame.get("spot_minutes")
        and prior_price.get("session") == iso(opens)
    ):
        # Reconstruct from the replacement provider's closed prefix. Preserve
        # retired anchor IDs and never reuse a former provider's OI baseline.
        state.setdefault("v2_provider_prices", {})[prior_price["provider"]] = prior_price
        matching = state["v2_provider_prices"].get(frame.get("source"))
        if matching is not None and matching.get("session") == iso(opens):
            state["price"] = matching
        else:
            state.pop("price", None)
    if mode == "shadow" and p:
        p["delivery"] = "shadow"
    next_state, decision, audit, events = process_scan(
        frame,
        state,
        ScanConfig(mode=mode, risk=LIVE_RISK, release=RELEASE_APPROVAL, forward_test=mode == "live"),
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
    _, results = replay_session(snapshots)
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
