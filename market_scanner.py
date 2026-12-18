#!/usr/bin/env python3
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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from hashlib import sha256
from pathlib import Path
from statistics import median
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

VERSION = "148.2.0"
STATE_SCHEMA = "145.0.0"
IST = timezone(timedelta(hours=5, minutes=30))
MINUTE = timedelta(minutes=1)
INTERVAL = 3 * MINUTE
INDEX = "NSE_INDEX|Nifty 50"
VIX = "NSE_INDEX|India VIX"
LEGS = ("CE", "PE")
MIN_RR = 1.05
# A mapped support or resistance can turn within ten NIFTY points.
PREOPEN_ZONE_HALF_WIDTH = 10.0
MIN_TRAIL, MAX_TRAIL = 12.0, 15.0
EXCHANGE_MINUTES = 375
TRADING_DAYS = 252
OPENING_REFERENCE_WING = 10


class ScannerError(RuntimeError):
    """An input, provider, or state dependency was unavailable."""


def timestamp(value: str | int | float) -> datetime:
    if isinstance(value, bool):
        raise ValueError("Invalid timestamp")
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, IST)
    value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        raise ValueError("Timestamp requires a time zone")
    return value.astimezone(IST)


def instant(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=IST)


def number(value, *, minimum=None) -> float:
    if isinstance(value, bool):
        raise ValueError("Expected a number")
    result = float(value)
    if not math.isfinite(result) or minimum is not None and result < minimum:
        raise ValueError("Number is outside its valid range")
    return result


def optional(value, *, minimum=None) -> float | None:
    try:
        return number(value, minimum=minimum)
    except (TypeError, ValueError, OverflowError):
        return None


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


def compare(reading: Reading | None, baseline: Reading | None) -> bool:
    return reading is not None and (baseline is None or reading.at >= baseline.at)


def candles3(minutes: list[Bar], opens: datetime) -> list[Bar]:
    groups = {}
    for bar in minutes:
        offset = (bar.start - opens) // INTERVAL
        groups.setdefault(opens + offset * INTERVAL, []).append(bar)
    return [
        Bar(start, group[0].open, max(b.high for b in group), min(b.low for b in group),
            group[-1].close, sum(b.volume for b in group))
        for start, group in groups.items()
        if [bar.start for bar in group] == [start + i * MINUTE for i in range(3)]
    ]


def directional_prices(side: int, a: float, b: float) -> bool:
    return side * (a - b) > 0


def nearest(grid: list[float], spot: float) -> float:
    return min(grid, key=lambda k: (abs(k - spot), k))


def option_window(grid: list[float], spot: float, step: float) -> list[float]:
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    center = grid.index(nearest(grid, spot))
    if center < 3:
        return []
    wing = grid[center - 3 : center + 4]
    if len(wing) != 7 or any(b - a != step for a, b in zip(wing, wing[1:])):
        return []
    return wing


def itm(wing: list[float], side: int) -> tuple[float, float]:
    return wing[3 - side], wing[3 - 2 * side]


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
            key, number(row["strike"], minimum=0.01), leg, int(lot),
            optional(row.get("oi"), minimum=0), optional(row.get("ltp"), minimum=0.01),
            optional(row.get("bid"), minimum=0.01), optional(row.get("ask"), minimum=0.01),
            optional(row.get("volume"), minimum=0), optional(row.get("iv"), minimum=0),
            optional(row.get("delta")), optional(row.get("gamma")), optional(row.get("theta")),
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
        expiry = date.fromisoformat(record["expiry"]).isoformat()
        return cls(timestamp(record["received_at"]), record["source"], expiry, legs)

    @property
    def grid(self) -> list[float]:
        calls = {strike for strike, leg in self.legs if leg == "CE"}
        puts = {strike for strike, leg in self.legs if leg == "PE"}
        return sorted(calls & puts)


@dataclass(frozen=True)
class LegMove:
    now: Option
    before: Option

    @property
    def oi_change(self) -> float:
        return (self.now.oi - self.before.oi) / self.before.oi

    @property
    def premium_change(self) -> float:
        return self.now.last - self.before.last

    @property
    def writing(self) -> bool:
        return self.oi_change > 0 and self.premium_change < 0


@dataclass(frozen=True)
class Strike:
    call: LegMove
    put: LegMove

    @property
    def price(self) -> float:
        return self.call.now.strike

    @property
    def dominance(self) -> float:
        c, p = self.call.now.oi, self.put.now.oi
        return (p - c) / (p + c)

    def legs(self, side: int) -> tuple[LegMove, LegMove]:
        return (self.call, self.put) if side == 1 else (self.put, self.call)

    def fresh_support(self, side: int) -> float:
        own, other = self.legs(side)
        if other.writing and own.premium_change > 0:
            # Rising premium with rising OI on the bought leg alongside
            # writing on the other leg is participation on both legs.
            return other.oi_change + max(0.0, own.oi_change)
        return other.oi_change - own.oi_change


def movements(now: Chain, before: Chain, window: list[float]) -> list[Strike]:
    output = []
    for strike in window:
        moves = []
        for leg in LEGS:
            key = (strike, leg)
            a, b = now.legs.get(key), before.legs.get(key)
            if not a or not b or a.key != b.key or not all((a.oi, b.oi, a.last, b.last)):
                raise ScannerError("UNMATCHED_OI_OR_PREMIUM")
            moves.append(LegMove(a, b))
        output.append(Strike(*moves))
    return output


def support_floor(rows: list[Strike], past: list[Chain], strike: float, side: int) -> float:
    recorded = []
    for chain in past:
        c, p = (chain.legs.get((strike, leg)) for leg in LEGS)
        if c and p and c.oi and p.oi:
            recorded.append(side * (p.oi - c.oi) / (p.oi + c.oi))
    local = median(abs(row.dominance) for row in rows)
    return max(0.0, min(median(recorded), local)) if recorded else local


@dataclass(frozen=True)
class Setup:
    side: int
    trigger: float
    invalidation: float
    origin: datetime
    kind: str
    confirmation: float | None = None
    test_price: float | None = None

    @property
    def entry_boundary(self) -> float:
        return self.trigger if self.confirmation is None else self.confirmation


def overlap_range(bars: list[Bar]) -> tuple[float, float, datetime]:
    """Retain an overlapping price range until spot leaves it."""
    anchor = bars[-1]
    band = [anchor]
    for bar in reversed(bars[:-1]):
        if bar.start + INTERVAL != band[-1].start or bar.high < anchor.low or bar.low > anchor.high:
            break
        band.append(bar)
    return min(b.low for b in band), max(b.high for b in band), band[-1].start


def opening_references(mapping: dict) -> dict[float, tuple[dict, ...]]:
    levels: dict[float, list[dict]] = {}
    for item in (*mapping["levels"], *mapping.get("nearby_levels", ())):
        price = number(item["price"], minimum=0.01)
        entries = levels.setdefault(price, [])
        if all(entry["role"] != item["role"] for entry in entries):
            entries.append(item)
    return {price: tuple(entries) for price, entries in levels.items()}


def opening_band(mapping: dict) -> tuple[float, float]:
    """Use the closing-OI levels nearest the previous session's spot."""
    close = float(mapping["prior"][4])
    nearby = mapping.get("nearby_levels", ())
    mapped = mapping["levels"]
    supports = [float(r["price"]) for r in nearby if r["role"] == "SUPPORT" and r["price"] < close]
    resistances = [float(r["price"]) for r in nearby if r["role"] == "RESISTANCE" and r["price"] > close]
    lower = min(supports) if supports else max(
        (float(r["price"]) for r in mapped if r["role"] == "SUPPORT" and r["price"] < close),
        default=close,
    )
    upper = max(resistances) if resistances else min(
        (float(r["price"]) for r in mapped if r["role"] == "RESISTANCE" and r["price"] > close),
        default=close,
    )
    return lower, upper


def opening_context(
    mapping: dict, bars: list[Bar], opens: datetime, through: datetime, spot: float | None,
    evidence: list[Strike] | None = None,
) -> dict:
    """Rebuild the opening map's path from closes available at this scan."""
    completed = [b for b in bars if opens <= b.start < through]
    open_price = next((b.open for b in completed if b.start == opens), None)
    by_strike = {row.price: row for row in evidence or []}
    references = []
    for level, recorded in sorted(opening_references(mapping).items()):
        row = by_strike.get(level)
        for item in recorded:
            support = item["role"] == "SUPPORT"
            side = 1 if support else -1
            breaches = []
            outside = False
            for bar in completed:
                distance = side * (bar.close - level)
                if distance < 0 and not outside:
                    breaches.append(bar.start + MINUTE)
                if distance:
                    outside = distance < 0
            state = "PENDING_OPENING_CANDLE"
            if completed:
                if outside:
                    state = "BREACHED"
                elif breaches:
                    state = "RECLAIMED"
                else:
                    state = "ON_ORIGINAL_SIDE"
            reference = {
                "price": level, "preopen_role": item["role"], "close_status": state,
                "spot_distance": None if spot is None else round(spot - level, 2),
            }
            if breaches:
                reference["first_breach"] = breaches[0].isoformat()
                reference["last_breach"] = breaches[-1].isoformat()
            if row:
                reference.update(
                    current_call_oi=row.call.now.oi, current_put_oi=row.put.now.oi,
                    fresh_oi_for_original_role=row.fresh_support(side),
                )
            references.append(reference)
    return {"open": open_price, "prior_close": mapping["prior"][4],
            "active_opening_range": opening_band(mapping), "levels": references}


def preopen_turn(
    side: int, last: Bar, prior: Bar, spot: float, range_edge: float,
    balanced_history: bool, mapping: dict, grid: list[float], continuation: bool,
) -> Setup | None:
    """Recognize a price test followed by a confirmed move away from its zone."""
    latest_test = last.low if side == 1 else last.high
    prior_test = prior.low if side == 1 else prior.high
    prior_extreme = prior.high if side == 1 else prior.low
    observed_turns: list[Setup] = []
    mapped = opening_references(mapping)
    for level, references in mapped.items():
        # Once price has passed the next mapped level, the older test
        # cannot launch an entry. The new level needs its own confirmation.
        if any(side * (other - level) > 0 and side * (spot - other) > 0 for other in mapped):
            continue
        # A level can be tested from either side, including a lost floor
        # acting as resistance. Live chain confirmation comes before this.
        exit_edge = level + side * PREOPEN_ZONE_HALF_WIDTH
        approach_edge = level - side * PREOPEN_ZONE_HALF_WIDTH
        confirmation = (
            max((exit_edge, range_edge), key=lambda price: side * price)
            if balanced_history else exit_edge
        )
        if (
            directional_prices(side, last.close, exit_edge)
            and directional_prices(side, spot, confirmation)
        ):
            if (
                abs(latest_test - level) <= PREOPEN_ZONE_HALF_WIDTH
                and side * (prior.close - approach_edge) >= 0
            ):
                test_price, test_at = latest_test, last.start
            elif (
                abs(prior_test - level) <= PREOPEN_ZONE_HALF_WIDTH
                and side * (prior.close - approach_edge) >= 0
                and not directional_prices(side, prior.close, confirmation)
            ):
                test_price, test_at = prior_test, prior.start
            else:
                test_price = None
            if test_price is not None:
                role = "SUPPORT" if side == 1 else "RESISTANCE"
                kind = (
                    "PREOPEN_ZONE_TURN" if any(item["role"] == role for item in references)
                    else "PREOPEN_ZONE_ROLE_FLIP"
                )
                observed_turns.append(Setup(
                    side, level, test_price, test_at, kind, confirmation, test_price,
                ))
                continue

        # Preserve the established two-candle retest for wicks through the
        # level. A confirmed deep test can return through the centre.
        defended = min(latest_test, prior_test) if side == 1 else max(latest_test, prior_test)
        if (
            continuation
            and nearest(grid, level) == nearest(grid, latest_test) == nearest(grid, prior_test)
            and side * (defended - level) <= 0
            and all(directional_prices(side, price, level) for price in (prior.close, last.close, spot))
            and directional_prices(side, last.close, prior_extreme)
            and directional_prices(side, spot, range_edge)
        ):
            observed_turns.append(Setup(side, level, defended, prior.start, "PREOPEN_LEVEL_RETEST"))
    return max(observed_turns, key=lambda setup: side * setup.trigger, default=None)


def structure(
    side: int, bars: list[Bar], last_minute: Bar, spot: float,
    previous_spot: float | None, mapping: dict, grid: list[float], rows: list[Strike],
) -> Setup | None:
    if len(bars) < 2:
        return None
    last, prior = bars[-1], bars[-2]
    if prior.start + INTERVAL != last.start:
        return None
    baseline = prior.close if previous_spot is None else previous_spot
    continuation = all(
        directional_prices(side, newer, older)
        for newer, older in ((spot, baseline), (spot, last_minute.open),
                             (last.close, last.open), (last.close, prior.close))
    )
    low, high, origin = overlap_range(bars[:-1])
    edge = high if side == 1 else low
    start = min(baseline, prior.close) if side == 1 else max(baseline, prior.close)
    pivot_highs, pivot_lows = [], []
    for left, center, right in zip(bars[:-1], bars[1:-1], bars[2:-1]):
        if center.high > max(left.high, right.high):
            pivot_highs.append(center.high)
        if center.low < min(left.low, right.low):
            pivot_lows.append(center.low)
    balanced_history = bool(pivot_highs and pivot_lows)
    stop = last.low if side == 1 else last.high
    if continuation and directional_prices(side, spot, stop):
        # In a range with established swing boundaries, crossing a mapped level
        # inside the range is still an internal move. An opening transition can
        # act on a mapped level before both swing boundaries are established.
        known = {float(item["price"]) for item in mapping["levels"]}
        prior_touch = prior.high if side == 1 else prior.low
        crossed = [
            k for k in known
            if side * (start - k) <= 0 < side * (spot - k)
            and (
                not balanced_history
                or directional_prices(side, spot, edge) and side * (prior_touch - k) < 0
            )
        ]
        # Nearby closing-OI levels remain usable after the open. Their crossing
        # requires a completed close and fresh spot on the new side of the level.
        for nearby in mapping.get("nearby_levels", ()):
            price = float(nearby["price"])
            if price not in known and side * (start - price) <= 0 and all(
                directional_prices(side, observed, price) for observed in (last.close, spot)
            ):
                crossed.append(price)
        if crossed:
            trigger = max(crossed, key=lambda level: side * level)
            return Setup(side, trigger, stop, origin, "PREOPEN_LEVEL_BREAK")

        prior_extreme = float(mapping["prior"][2 if side == 1 else 3])
        if (
            side * (start - prior_extreme) <= 0
            and all(directional_prices(side, price, prior_extreme) for price in (last.close, spot))
            and directional_prices(side, spot, stop)
        ):
            return Setup(side, prior_extreme, stop, origin, "PREOPEN_PRIOR_EXTREME_BREAK")

    tested = preopen_turn(side, last, prior, spot, edge, balanced_history, mapping, grid, continuation)
    if tested:
        return tested
    if not continuation:
        return None

    crossed = []
    band_low, band_high = opening_band(mapping)
    # Keep mapped levels authoritative while spot is still trading inside
    # the opening band. Confirm a move outside on both close and fresh spot
    # before allowing a newly formed OI-supported structure.
    outside_low = spot < band_low and last.close < band_low
    outside_high = spot > band_high and last.close > band_high
    if not (outside_low or outside_high):
        return None
    if not any(
        (outside_low and row.price < band_low or outside_high and row.price > band_high)
        and side * row.dominance > 0 and row.fresh_support(side) > 0
        for row in rows
    ):
        return None
    before, after = (prior.high, last.low) if side == 1 else (prior.low, last.high)
    if directional_prices(side, after, before) and directional_prices(side, spot, before):
        # A completed bar separated from the preceding range is structural
        # continuation, even if an earlier session extreme is farther away.
        crossed.append(before)
    swing_prices = pivot_highs if side == 1 else pivot_lows
    overlap_edge = edge
    zone = nearest(grid, overlap_edge)
    same_zone = [k for k in swing_prices if nearest(grid, k) == zone]
    edge = max([overlap_edge, *same_zone], key=lambda k: side * k)
    if side * (start - edge) <= 0 and all(
        directional_prices(side, price, edge) for price in (last.close, spot)
    ):
        crossed.append(edge)
    kind = "POST_BREAK_OI_STRUCTURE"
    if not crossed:
        prior_test = prior.low if side == 1 else prior.high
        rejection_edge = prior.high if side == 1 else prior.low
        held = nearest(grid, prior_test)
        # A confirmed push away from two tests of one zone can trade when
        # the current quote clears the wider range, with the preceding
        # bar's extreme already cleared by a completed close.
        defended = min(stop, prior_test) if side == 1 else max(stop, prior_test)
        if (
            held != nearest(grid, stop)
            or side * (defended - held) < 0
            or directional_prices(side, last.close, overlap_edge)
            or not directional_prices(side, last.close, rejection_edge)
            or not directional_prices(side, spot, edge)
        ):
            return None
        crossed.append(edge)
        stop = defended
        kind = "POST_BREAK_OI_REJECTION"
    trigger = max(crossed, key=lambda level: side * level)
    if not directional_prices(side, spot, stop):
        return None
    return Setup(side, trigger, stop, origin, kind)


def live_oi_exits(side: int, spot: float, rows: list[Strike]) -> tuple[list[float], float | None]:
    """Take forward barriers and a defended adverse level from this scan."""
    targets, stops = [], []
    for row in rows:
        distance = side * (row.price - spot)
        dominance = side * row.dominance
        if distance > 0 and dominance < 0:
            targets.append(row.price)
        elif distance < 0 and row.fresh_support(side) > 0:
            own, other = row.legs(side)
            if dominance > 0 or (other.writing and own.premium_change > 0):
                stops.append(row.price)
    targets.sort(key=lambda level: side * level)
    return targets[:2], max(stops, key=lambda level: side * level) if stops else None


def defended_preopen_levels(side: int, target: float, rows: list[Strike], mapping: dict) -> list[float]:
    """Mapped barriers on the way to T1 whose defending OI lead is growing."""
    mapped = opening_references(mapping)
    role = "RESISTANCE" if side == 1 else "SUPPORT"
    defended = []
    for row in rows:
        if side * (row.price - target) > PREOPEN_ZONE_HALF_WIDTH or not any(
            level["role"] == role for level in mapped.get(row.price, ())
        ):
            continue
        defense, opposite = row.legs(side)
        added_defense = defense.now.oi - defense.before.oi
        added_opposite = opposite.now.oi - opposite.before.oi
        if defense.now.oi > opposite.now.oi and added_defense > max(0, added_opposite):
            defended.append(row.price)
    return defended


@dataclass(frozen=True)
class Scan:
    at: datetime
    through: datetime
    opens: datetime
    deadline: datetime
    bars: list[Bar]
    mapping: dict | None
    spot: dict | None
    vix: dict | None
    chain: Chain | None
    history: list[Chain]
    previous_spot: float | None


@dataclass(frozen=True)
class Idea:
    setup: Setup
    options: list[Strike]
    targets: list[float]
    stop: float
    window: list[float]
    diagnostics: list[dict]
    quote_boundary: float


def screen(scan: Scan) -> tuple[Idea | None, dict]:
    if scan.at >= instant(scan.at.date(), 15, 0) or scan.at >= scan.deadline:
        return None, {"decision": "ENTRY_CUTOFF"}
    if scan.through <= scan.opens:
        audit = {"decision": "COLLECTING_OPENING_BASELINE"}
        if scan.mapping:
            reading = read_quote(scan.spot, "last_price", scan.opens, scan.at)
            audit["opening_context"] = opening_context(
                scan.mapping, scan.bars, scan.opens, scan.through, reading.price if reading else None,
            )
        return None, audit
    if not scan.chain or not scan.mapping or scan.mapping.get("expiry") != scan.chain.expiry:
        return None, {"decision": "MISSING_OPENING_MAP_OR_CHAIN"}
    if not scan.through <= scan.chain.at <= scan.at < scan.through + INTERVAL:
        return None, {"decision": "STALE_CHAIN_OR_DISPATCH"}
    spot = read_quote(scan.spot, "last_price", scan.through, scan.at)
    vix = read_quote(scan.vix, "last_price", scan.through, scan.at)
    if not spot or not vix:
        return None, {"decision": "STALE_SPOT_OR_VIX"}
    step = number(scan.mapping["strike_step"], minimum=0.01)
    grid = scan.chain.grid
    window = option_window(grid, spot.price, step)
    if not window:
        return None, {"decision": "INCOMPLETE_SEVEN_STRIKE_CHAIN"}
    past = [
        item for item in scan.history
        if item.source == scan.chain.source and item.expiry == scan.chain.expiry
        and item.at.date() == scan.at.date() and item.at < scan.through
    ]
    same_slot = [c for c in past if c.at >= scan.through - INTERVAL]
    if not same_slot:
        return None, {"decision": "MISSING_PREVIOUS_CHAIN"}
    try:
        rows = movements(scan.chain, max(same_slot, key=lambda item: item.at), window)
    except ScannerError as error:
        return None, {"decision": str(error)}
    audit = {
        "spot": spot.price,
        "opening_context": opening_context(scan.mapping, scan.bars, scan.opens, scan.through, spot.price, rows),
        "window": [
            {
                "strike": row.price, "call_oi": row.call.now.oi, "put_oi": row.put.now.oi,
                "call_oi_change": row.call.oi_change, "put_oi_change": row.put.oi_change,
                "call_premium_change": row.call.premium_change, "put_premium_change": row.put.premium_change,
                "call_writing": row.call.writing, "put_writing": row.put.writing,
                "bullish_oi": row.fresh_support(1), "bearish_oi": row.fresh_support(-1),
            }
            for row in rows
        ],
    }
    writers = (any(row.call.writing for row in rows), any(row.put.writing for row in rows))
    if all(writers):
        return None, dict(audit, decision="TWO_SIDED_WRITING")
    # Both option legs must corroborate direction across the window, in
    # addition to the OI support checked on the strike selected below.
    calls = median(row.call.premium_change for row in rows)
    puts = median(row.put.premium_change for row in rows)
    side = 1 if calls > 0 > puts else -1 if puts > 0 > calls else 0
    if not side or writers[0 if side == 1 else 1]:
        return None, dict(audit, decision="OPPOSING_WRITING_OR_MIXED_PREMIUMS")
    audit["side"] = side
    # Use the seven levels to establish directional context before the
    # candidate test. Existing support/resistance contributes when a
    # multi-strike zone also shows fresh participation in that direction.
    defended_side = [
        row for row in rows if side * (spot.price - row.price) >= 0
    ]
    clusters: list[list[Strike]] = []
    current: list[Strike] = []
    for row in defended_side:
        if side * row.dominance > 0:
            current.append(row)
        elif current:
            clusters.append(current)
            current = []
    if current:
        clusters.append(current)
    corroborated = [
        group for group in clusters
        if len(group) > 1 and any(row.fresh_support(side) > 0 for row in group)
    ]
    chain_flow = median(row.fresh_support(side) for row in rows)
    audit["chain_oi_confirmation"] = {
        "median_fresh_support": chain_flow,
        "defended_zones": [[row.price for row in group] for group in corroborated],
    }
    if chain_flow <= 0 and not corroborated:
        return None, dict(audit, decision="NO_DIRECTIONAL_CHAIN_OI")
    bars = candles3([b for b in scan.bars if b.start < scan.through], scan.opens)
    if not bars or bars[-1].start + INTERVAL != scan.through or scan.bars[-1].start + MINUTE != scan.through:
        return None, dict(audit, decision="MISSING_COMPLETED_BAR")
    setup = structure(side, bars, scan.bars[-1], spot.price, scan.previous_spot, scan.mapping, grid, rows)
    if not setup:
        return None, dict(audit, decision="NO_STRUCTURAL_BREAK")
    checks, eligible = [], []
    for k in itm(window, side):
        row = rows[window.index(k)]
        own, other = row.legs(side)
        floor = support_floor(rows, past, row.price, side)
        reasons = []
        if other.now.oi <= own.now.oi:
            reasons.append("NO_ABSOLUTE_OI_ADVANTAGE")
        if side * row.dominance < floor:
            reasons.append("BELOW_DYNAMIC_OI_FLOOR")
        if row.fresh_support(side) <= 0:
            reasons.append("NO_FRESH_OI_SUPPORT")
        if own.premium_change <= 0:
            reasons.append("NO_CONTRACT_PREMIUM_EXPANSION")
        if not reasons:
            eligible.append(row)
        checks.append({
            "strike": row.price, "gap": other.now.oi - own.now.oi, "floor": floor,
            "relative_oi": side * row.dominance, "fresh_oi": row.fresh_support(side), "failures": reasons,
        })
    targets, stop = live_oi_exits(side, spot.price, rows)
    audit.update(
        candidates=checks, targets=targets, trigger=setup.trigger,
        setup_invalidation=setup.invalidation, invalidation=stop, structure_source=setup.kind,
        target_sources=["LIVE_OI"] * len(targets), stop_source="LIVE_OI" if stop is not None else None,
    )
    if setup.test_price is not None:
        audit["preopen_zone_test"] = {
            "level": setup.trigger, "observed_extreme": setup.test_price,
            "width": PREOPEN_ZONE_HALF_WIDTH, "confirmation_price": setup.entry_boundary,
        }
    if not eligible:
        return None, dict(audit, decision="NO_ELIGIBLE_STRIKE")
    if len(targets) != 2:
        return None, dict(audit, decision="TWO_LIVE_OI_TARGETS_UNAVAILABLE")
    if stop is None:
        return None, dict(audit, decision="NO_DEFENDED_LIVE_OI_STOP")
    levels = defended_preopen_levels(side, targets[0], rows, scan.mapping)
    if levels:
        uncleared = [level for level in levels if not all(
            directional_prices(side, price, level + side * PREOPEN_ZONE_HALF_WIDTH)
            for price in (bars[-1].close, spot.price)
        )]
        if uncleared:
            return None, dict(audit, decision="DEFENDED_PREOPEN_LEVEL_BEFORE_TARGET",
                              blocking_preopen_levels=uncleared)
        audit["cleared_preopen_levels"] = levels
    quote_boundary = max(
        [setup.entry_boundary, *(level + side * PREOPEN_ZONE_HALF_WIDTH for level in levels)],
        key=lambda price: side * price,
    )
    return Idea(setup, eligible, targets, stop, window, checks, quote_boundary), dict(
        audit, decision="WAITING_FOR_REFRESH",
    )


def implied_move(spot: float, volatility: float, minutes: float) -> float:
    return spot * volatility / 100 * math.sqrt(minutes / (TRADING_DAYS * EXCHANGE_MINUTES))


def price_risk(
    scan: Scan, idea: Idea, option: Option, spot: float, bid: float, ask: float,
    vix: float, at: datetime, cost: float,
) -> tuple[dict | None, str | None]:
    if None in (option.delta, option.gamma, option.theta, option.iv, option.volume):
        return None, "MISSING_GREEKS_OR_VOLUME"
    side = idea.setup.side
    delta = side * option.delta
    gamma, theta, iv = option.gamma, option.theta, option.iv
    if not 0 < delta <= 1 or gamma < 0 or theta > 0 or iv <= 0:
        return None, "INVALID_GREEKS"
    if not 0 < bid <= ask or option.lot <= 0 or option.volume < option.lot:
        return None, "INVALID_SPREAD_OR_VOLUME"
    time_left = (scan.deadline - at) / MINUTE
    if time_left < INTERVAL / MINUTE:
        return None, "SESSION_TOO_SHORT"
    d1, d2 = (side * (level - spot) for level in idea.targets)
    if not 0 < d1 < d2:
        return None, "TARGET_ALREADY_REACHED"
    market_move = implied_move(spot, vix, time_left)
    if d2 > market_move:
        return None, "T2_OUTSIDE_REMAINING_MARKET_MOVE"
    shock = min(
        side * (spot - idea.stop),
        implied_move(spot, max(iv, vix), INTERVAL / MINUTE),
    )
    trail_distance = min(shock, delta / gamma) if gamma else shock
    modeled_loss = delta * trail_distance - gamma * trail_distance ** 2 / 2
    trail = round(max(MIN_TRAIL, min(MAX_TRAIL, modeled_loss)), 2)
    spread = ask - bid
    net_risk = trail + spread + cost
    rewards = []
    for distance in (d1, d2):
        elapsed = max(INTERVAL / MINUTE, time_left * (distance / market_move) ** 2)
        theta_cost = abs(theta) * elapsed / EXCHANGE_MINUTES
        rewards.append(delta * distance - theta_cost - spread - cost)
    rr = rewards[0] / net_risk
    evidence = {"rr": rr, "trail": trail, "reward_at_t1": rewards[0], "reward_at_t2": rewards[1]}
    if bid <= trail or rr < MIN_RR or rewards[1] <= rewards[0]:
        return evidence, "INADEQUATE_NET_REWARD"
    return evidence, None


Refresh = Callable[[list[str]], tuple[dict, datetime]]


def decide(scan: Scan, refresh: Refresh | None, cost: float) -> dict:
    idea, audit = screen(scan)
    if idea is None or refresh is None:
        return audit
    contracts = [row.legs(idea.setup.side)[0] for row in idea.options]
    try:
        quotes, now = refresh([INDEX, *(leg.now.key for leg in contracts)])
    except ScannerError as error:
        return dict(audit, decision=str(error))
    audit["refresh"] = {"at": now.isoformat(), "quotes": quotes}
    if now >= min(scan.through + INTERVAL, scan.deadline, instant(now.date(), 15, 0)):
        return dict(audit, decision="REFRESH_OUTSIDE_SCAN")
    initial = read_quote(scan.spot, "last_price", scan.through, scan.at)
    fresh = read_quote(quotes.get(INDEX), "last_price", max(scan.through, now - MINUTE), now)
    vix = read_quote(scan.vix, "last_price", max(scan.through, now - MINUTE), now)
    side = idea.setup.side
    if (
        not compare(fresh, initial) or not vix or now - scan.chain.at > MINUTE
        or not directional_prices(side, fresh.price, idea.quote_boundary)
        or not directional_prices(side, fresh.price, idea.setup.invalidation)
        or not directional_prices(side, fresh.price, idea.stop)
        or option_window(scan.chain.grid, fresh.price, scan.mapping["strike_step"]) != idea.window
    ):
        return dict(audit, decision="REFRESH_INVALIDATES_SETUP")
    ranked = []
    for row in idea.options:
        leg = row.legs(side)[0]
        contract = leg.now
        details = next(c for c in idea.diagnostics if c["strike"] == row.price)
        lower = max(scan.through, now - MINUTE)
        bid = read_quote(quotes.get(contract.key), "bid", lower, now)
        ask = read_quote(quotes.get(contract.key), "ask", lower, now)
        if not bid or not ask:
            details["failures"].append("MISSING_FRESH_OPTION_QUOTE")
            continue
        # Require retained, executable expansion after the spread. The last
        # chain trade is evidence of direction, never a floor for the ask.
        if bid.price - leg.before.last <= ask.price - bid.price:
            details["failures"].append("EXPANSION_NOT_EXECUTABLE")
            continue
        model, failure = price_risk(scan, idea, contract, fresh.price, bid.price, ask.price, vix.price, now, cost)
        if model:
            details.update(model)
        if failure:
            details["failures"].append(failure)
            continue
        ranked.append((details, contract, bid.price, ask.price))
    if not ranked:
        missing = {"MISSING_FRESH_OPTION_QUOTE", "MISSING_GREEKS_OR_VOLUME", "INVALID_GREEKS"}
        incomplete = any(missing.intersection(x["failures"]) for x in idea.diagnostics)
        return dict(audit, decision="INCOMPLETE_REFRESH" if incomplete else "QUOTE_OR_RISK_REJECTED")
    details, option, bid, ask = max(
        ranked, key=lambda item: (
            item[0]["gap"], item[0]["relative_oi"], item[0]["fresh_oi"],
            item[0]["rr"], -((item[3] - item[2]) / item[3]), item[1].volume,
            side * item[1].delta,
        ),
    )
    position = {
        "id": f"{scan.through.isoformat()}:{side}",
        "strategy": 148, "opened_at": now.isoformat(), "monitored_through": scan.through.isoformat(),
        "instrument_key": option.key, "instrument_type": option.leg, "expiry": scan.chain.expiry,
        "strike": option.strike, "strike_price": option.strike, "lot_size": option.lot,
        "side": side, "scenario": idea.setup.kind, "level": idea.setup.trigger,
        "entry_spot": fresh.price, "entry_ask": ask, "premium_stop": round(ask - details["trail"], 2),
        "stop": idea.stop, "stop_source": "LIVE_OI", "peak": ask, "trail": details["trail"],
        "target": idea.targets[0], "target2": idea.targets[1], "reward_risk": details["rr"],
        "iv": option.iv, "vix": vix.price, "fraction": 1.0, "target1_hit": False,
        "structure_at": idea.setup.origin.isoformat(),
    }
    return dict(audit, decision="ENTRY", selected_position=position)


# Provider and persistence boundary. Live and replay call decide() with the
# same units, time ordering and contract identity checks.
CHAIN_COLUMNS = (
    "instrument_key", "strike", "side", "lot_size", "oi", "ltp", "bid", "ask",
    "volume", "iv", "delta", "gamma", "theta",
)
FAILOVER_DECISIONS = {
    "MISSING_OPENING_MAP_OR_CHAIN", "STALE_CHAIN_OR_DISPATCH", "STALE_SPOT_OR_VIX",
    "INCOMPLETE_SEVEN_STRIKE_CHAIN", "MISSING_PREVIOUS_CHAIN", "UNMATCHED_OI_OR_PREMIUM",
    "MISSING_COMPLETED_BAR", "PROVIDER_REFRESH_UNAVAILABLE", "REFRESH_INVALIDATES_SETUP", "INCOMPLETE_REFRESH",
}


def quote_fields(row: dict) -> dict:
    return {k: row[k] for k in ("timestamp", "last_price", "bid", "ask") if k in row}


class Feed:
    """Verified contract directory, option chain, candle and level-one reads."""

    def __init__(self, endpoint: str, token: str, source: str):
        location = urlsplit(endpoint)
        if (
            location.scheme != "https" or not location.hostname or location.username
            or location.password or location.query or location.fragment
            or not token or any(c in token for c in "\r\n")
        ):
            raise ScannerError(f"{source}_CONFIGURATION_INVALID")
        self.endpoint = endpoint.rstrip("/")
        self.token = token
        self.source = source

    def get(self, path: str, params: dict | None = None):
        address = self.endpoint + path + (f"?{urlencode(params)}" if params else "")
        request = Request(address, headers={
            "Accept": "application/json", "Authorization": f"Bearer {self.token}",
            "User-Agent": f"nifty-scanner/{VERSION}",
        })
        class NoRedirect(HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None

        try:
            with build_opener(NoRedirect()).open(request, timeout=7) as response:
                data = json.load(response)
        except HTTPError as error:
            raise ScannerError(f"{self.source}_HTTP_{error.code}") from None
        except (URLError, OSError, ValueError):
            raise ScannerError(f"{self.source}_RESPONSE_UNAVAILABLE") from None
        if not isinstance(data, dict) or data.get("status") != "success" or "data" not in data:
            raise ScannerError(f"{self.source}_INVALID_RESPONSE")
        return data["data"]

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
            strike, lot = optional(row.get("strike_price"), minimum=0.01), optional(row.get("lot_size"), minimum=1)
            if expiry >= day and strike and lot and lot.is_integer() and row.get("instrument_key"):
                rows.append({
                    "expiry": expiry.isoformat(), "side": row["instrument_type"], "strike": strike,
                    "lot_size": int(lot), "instrument_key": row["instrument_key"],
                })
        if not rows:
            raise ScannerError("NO_LISTED_NIFTY_EXPIRY")
        expiry = min(r["expiry"] for r in rows)
        return expiry, [r for r in rows if r["expiry"] == expiry]

    def chain(self, expiry: str, contracts: list[dict], clock: Callable[[], datetime]) -> dict:
        listed = {r["instrument_key"]: r for r in contracts}
        payload = self.get("/v2/option/chain", {"instrument_key": INDEX, "expiry_date": expiry})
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
                    **contract, "oi": optional(market.get("oi"), minimum=0), "ltp": optional(market.get("ltp"), minimum=0.01),
                    "bid": optional(market.get("bid_price"), minimum=0.01),
                    "ask": optional(market.get("ask_price"), minimum=0.01),
                    "volume": optional(market.get("volume"), minimum=0),
                    **{k: optional(greeks.get(k)) for k in ("iv", "delta", "theta", "gamma")},
                }
        if not rows:
            raise ScannerError("EMPTY_CHAIN")
        return {
            "source": self.source, "expiry": expiry, "received_at": clock().isoformat(),
            "columns": list(CHAIN_COLUMNS),
            "rows": [[row[k] for k in CHAIN_COLUMNS] for key, row in rows.items() if key not in duplicates],
        }

    def quotes(self, keys: list[str]) -> dict:
        data = self.get("/v2/market-quote/quotes", {"instrument_key": ",".join(dict.fromkeys(keys))})
        result = {}
        for row in data.values():
            key = row.get("instrument_token")
            if key not in keys or row.get("timestamp") is None:
                continue
            if key in {INDEX, VIX}:
                price = optional(row.get("last_price"), minimum=0.01)
                quote_data = {"last_price": price}
            else:
                depth = row.get("depth") or {}
                quote_data = {
                    label: optional(entries[0].get("price"), minimum=0.01) if entries else None
                    for label, entries in (("bid", depth.get("buy")), ("ask", depth.get("sell")))
                }
            result[key] = {
                name: value for name, value in {"timestamp": row["timestamp"], **quote_data}.items()
                if value is not None
            }
        return result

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
            self.historical(INDEX, "days/1", prior_day, prior_day), instant(today, 0, 0),
        )
        if not candles or candles[-1].start.date() != prior_day:
            raise ScannerError("LATEST_PRIOR_INDEX_CANDLE_MISSING")
        prior = candles[-1]
        opens, closes = prior_session
        grid = sorted({r["strike"] for r in listed})
        step = min((b - a for a, b in zip(grid, grid[1:])), default=0)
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
            for row, values in data if closes - MINUTE in values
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
                    available.append({
                        "price": row["strike"], "side": leg, "role": role, "opening_oi": start,
                        "closing_oi": end, "change": end - start if start is not None else None,
                    })
            if not available:
                raise ScannerError("PRIOR_OPTION_OI_UNAVAILABLE")
            primary = sorted(available, key=lambda x: (-x["closing_oi"], abs(x["price"] - prior.close), x["price"]))[:2]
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
                nearby.append({
                    "price": price, "role": "SUPPORT" if support else "RESISTANCE",
                    "side": "PE" if support else "CE", "closing_oi": max(call, put),
                    "opposite_closing_oi": min(call, put),
                })
        return {
            "session": prior_day.isoformat(), "expiry": expiry, "prior": prior.serialize(),
            "strike_step": step, "levels": levels, "nearby_levels": nearby, "missing": missing,
        }


def queue(state: dict, kind: str, position: dict, at: datetime, reason: str, **details) -> None:
    identifier = f"{kind}:{position['id']}"
    if kind == "SL_REVISED":
        identifier += f":{details['observed_at']}"
    key = sha256(identifier.encode()).hexdigest()[:24]
    if all(event["id"] != key for event in state["outbox"]):
        state["outbox"].append({
            "id": key, "kind": kind, "reason": reason, "created_at": at.isoformat(),
            "position": copy.deepcopy(position), "status": "PENDING", **details,
        })


def close_position(state: dict, at: datetime, reason: str, **details) -> dict:
    position = state["position"]
    queue(state, "EXIT", position, at, reason, **details)
    state["position"] = None
    state.setdefault("redesign_direction_exits", {})[str(position["side"])] = details.get(
        "observed_at", at.isoformat(),
    )
    return {"action": "EXIT", "reason": reason, "position_id": position["id"], **details}


def manage(
    state: dict, spot: list[Bar], premium: list[Bar], through: datetime, at: datetime,
    deadline: datetime,
) -> dict:
    position = state["position"]
    if not position:
        return {"action": "NONE"}
    if at >= deadline or timestamp(position["opened_at"]).date() != at.date():
        return close_position(state, at, "SESSION_EXIT")
    if position.get("strategy") not in (147, 148):
        raise ScannerError("OLDER_POSITION_REQUIRES_HANDOFF")
    spots = {b.start + MINUTE: b.close for b in spot}
    prices = {b.start + MINUTE: b.close for b in premium if b.volume > 0}
    seen = timestamp(position["monitored_through"])
    side = int(position["side"])
    while seen + INTERVAL <= through:
        slot = seen + INTERVAL
        value, price = spots.get(slot), prices.get(slot)
        if not value or not price:
            # An unavailable side does not hide an observed protective exit.
            for observed in dict.fromkeys((slot, through)):
                value, price = spots.get(observed), prices.get(observed)
                reason = exit_reason(position, side, value, price)
                if reason:
                    return close_position(state, at, reason, observed_at=observed.isoformat(),
                                          spot=value, premium=price, gap_from=slot.isoformat())
            return {"action": "DATA_GAP", "missing_at": slot.isoformat()}
        evidence = {"observed_at": slot.isoformat(), "spot": value, "premium": price}
        reason = exit_reason(position, side, value, price)
        if reason:
            return close_position(state, at, reason, **evidence)
        prior_stop = position["premium_stop"]
        position["peak"] = max(position["peak"], price)
        position["premium_stop"] = max(prior_stop, round(position["peak"] - position["trail"], 2))
        position["monitored_through"] = slot.isoformat()
        if side * (value - position["target"]) >= 0 and not position["target1_hit"]:
            position.update(target1_hit=True, target2_active_at=slot.isoformat(), fraction=0.5)
            queue(state, "T1", position, at, "FIRST_OBJECTIVE", **evidence)
        elif position["premium_stop"] > prior_stop and slot == through:
            queue(state, "SL_REVISED", position, at, "PREMIUM_TRAIL", **evidence)
        seen = slot
    return {"action": "HOLD", "stop": position["premium_stop"], "fraction": position["fraction"]}


def exit_reason(position: dict, side: int, spot: float | None, premium: float | None) -> str | None:
    if premium is not None and premium <= position["premium_stop"]:
        return "PREMIUM_STOP"
    if spot is not None:
        if side * (spot - position["stop"]) <= 0:
            return "STRUCTURAL_STOP"
        if side * (spot - position["target2"]) >= 0:
            return "T2_REACHED"
    return None


def load(path: Path, today: date) -> dict:
    if not path.exists():
        return {"version": STATE_SCHEMA, "day": today.isoformat(), "position": None, "outbox": []}
    state = json.loads(path.read_text())
    if state.get("version") != STATE_SCHEMA or any(k not in state for k in ("day", "position", "outbox")):
        raise ScannerError("STATE_SCHEMA_OR_FIELDS_INVALID")
    if state["day"] != today.isoformat():
        # Preserve open positions, unresolved alerts, and the saved pre-open
        # map when it was created for this session.
        for name in ("redesign_chains", "redesign_spot", "redesign_last_slot", "redesign_direction_exits"):
            state.pop(name, None)
        state["day"] = today.isoformat()
        state["outbox"] = [r for r in state["outbox"] if r["status"] not in {"SENT", "EXPIRED"}]
    return state


def save(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path_temp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, prefix=f".{path.name}.", delete=False) as file:
            path_temp = Path(file.name)
            json.dump(state, file, separators=(",", ":"), allow_nan=False)
            file.flush()
            os.fsync(file.fileno())
        path_temp.replace(path)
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


def compact_chain(capture: dict) -> dict:
    fields = ("instrument_key", "strike", "side", "lot_size", "oi", "ltp")
    indexes = [capture["columns"].index(field) for field in fields]
    return {
        **{key: capture[key] for key in ("source", "expiry", "received_at")},
        "columns": list(fields),
        "rows": [[row[i] for i in indexes] for row in capture["rows"]],
    }


def inherited_baseline(state: dict, source: str, expiry: str, listed: list[dict], through: datetime) -> list[Chain]:
    directory = {row["instrument_key"]: row for row in listed}
    history = []
    for sample in state.get("samples", ()):
        if sample.get("source", "UPSTOX") != source or sample["expiry"] != expiry:
            continue
        at = timestamp(sample["received_at"])
        if at.date() != through.date() or at >= through:
            continue
        rows = []
        for label, (key, oi) in sample["legs"].items():
            if key in directory:
                rows.append({**directory[key], "oi": oi, "ltp": sample.get("premiums", {}).get(label)})
        history.append(Chain.read({"source": source, "expiry": expiry, "received_at": at.isoformat(), "rows": rows}))
    return history


def live_frame(
    state: dict, feed: Feed, opens: datetime, closes: datetime, through: datetime,
    day: date, clock: Callable[[], datetime], allow_entry: bool, cost: float,
) -> dict:
    expiry, listed = feed.contracts(day)
    mapping = select_provider_map(state, feed, day, expiry, listed)
    with ThreadPoolExecutor(max_workers=3) as pool:
        candles = pool.submit(feed.candles, INDEX)
        capture = pool.submit(feed.chain, expiry, listed, clock)
        indices = pool.submit(quote_snapshot, feed, [INDEX, VIX], clock)
        raw, chain_record = candles.result(), capture.result()
        index_quotes, _ = indices.result()
    bars = parse_bars(raw, through, opens)
    chain = Chain.read(chain_record)
    source_rows = state.setdefault("redesign_chains", {}).setdefault(feed.source, [])
    history = [Chain.read(item) for item in source_rows if timestamp(item["received_at"]) < through]
    history.extend(
        sample for sample in inherited_baseline(state, feed.source, expiry, listed, through)
        if not history or sample.at < history[0].at
    )
    at = clock()
    spot, vix = (index_quotes.get(name) for name in (INDEX, VIX))
    previous_spot = state.setdefault("redesign_spot", {}).get(feed.source)
    scan = Scan(
        at, through, opens, min(closes, instant(day, 15, 15)), bars, mapping, spot, vix,
        chain, history, previous_spot,
    )
    if through <= chain.at < through + INTERVAL:
        # Keep the first accepted snapshot per slot as the fresh-OI baseline.
        if not source_rows or timestamp(source_rows[-1]["received_at"]) < through:
            source_rows.append(compact_chain(chain_record))
            if quoted_spot := read_quote(spot, "last_price", through, at):
                state["redesign_spot"][feed.source] = quoted_spot.price
    if allow_entry:
        decision = decide(scan, lambda keys: quote_snapshot(feed, keys, clock), cost)
    else:
        decision = {"decision": "POSITION_OPEN" if state["position"] else "POSITION_EXIT_RECONCILIATION"}
    decision["replay"] = {
        "opens": opens.isoformat(), "through": through.isoformat(), "decision_at": at.isoformat(),
        "deadline": scan.deadline.isoformat(), "opening_map": mapping,
        "chain": chain_record, "spot": spot, "india_vix": vix,
        "spot_minutes": [b.serialize() for b in bars], "previous_spot": previous_spot,
    }
    if allow_entry and through < instant(day, 15, 0) and (current := read_quote(spot, "last_price", through, at)):
        window = option_window(chain.grid, current.price, mapping["strike_step"])
        if window and clock() < through + INTERVAL:
            comparison_keys = [
                chain.legs[(strike, leg)].key
                for side, leg in ((1, "CE"), (-1, "PE")) for strike in itm(window, side)
            ]
            try:
                captured, captured_at = quote_snapshot(feed, [INDEX, *comparison_keys], clock)
                if captured_at < through + INTERVAL:
                    decision["replay"]["comparison_quotes"] = {
                        "received_at": captured_at.isoformat(), "quotes": captured, "within_slot": True,
                    }
            except ScannerError as error:
                decision["replay"]["comparison_error"] = str(error)
    return decision


def get_feeds() -> list[Feed]:
    feeds = []
    token = os.environ.get("UPSTOX_ANALYTICS_TOKEN")
    if token:
        feeds.append(Feed("https://api.upstox.com", token, "UPSTOX"))
    endpoint, token = os.environ.get("NSE_GATEWAY_URL"), os.environ.get("NSE_GATEWAY_TOKEN")
    if endpoint and token:
        feeds.append(Feed(endpoint, token, "NSE_LICENSED"))
    if not feeds:
        raise ScannerError("MARKET_DATA_PROVIDER_NOT_CONFIGURED")
    return feeds


def live(state: dict, preopen: bool, clock: Callable[[], datetime], cost: float) -> dict:
    start = clock()
    day = start.date()
    if state["position"] and (start >= instant(day, 15, 15) or timestamp(state["position"]["opened_at"]).date() != day):
        return {"decision": "POSITION_CLOSED", "position_action": close_position(state, start, "SESSION_EXIT")}
    if not preopen and start >= instant(day, 15, 15):
        return {"decision": "SESSION_ENDED"}
    if not preopen and start >= instant(day, 15, 0) and not state["position"]:
        return {"decision": "ENTRY_CUTOFF"}
    feeds = get_feeds()
    errors = {}
    session = None
    calendar_known = False
    for feed in feeds:
        try:
            session = feed.session(day)
            calendar_known = True
            if session:
                break
        except (ScannerError, ValueError, KeyError, TypeError) as error:
            errors[feed.source] = str(error)
    if not session:
        return {"decision": "NO_EXCHANGE_SESSION" if calendar_known else "CALENDAR_UNAVAILABLE", "errors": errors}
    opens, closes = session
    if preopen:
        for feed in feeds:
            try:
                expiry, listed = feed.contracts(day)
                mapping = select_provider_map(state, feed, day, expiry, listed)
                return {"decision": "OPENING_MAP_SAVED", "provider": feed.source, "opening_map": mapping}
            except (ScannerError, ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
                errors[feed.source] = str(error)
        return {"decision": "OPENING_MAP_UNAVAILABLE", "errors": errors}
    if not opens <= start < closes:
        return {"decision": "OUTSIDE_SESSION", "errors": errors}
    through = opens + (start - opens) // INTERVAL * INTERVAL
    if state.get("redesign_last_slot", "") >= through.isoformat():
        return {"decision": "DUPLICATE_SCAN", "through": through.isoformat()}

    prior_position = copy.deepcopy(state["position"])
    management = {"action": "NONE"}
    observed_closes = []
    if prior_position:
        for feed in feeds:
            try:
                bars = parse_bars(feed.candles(INDEX), through, opens)
                option_bars = parse_bars(feed.candles(prior_position["instrument_key"]), through, opens)
                management = manage(state, bars, option_bars, through, clock(), min(closes, instant(day, 15, 15)))
                observed_closes = [
                    {"at": (b.start + MINUTE).isoformat(), "close": b.close, "volume": b.volume}
                    for b in option_bars if b.start + MINUTE > timestamp(prior_position["monitored_through"])
                ]
                if management["action"] != "DATA_GAP":
                    break
            except (ScannerError, ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
                errors[f"{feed.source}_management"] = str(error)
                management = {"action": "DATA_GAP"}
    allow_entry = not state["position"] and (
        management["action"] != "EXIT" or management.get("observed_at") == through.isoformat()
        and not management.get("gap_from")
    )
    selected, attempts = None, []
    # Keep both providers' observations current. Their OI baselines are
    # isolated by source and cannot be spliced during failover.
    for feed in feeds:
        try:
            result = live_frame(state, feed, opens, closes, through, day, clock, allow_entry and selected is None, cost)
        except (ScannerError, ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
            errors[feed.source] = str(error)
            continue
        result["provider"] = feed.source
        attempts.append(result)
        if selected is None and result["decision"] not in FAILOVER_DECISIONS:
            selected = result
    result = selected or (attempts[-1] if attempts else {"decision": "MARKET_DATA_UNAVAILABLE"})
    if position := result.get("selected_position"):
        # Repeat entry after a stop requires a new structure, and a same-slot
        # exit can be followed only by an independent opposite break.
        direction = str(position["side"])
        exit_at = (state.get("redesign_direction_exits") or {}).get(direction) or (
            state.get("direction_exits") or {}
        ).get(direction)
        same_slot_side = management["action"] == "EXIT" and position["side"] == prior_position["side"]
        if same_slot_side or exit_at and position["structure_at"] <= exit_at:
            result.pop("selected_position")
            result["decision"] = "FRESH_STRUCTURE_REQUIRED"
        else:
            state["position"] = position
            queue(state, "ENTRY", position, clock(), position["scenario"])
    if management["action"] == "DATA_GAP":
        result["decision"] = "POSITION_EVENT_UNRESOLVED"
    elif management["action"] == "EXIT" and result["decision"] != "ENTRY":
        result["next_setup_decision"] = result["decision"]
        result["decision"] = "POSITION_CLOSED"
    if result["decision"] not in FAILOVER_DECISIONS | {"MARKET_DATA_UNAVAILABLE", "POSITION_EVENT_UNRESOLVED"}:
        state["redesign_last_slot"] = through.isoformat()
    if "replay" in result:
        result["replay"].update(position_before=prior_position, position_closes=observed_closes)
    return {
        **result, "position_action": management, "errors": errors,
        "provider_attempts": [attempt for attempt in attempts if attempt is not result],
    }


def stage_alerts(state: dict, token: str, now: datetime, arm: bool) -> int:
    count = 0
    for item in state["outbox"]:
        if arm:
            if item.get("status") == "CLAIMED" and item.get("claim") == token:
                item.update(
                    status="DELIVERY_UNCERTAIN", attempted_at=now.isoformat(),
                    smtp_stage="ARMED_NO_NETWORK",
                )
                count += 1
            continue
        if item.get("status") not in ("PENDING", "CLAIMED") or item.get("attempted_at"):
            continue
        if item.get("kind") == "ENTRY" and (
            not state["position"] or state["position"]["id"] != item["position"]["id"]
            or now >= instant(now.date(), 15, 0)
            or now - timestamp(item["created_at"]) > INTERVAL
        ):
            item["status"] = "EXPIRED"
            continue
        item.update(status="CLAIMED", claim=token)
        count += 1
    return count


def delivery_message(item: dict, sender: str, recipient: str) -> EmailMessage:
    p = item["position"]
    fields = (
        ("Spot at entry", "entry_spot"), ("Entry ask", "entry_ask"),
        ("Spot stop", "stop"), ("Premium stop", "premium_stop"),
        ("Spot T1", "target"), ("Spot T2", "target2"), ("Net reward to risk", "reward_risk"),
        ("India VIX", "vix"), ("Option IV", "iv"), ("Remaining fraction", "fraction"),
    )
    lines = [item["kind"], item["reason"], f"Position {p['id']}", f"Expiry {p.get('expiry', 'unavailable')}"]
    lines.extend(f"{label} {p[field]}" for label, field in fields if field in p)
    lines.extend(f"{name} {item[name]}" for name in ("observed_at", "spot", "premium") if name in item)
    message = EmailMessage()
    message["From"], message["To"] = sender, recipient
    message["Message-ID"] = f"<{item['id']}@{sender.rsplit('@', 1)[-1]}>"
    message["Subject"] = f"NIFTY {p['strike']:g} {p['instrument_type']} {item['kind']}"
    message.set_content("\n".join(lines))
    return message


def deliver(state: dict, path: Path, token: str) -> int:
    ready = [
        item for item in state["outbox"]
        if item.get("claim") == token and item.get("status") == "DELIVERY_UNCERTAIN"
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
        message = delivery_message(item, sender, recipient)
        # Persist this marker locally as well as the previously committed
        # uncertain state. A failed persistence step cannot cause a resend.
        item["smtp_stage"] = "LOCAL_SEND_STARTED"
        save(path, state)
        try:
            with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=20, context=ssl.create_default_context()) as smtp:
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
    for name in ("market_state_v120_3.json", "market_state_v141_live.json", "market_state_v142_live.json",
                 "market_state_v144_live.json"):
        other = path.with_name(name)
        if not other.exists():
            continue
        old = json.loads(other.read_text())
        if old.get("position") or any(
            event.get("status") in {"PENDING", "CLAIMED", "DELIVERY_UNCERTAIN"} for event in old.get("outbox", [])
        ):
            raise ScannerError(f"UNRESOLVED_LEGACY_STATE {name}")


def record_audit(log: Path, record: dict) -> None:
    log.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(record, separators=(",", ":"), allow_nan=False)
    with log.open("a", encoding="utf-8") as stream:
        stream.write(encoded + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def closing_review(log: Path, deadline: datetime) -> dict:
    from collections import Counter

    reasons = Counter()
    candidates, closes = [], {}
    invalid = 0
    if not log.exists():
        return {"scan_outcomes": {}, "spot_target_reviews": []}
    with log.open(encoding="utf-8") as file:
        for line in file:
            try:
                row = json.loads(line)
            except ValueError:
                invalid += 1
                continue
            if "end_of_day" in row:
                continue
            outcome = row.get("next_setup_decision", row["decision"])
            reasons[outcome] += 1
            replay = row.get("replay", {})
            for bar in replay.get("spot_minutes", ()):
                at = timestamp(bar[0]) + MINUTE
                if at <= deadline:
                    closes.setdefault(at, float(bar[4]))
            if row.get("targets") and row.get("invalidation") is not None and outcome != "ENTRY":
                candidates.append((timestamp(replay.get("decision_at", row["at"])), row, outcome))
    reviews = []
    tape = sorted(closes.items())
    for at, row, outcome in candidates:
        side = row["side"]
        for observed, spot in tape:
            if observed <= at:
                continue
            if side * (spot - row["invalidation"]) <= 0:
                break
            if side * (spot - row["targets"][0]) >= 0:
                reviews.append({
                    "scan_at": at.isoformat(), "reason": outcome, "target": row["targets"][0],
                    "target_observed_at": observed.isoformat(),
                })
                break
    return {
        "scan_outcomes": dict(reasons), "spot_target_reviews": reviews, "unreadable_lines": invalid,
        "basis": "Recorded spot closes before cutoff, without inferred option fills or stops",
    }


def replay(path: Path, use_comparison: bool, cost: float) -> int:
    """Evaluate recorded opportunities at their original decision times."""
    history: list[Chain] = []
    previous_spot = {}
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            capture = row.get("replay")
            if not capture:
                continue
            decision_at = capture.get("decision_at") or row.get("entry_checked_at")
            if not decision_at:
                raise ScannerError("NO_CAPTURED_DECISION_TIME")
            at, through, opens, deadline = map(
                timestamp, (decision_at, capture["through"], capture["opens"], capture["deadline"]),
            )
            chain = Chain.read(capture["chain"]) if capture["chain"] else None
            source = chain.source if chain else None
            primary = row.get("refresh") or row.get("quote_check") or {}
            comparison = capture.get("comparison_quotes") or {}
            quote_basis = "MISSING_FINAL_QUOTE"
            refresh = None
            if primary.get("quotes"):
                chosen = primary
                quote_basis = "RECORDED_REFRESH"
            elif use_comparison and comparison.get("within_slot") and comparison.get("quotes"):
                chosen = comparison
                quote_basis = "SAME_SCAN_COMPARISON"
            else:
                chosen = None
            if chosen:
                def refresh(keys):
                    quotes = chosen["quotes"]
                    if any(key not in quotes for key in keys):
                        raise ScannerError("RECORDED_QUOTES_INCOMPLETE")
                    return {key: quotes[key] for key in keys}, timestamp(chosen.get("at") or chosen["received_at"])
            scan = Scan(
                at, through, opens, deadline, parse_bars(capture["spot_minutes"], through, opens),
                capture["opening_map"], capture.get("spot"), capture.get("india_vix"), chain, history,
                capture.get("previous_spot", previous_spot.get(source)),
            )
            result = decide(scan, refresh, float(row.get("round_trip_points", cost)))
            print(json.dumps({
                "at": at.isoformat(), "through": through.isoformat(), "recorded": row["decision"],
                "quote_basis": quote_basis, "position_history": "independent_opportunity", **result,
            }, allow_nan=False))
            if chain:
                history.append(chain)
                if capture.get("spot"):
                    previous_spot[source] = capture["spot"]["last_price"]
    return 0


def run_cli(args) -> int:
    mode = os.environ.get("V146_MODE", "live")
    if mode not in ("live", "shadow"):
        raise ScannerError("INVALID_MODE")
    now = datetime.now(IST)
    path = Path(os.environ.get("STATE_FILE", f"state/market_state_v145_{mode}.json"))
    token = os.environ.get("NOTIFICATION_CLAIM_TOKEN", "")
    cost = number(os.environ.get("ROUND_TRIP_POINTS", "0.75"), minimum=0)
    if args.replay:
        return replay(args.replay, args.comparison_quotes, cost)
    if (
        args.scan and mode == "live" and not token
        or (args.arm_delivery or args.deliver_armed) and (mode != "live" or not token)
    ):
        raise ScannerError("LIVE_NOTIFICATION_TOKEN_REQUIRED")
    log = Path(os.environ.get("AUDIT_DIR", "audit")) / f"market_scan_v148_{mode}_{now.date()}.jsonl"
    state = load(path, now.date())
    if args.arm_delivery:
        count = stage_alerts(state, token, now, arm=True)
        save(path, state)
        print(json.dumps({"decision": "DELIVERY_ARMED", "count": count}))
        return 0
    if args.deliver_armed:
        return deliver(state, path, token)
    if args.reconcile_flat:
        if (
            not state["position"] or state["position"]["id"] != args.reconcile_flat
            or os.environ.get("MANUAL_FLAT_CONFIRMED") != "1"
        ):
            raise ScannerError("VERIFIED_POSITION_AND_FLAT_CONFIRMATION_REQUIRED")
        state["position"] = None
        result = {"decision": "OPERATOR_RECONCILED_FLAT", "position_id": args.reconcile_flat}
    elif args.requeue_alert:
        target = next((item for item in state["outbox"] if item["id"] == args.requeue_alert), None)
        if (
            target is None or target["status"] != "DELIVERY_UNCERTAIN"
            or os.environ.get("MANUAL_ALERT_UNDELIVERED_CONFIRMED") != "1"
        ):
            raise ScannerError("VERIFIED_ALERT_AND_MAILBOX_CONFIRMATION_REQUIRED")
        for key in ("claim", "attempted_at", "smtp_stage", "smtp_error_type"):
            target.pop(key, None)
        target["status"] = "PENDING"
        result = {"decision": "OPERATOR_REQUEUED_ALERT", "alert_id": target["id"]}
    else:
        if args.scan:
            check_handoff(path)
        result = live(state, args.preopen, lambda: datetime.now(IST), cost)
        if mode == "live" and args.scan:
            stage_alerts(state, token, datetime.now(IST), arm=False)
        if mode == "shadow":
            state["outbox"].clear()
        if args.scan and now >= instant(now.date(), 15, 15):
            try:
                result["end_of_day"] = closing_review(log, instant(now.date(), 15, 15))
            except (OSError, ValueError, KeyError, TypeError):
                result["end_of_day"] = {"status": "REVIEW_UNAVAILABLE"}
    record = {"version": VERSION, "mode": mode, "at": now.isoformat(), "round_trip_points": cost, **result}
    save(path, state)
    record_audit(log, record)
    print(json.dumps({k: v for k, v in record.items() if k not in ("replay", "refresh", "provider_attempts")}))
    return int(result["decision"] in {
        "OPENING_MAP_UNAVAILABLE", "CALENDAR_UNAVAILABLE", "POSITION_EVENT_UNRESOLVED", "MARKET_DATA_UNAVAILABLE",
    })


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_mutually_exclusive_group(required=True)
    for command in ("version", "preopen", "scan", "arm-delivery", "deliver-armed"):
        commands.add_argument(f"--{command}", action="store_true")
    commands.add_argument("--reconcile-flat", metavar="POSITION_ID")
    commands.add_argument("--requeue-alert", metavar="ALERT_ID")
    commands.add_argument("--replay", type=Path, metavar="AUDIT_JSONL")
    parser.add_argument("--comparison-quotes", action="store_true", help="Permit separately recorded same-scan quotes in replay")
    args = parser.parse_args(argv)
    if args.version:
        print(VERSION)
        return 0
    if args.comparison_quotes and not args.replay:
        parser.error("--comparison-quotes is for replay")
    try:
        if args.replay:
            return run_cli(args)
        import fcntl
        path = Path(os.environ.get("STATE_FILE", f"state/market_state_v145_{os.environ.get('V146_MODE', 'live')}.json"))
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(".lock").open("a") as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX)
            return run_cli(args)
    except (ScannerError, ValueError, OSError, KeyError, TypeError, IndexError, OverflowError) as error:
        print(json.dumps({"decision": "SCANNER_ERROR", "reason": str(error), "version": VERSION}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
