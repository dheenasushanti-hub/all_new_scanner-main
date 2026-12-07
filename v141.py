#!/usr/bin/env python3
"""NIFTY v141 price/OI reference-alert scanner. Python 3.11, standard library."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from email.message import EmailMessage
from hashlib import sha256
import json
import os
from pathlib import Path
import smtplib
import ssl
import sys
import tempfile
import time
from typing import Callable
from urllib.parse import quote

from scanner_support import (
    INDEX,
    IST,
    MINUTE,
    Candle,
    ScannerError,
    Upstox,
    aggregate,
    append_audit,
    arm_delivery,
    checked_quote,
    claim_outbox,
    day_time,
    exact_minute,
    local_lock,
    new_event,
    parse_candles,
    read_number,
    serialize_bar,
    swings,
    timestamp,
)

VERSION = "141.0.0"
THREE = 3 * MINUTE
DATA_ERRORS = (ScannerError, ValueError, KeyError, TypeError, OSError)


@dataclass(frozen=True)
class Level:
    name: str
    low: float
    high: float
    anchor: float
    source: str

    def edge(self, side: int) -> float:
        return self.high if side == 1 else self.low


def contract_grid(contracts: list[dict]) -> list[float]:
    return sorted({float(c["strike_price"]) for c in contracts})


def nearest_index(grid: list[float], value: float) -> int:
    return min(range(len(grid)), key=lambda i: (abs(grid[i] - value), grid[i]))


def opening_band(grid: list[float], close: float) -> list[float]:
    atm = nearest_index(grid, close)
    return grid[max(0, atm - 10) : atm + 11]


def opening_map(
    prior: Candle,
    expiry: str,
    grid: list[float],
    opening: dict,
    closing: dict,
    source_at: datetime,
) -> dict:
    """Input keys are (strike, CE/PE). Closing OI must cover the entire band."""
    band = opening_band(grid, prior.close)
    if len(band) < 3 or any(
        (strike, side) not in closing for strike in band for side in ("CE", "PE")
    ):
        raise ScannerError("INCOMPLETE_PRIOR_CLOSE_CHAIN")
    if not any(strike < prior.close for strike in band) or not any(
        strike > prior.close for strike in band
    ):
        raise ScannerError("PRIOR_CLOSE_OUTSIDE_LISTED_BAND")
    levels, scores = [], {}
    for side, label, below in (("PE", "S", True), ("CE", "R", False)):
        strikes = [s for s in band if (s < prior.close if below else s > prior.close)]
        close_oi = [closing[s, side] for s in strikes]
        has_change = all((s, side) in opening for s in strikes)
        changes = (
            [closing[s, side] - opening[s, side] for s in strikes] if has_change else []
        )
        max_change = max(0, *changes) if changes else 0
        values = []
        for i, oi in enumerate(close_oi):
            concentration = oi / max(close_oi) if max(close_oi) else 0
            buildup = max(0, changes[i]) / max_change if max_change else 0
            values.append(
                0.8 * concentration + 0.2 * buildup if has_change else concentration
            )
        scores[side] = [
            {
                "strike": s,
                "close_oi": oi,
                "change": changes[i] if has_change else None,
                "score": values[i],
            }
            for i, (s, oi) in enumerate(zip(strikes, close_oi))
        ]
        groups = []
        for i, value in enumerate(values):
            if value < 0.45:
                continue
            if not groups or groups[-1][-1] != i - 1:
                groups.append([])
            groups[-1].append(i)
        if below:
            groups.reverse()
        for n, group in enumerate(groups[:2], 1):
            anchor = max(
                group, key=lambda i: (values[i], -abs(strikes[i] - prior.close))
            )
            left = grid.index(strikes[group[0]])
            right = grid.index(strikes[group[-1]])
            left_neighbour = grid[left - 1] if left else 2 * grid[left] - grid[left + 1]
            right_neighbour = (
                grid[right + 1]
                if right + 1 < len(grid)
                else 2 * grid[right] - grid[right - 1]
            )
            levels.append(
                asdict(
                    Level(
                        f"{label}{n}",
                        (grid[left] + left_neighbour) / 2,
                        (grid[right] + right_neighbour) / 2,
                        strikes[anchor],
                        "PRIOR_SESSION_OI",
                    )
                )
            )
    return {
        "prior_session": prior.start.date().isoformat(),
        "expiry": expiry,
        "source_at": source_at.isoformat(),
        "prior": serialize_bar(prior),
        "levels": levels,
        "scores": scores,
    }


class MarketData(Upstox):
    def bounds(self, day: date):
        rows = self.get("/v2/market/timings/" + day.isoformat())
        if not isinstance(rows, list):
            raise ScannerError("INVALID_EXCHANGE_CALENDAR")
        sessions = []
        for row in rows:
            if row.get("exchange") != "NFO":
                continue
            start, end = timestamp(row["start_time"]), timestamp(row["end_time"])
            if start.date() == day and start < end:
                # NFO timings can include the post-market window.
                if (start.hour, start.minute) == (9, 15):
                    end = min(end, day_time(start, 15, 30))
                sessions.append((start, end))
        if len(sessions) > 1:
            raise ScannerError("MULTIPLE_EXCHANGE_SESSIONS_REQUIRE_EXPLICIT_SUPPORT")
        return sessions[0] if sessions else None

    def historical(self, key: str, interval: str, start: date, end: date) -> list:
        data = self.get(
            f"/v3/historical-candle/{quote(key, safe='')}/{interval}/{end}/{start}"
        )
        if not isinstance(data, dict) or not isinstance(data.get("candles"), list):
            raise ScannerError("INVALID_HISTORICAL_CANDLES")
        return data["candles"]

    def prior_map(self, day: date, expiry: str, contracts: list[dict]) -> dict:
        daily = self.historical(
            INDEX, "days/1", day - timedelta(days=45), day - timedelta(days=1)
        )
        prior = max(
            parse_candles(daily, datetime.combine(day, datetime.min.time(), IST)),
            key=lambda bar: bar.start,
        )
        bounds = self.bounds(prior.start.date())
        if not bounds:
            raise ScannerError("PRIOR_INDEX_CANDLE_HAS_NO_NFO_SESSION")
        candidate = day - timedelta(days=1)
        while candidate > prior.start.date():
            if self.bounds(candidate):
                raise ScannerError("LATEST_COMPLETED_SESSION_INDEX_CANDLE_MISSING")
            candidate -= timedelta(days=1)
        start, end = bounds
        band = opening_band(contract_grid(contracts), prior.close)
        selected = [c for c in contracts if c["strike_price"] in band]

        def read_leg(contract):
            rows = self.historical(
                contract["instrument_key"], "minutes/1", start.date(), start.date()
            )
            ends = {}
            for row in rows:
                if len(row) < 7 or row[6] is None:
                    continue
                stamp = timestamp(row[0])
                if stamp in (start, end - MINUTE):
                    value = read_number(row[6], "historical OI", nonnegative=True)
                    if not value.is_integer() or (
                        stamp in ends and ends[stamp] != int(value)
                    ):
                        raise ScannerError("INVALID_HISTORICAL_OI")
                    ends[stamp] = int(value)
            return (contract["strike_price"], contract["instrument_type"]), ends

        opening, closing = {}, {}
        with ThreadPoolExecutor(max_workers=4) as pool:
            for key, ends in pool.map(read_leg, selected):
                if start in ends:
                    opening[key] = ends[start]
                if end - MINUTE in ends:
                    closing[key] = ends[end - MINUTE]
        return opening_map(
            prior, expiry, contract_grid(contracts), opening, closing, end
        )


def make_sample(chain: list[dict], expiry: str, observed_at: datetime) -> dict:
    legs = {}
    for row in chain:
        if (
            row["expiry"] != expiry
            or row["side"] not in ("CE", "PE")
            or row["oi"] is None
        ):
            continue
        key = f'{float(row["strike"])}:{row["side"]}'
        oi = read_number(row["oi"], "live OI", nonnegative=True)
        if not oi.is_integer() or key in legs:
            raise ScannerError("INVALID_OR_DUPLICATE_LIVE_OI")
        legs[key] = [row["instrument_key"], int(oi)]
    return {"at": observed_at.isoformat(), "expiry": expiry, "legs": legs}


def oi_pressure(
    samples: list[dict],
    grid: list[float],
    trigger: float,
    side: int,
    now: datetime,
    expiry: str,
) -> dict:
    index = nearest_index(grid, trigger) if grid else -1
    if not 0 < index < len(grid) - 1:
        return {"status": "OI_UNAVAILABLE", "reason": "THREE_STRIKES_UNAVAILABLE"}
    current = max(
        (
            s
            for s in samples
            if s["expiry"] == expiry
            and 0 <= (now - timestamp(s["at"])).total_seconds() <= 90
        ),
        key=lambda s: s["at"],
        default=None,
    )
    if current is None:
        return {"status": "OI_UNAVAILABLE", "reason": "NO_FRESH_SNAPSHOT"}
    current_at = timestamp(current["at"])
    prior_samples = [
        ((current_at - timestamp(s["at"])).total_seconds(), s)
        for s in samples
        if s["expiry"] == expiry and timestamp(s["at"]) < current_at
    ]
    # Dispatch and provider latency vary between runs. Compare the closest
    # observed interval to three minutes within the agreed tolerance.
    candidates = sorted(
        (pair for pair in prior_samples if 150 <= pair[0] <= 240),
        key=lambda pair: (abs(pair[0] - 180), -pair[0]),
    )
    if not candidates:
        closest = min(
            prior_samples,
            key=lambda pair: abs(pair[0] - 180),
            default=None,
        )
        return {
            "status": "OI_UNAVAILABLE",
            "reason": "NO_BASELINE_IN_150_240_SECOND_WINDOW",
            "current_at": current["at"],
            "closest_prior_gap_seconds": closest[0] if closest else None,
        }
    strikes = [(grid[index - 1], 1), (grid[index], 2), (grid[index + 1], 1)]
    legs = [
        (strike, side_name, f"{float(strike)}:{side_name}")
        for strike, _ in strikes
        for side_name in ("CE", "PE")
    ]
    for interval, previous in candidates:
        missing_leg = next(
            (
                (strike, side_name)
                for strike, side_name, key in legs
                if key not in current["legs"]
                or key not in previous["legs"]
                or previous["legs"][key][0] != current["legs"][key][0]
            ),
            None,
        )
        if missing_leg is None:
            break
    else:
        strike, side_name = missing_leg
        return {
            "status": "OI_UNAVAILABLE",
            "reason": "MISSING_COMPARABLE_LEG",
            "strike": strike,
            "side": side_name,
            "baseline_at": previous["at"],
            "current_at": current["at"],
            "interval_seconds": interval,
        }
    timing = {
        "baseline_at": previous["at"],
        "current_at": current["at"],
        "interval_seconds": interval,
    }
    rows, baseline, net, aligned = [], 0, 0, 0
    for strike, weight in strikes:
        row = {"strike": strike}
        for contract_side in ("CE", "PE"):
            key = f"{float(strike)}:{contract_side}"
            before, after = previous["legs"][key], current["legs"][key]
            baseline += weight * before[1]
            row[contract_side] = after[1] - before[1]
        directional = side * (row["PE"] - row["CE"])
        aligned += directional > 0
        net += weight * directional
        rows.append(row)
    if baseline == 0:
        return {"status": "OI_UNAVAILABLE", "reason": "ZERO_BASELINE", **timing}
    return {
        "status": (
            "CONFIRMED" if net * 200 >= baseline and aligned >= 2 else "OI_NOT_ALIGNED"
        ),
        "pressure": net / baseline,
        "aligned_strikes": aligned,
        **timing,
        "deltas": rows,
    }


def risk_plan(side: int, spot: float, stop: float, target: float) -> dict:
    risk = side * (spot - stop)
    room = side * (target - spot)
    return {
        "stop": stop,
        "target": target,
        "risk": risk,
        "room": room,
        "entry_boundary": (target + 1.5 * stop) / 2.5,
        "reward_risk": room / risk if risk > 0 else None,
        "eligible": risk > 0 and room >= 1.5 * risk,
    }


def strike_candidates(
    grid: list[float], contracts: list[dict], side: int, spot: float
) -> list[dict]:
    if not grid or not grid[0] <= spot <= grid[-1]:
        return []
    atm = nearest_index(grid, spot)
    kind = "CE" if side == 1 else "PE"
    by_strike = {
        c["strike_price"]: c for c in contracts if c["instrument_type"] == kind
    }
    choices = []
    for step in (1, 2):
        index = atm - side * step
        if 0 <= index < len(grid):
            strike = grid[index]
            choices.append(
                {
                    "step": step,
                    "strike": strike,
                    "atm": grid[atm],
                    "contract": by_strike.get(strike),
                }
            )
    return choices


def choose_contract(
    choices: list[dict], quotes: dict, now: datetime
) -> tuple[dict | None, list[dict]]:
    evaluated = []
    for choice in choices:
        item = dict(choice)
        evaluated.append(item)
        contract = item["contract"]
        if not contract:
            item["reason"] = "CONTRACT_NOT_LISTED"
            continue
        q = quotes.get(contract["instrument_key"])
        try:
            bid = checked_quote(q, now, 30, "bid")
            ask = checked_quote(q, now, 30, "ask")
        except ScannerError:
            item["reason"] = "MISSING_OR_STALE_TWO_SIDED_QUOTE"
            continue
        spread = (ask - bid) / ((ask + bid) / 2)
        lot = contract["lot_size"]
        item.update(bid=bid, ask=ask, relative_spread=spread, debit=ask * lot)
        item["reason"] = "ELIGIBLE" if 0 <= spread <= 0.03 else "SPREAD_OUTSIDE_LIMIT"
    eligible = [item for item in evaluated if item["reason"] == "ELIGIBLE"]
    return (
        min(
            eligible,
            key=lambda item: (item["relative_spread"], item["step"]),
            default=None,
        ),
        evaluated,
    )


def price_buffer(bars: list[Candle]) -> float:
    ranges = [
        max(b.high - b.low, abs(b.high - a.close), abs(b.low - a.close))
        for a, b in zip(bars, bars[1:])
    ][-14:]
    return max(2, 0.1 * sum(ranges) / len(ranges)) if ranges else 2


def level_at(name: str, price: float, source: str) -> Level:
    return Level(name, price, price, price, source)


def setup_state() -> dict:
    return {
        "through": None,
        "breaks": {},
        "accepted": {},
        "failures": {},
        "reversals": {},
        "setups": {},
        "context": {},
        "consumed": [],
        "last_exit_at": None,
    }


def new_setup(
    engine: dict,
    kind: str,
    side: int,
    level: Level,
    trigger: float,
    anchor: float,
    buffer: float,
    context_levels: list[Level],
    confirmed_close: float,
    at: datetime,
    premise_at: datetime,
):
    stop = anchor - side * buffer
    if side * (trigger - stop) <= 0:
        return
    obstacles = []
    for zone in context_levels:
        if zone == level and kind == "RANGE_EDGE":
            continue
        near, far = zone.edge(-side), zone.edge(side)
        if side * (confirmed_close - far) >= buffer:
            continue
        # Closing beyond the first edge of an OI zone still leaves the
        # opposite edge in play until a close clears the entire zone.
        objective = far if side * (confirmed_close - near) >= buffer else near
        if side * (objective - trigger) > buffer:
            obstacles.append((objective, zone.name))
    target, target_source = min(
        obstacles, key=lambda item: side * item[0], default=(None, None)
    )
    confirmed_at, premise = at.isoformat(), premise_at.isoformat()
    if any(
        (
            item["side"],
            item["trigger"],
            item["stop"],
            item["target"],
            item["confirmed_at"],
            item["premise_at"],
        )
        == (side, trigger, stop, target, confirmed_at, premise)
        for item in engine["setups"].values()
    ):
        return
    identity = f"{at.isoformat()}:{side}:{kind}:{level.name}:{trigger}"
    engine["setups"][identity] = {
        "id": identity,
        "kind": kind,
        "side": side,
        "level": asdict(level),
        "trigger": trigger,
        "stop": stop,
        "target": target,
        "target_source": target_source,
        "confirmed_at": confirmed_at,
        "premise_at": premise,
    }


def advance_price(
    engine: dict, minutes: list[Candle], opens: datetime, map_data: dict | None
):
    threes, fives = aggregate(minutes, 3, opens), aggregate(minutes, 5, opens)
    if not threes:
        return
    mapped = [Level(**level) for level in (map_data or {}).get("levels", [])]
    prior_levels = []
    if map_data:
        prior = map_data["prior"]
        prior_levels = [
            level_at("PRIOR_HIGH", prior[2], "PRICE"),
            level_at("PRIOR_LOW", prior[3], "PRICE"),
        ]
    for i, bar in enumerate(threes):
        at = bar.start + THREE
        if engine["through"] and at <= timestamp(engine["through"]):
            continue
        if i and threes[i - 1].start + THREE != bar.start:
            engine["breaks"].clear()
            engine["accepted"].clear()
            engine["reversals"].clear()
            engine["setups"].clear()
        previous = threes[max(0, i - 15) : i]
        completed_fives = [b for b in fives if b.start + 5 * MINUTE <= bar.start]
        highs = swings(completed_fives, -1, duration=5, left=1)
        lows = swings(completed_fives, 1, duration=5, left=1)
        latest_high = (
            highs[-1].price
            if highs
            else max((b.high for b in previous), default=bar.high)
        )
        latest_low = (
            lows[-1].price if lows else min((b.low for b in previous), default=bar.low)
        )
        up = (
            len(lows) >= 2
            and lows[-1].price > lows[-2].price
            and bar.close > latest_low
        )
        down = (
            len(highs) >= 2
            and highs[-1].price < highs[-2].price
            and bar.close < latest_high
        )
        context = engine.get("context", {})
        background = context.get("background", "UNESTABLISHED")
        if up != down:
            candidate = "BULLISH" if up else "BEARISH"
            previous_trend = highs[-2:] if up else lows[-2:]
            broke_protection = bool(previous_trend) and (
                bar.close > max(s.price for s in previous_trend)
                if up
                else bar.close < min(s.price for s in previous_trend)
            )
            if (
                background == "UNESTABLISHED"
                or candidate == background
                or broke_protection
            ):
                background = candidate
        local = (
            "BULLISH"
            if up and not down
            else "BEARISH" if down and not up else "SIDEWAYS"
        )
        if previous and (not up and not down) and len(previous) < 5:
            local = "OPENING"
        buffer = price_buffer(previous + [bar])
        opening_levels = []
        if (
            i >= 5
            and threes[4].start == opens + 12 * MINUTE
            and threes[0].start == opens
        ):
            opening_levels = [
                level_at("OPENING_HIGH", max(b.high for b in threes[:5]), "PRICE"),
                level_at("OPENING_LOW", min(b.low for b in threes[:5]), "PRICE"),
            ]
        swing_levels = [
            level_at(f"SWING_{label}_{s.at:%H%M}", s.price, "PRICE")
            for label, pivots in (("HIGH", highs), ("LOW", lows))
            for s in pivots[-4:]
        ]
        levels = mapped + prior_levels + opening_levels + swing_levels
        engine["context"] = {
            "background": background,
            "local": local,
            "protected_high": latest_high,
            "protected_low": latest_low,
            "protected_high_known_at": (
                highs[-1].known_at.isoformat() if highs else None
            ),
            "protected_low_known_at": lows[-1].known_at.isoformat() if lows else None,
            "through": at.isoformat(),
            "buffer": buffer,
        }
        engine["through"] = at.isoformat()
        for key, item in list(engine["setups"].items()):
            age = at - timestamp(item["confirmed_at"])
            side = item["side"]
            if (
                age >= 3 * THREE
                or side * ((bar.low if side == 1 else bar.high) - item["stop"]) <= 0
                or (
                    item["target"] is not None
                    and side * ((bar.high if side == 1 else bar.low) - item["target"])
                    >= 0
                )
            ):
                del engine["setups"][key]
        if not previous or previous[-1].start + THREE != bar.start:
            continue

        # Freeze an already-armed base until the next bar can accept or reject it.
        active_levels = {level.name: level for level in levels}
        for pending in (*engine["breaks"].values(), *engine["accepted"].values()):
            level = Level(**pending["level"])
            active_levels.setdefault(level.name, level)
        if len(previous) >= 3:
            base = previous[-3:]
            for side, field in ((1, "high"), (-1, "low")):
                # A local base needs opposing price movement. A rolling extreme
                # during an uninterrupted impulse cannot refresh its trigger.
                if not any(
                    side * (b.close - a.close) < 0 for a, b in zip(base, base[1:])
                ):
                    continue
                price = (max if side == 1 else min)(getattr(b, field) for b in base)
                name = f"BASE_{field.upper()}_{base[0].start:%H%M}"
                active_levels[name] = level_at(name, price, "LOCAL_BASE")
        for level in active_levels.values():
            for side in (1, -1):
                key = f"{level.name}:{side}"
                edge = level.edge(side)
                closes_beyond = side * (bar.close - edge) >= buffer
                pending = engine["breaks"].get(key)
                accepted = engine["accepted"].get(key)
                recently_failed = [
                    value
                    for value in engine["failures"].get(key, [])
                    if at - timestamp(value) <= 5 * THREE
                ]
                if recently_failed:
                    engine["failures"][key] = recently_failed
                else:
                    engine["failures"].pop(key, None)
                if pending or accepted:
                    tracked = pending or accepted
                    age = at - timestamp(tracked["at"])
                    adverse = bar.low if side == 1 else bar.high
                    retest = side * (adverse - edge) <= buffer
                    lost = side * (bar.close - edge) < 0
                    if lost and age <= 5 * THREE:
                        engine["failures"].setdefault(key, []).append(at.isoformat())
                        reaction = (
                            min(latest_low, edge)
                            if side == 1
                            else max(latest_high, edge)
                        )
                        engine["reversals"][key] = {
                            "level": asdict(level),
                            "side": -side,
                            "at": at.isoformat(),
                            "reaction": reaction,
                            "anchor": (
                                max(bar.high, tracked["extreme"])
                                if side == 1
                                else min(bar.low, tracked["extreme"])
                            ),
                            "first_break": None,
                        }
                        engine["breaks"].pop(key, None)
                        engine["accepted"].pop(key, None)
                        for identity, item in list(engine["setups"].items()):
                            if (
                                item["side"] == side
                                and item["level"]["name"] == level.name
                            ):
                                del engine["setups"][identity]
                    elif age > (5 if accepted else 3) * THREE:
                        engine["breaks"].pop(key, None)
                        engine["accepted"].pop(key, None)
                    elif (
                        pending
                        and closes_beyond
                        and (retest or (age == THREE and len(recently_failed) < 2))
                    ):
                        kind = (
                            "CONTINUOUS_BULLISH" if side == 1 else "CONTINUOUS_BEARISH"
                        )
                        anchor = pending["anchor"]
                        if retest:
                            anchor = (
                                min(adverse, edge) if side == 1 else max(adverse, edge)
                            )
                        new_setup(
                            engine,
                            kind,
                            side,
                            level,
                            edge,
                            anchor,
                            buffer,
                            levels,
                            bar.close,
                            at,
                            timestamp(pending["at"]),
                        )
                        engine["context"]["local"] = kind
                        engine["context"]["active_level"] = level.name
                        engine["accepted"][key] = {**pending, "at": at.isoformat()}
                        del engine["breaks"][key]
                    continue
                if closes_beyond and side * (previous[-1].close - edge) < buffer:
                    base = previous[-3:]
                    anchor = (
                        min(b.low for b in base)
                        if side == 1
                        else max(b.high for b in base)
                    )
                    if local == ("BULLISH" if side == 1 else "BEARISH"):
                        structural = latest_low if side == 1 else latest_high
                        candidates = [
                            v for v in (anchor, structural) if side * (edge - v) > 0
                        ]
                        if candidates:
                            anchor = max(candidates, key=lambda v: side * v)
                    engine["breaks"][key] = {
                        "level": asdict(level),
                        "at": at.isoformat(),
                        "anchor": anchor,
                        "extreme": bar.high if side == 1 else bar.low,
                    }
        for key, failure in list(engine["reversals"].items()):
            side, reaction = failure["side"], failure["reaction"]
            level = Level(**failure["level"])
            if at - timestamp(failure["at"]) > 3 * THREE:
                del engine["reversals"][key]
            elif side * (bar.close - reaction) >= buffer:
                if failure["first_break"] and at > timestamp(failure["first_break"]):
                    kind = "BEARISH_TO_BULLISH" if side == 1 else "BULLISH_TO_BEARISH"
                    new_setup(
                        engine,
                        kind,
                        side,
                        level,
                        reaction,
                        failure["anchor"],
                        buffer,
                        levels,
                        bar.close,
                        at,
                        timestamp(failure["at"]),
                    )
                    engine["context"]["local"] = kind
                    engine["context"]["active_level"] = level.name
                    del engine["reversals"][key]
                else:
                    failure["first_break"] = at.isoformat()
            else:
                failure["first_break"] = None
        if local == "SIDEWAYS":
            for level in mapped:
                side = 1 if level.name.startswith("S") else -1
                probe = previous[-1]
                touched = probe.low <= level.high and probe.high >= level.low
                reaction = probe.high if side == 1 else probe.low
                if touched and side * (bar.close - reaction) >= buffer:
                    stop_anchor = (
                        min(probe.low, level.low)
                        if side == 1
                        else max(probe.high, level.high)
                    )
                    new_setup(
                        engine,
                        "RANGE_EDGE",
                        side,
                        level,
                        reaction,
                        stop_anchor,
                        buffer,
                        levels,
                        bar.close,
                        at,
                        probe.start + THREE,
                    )


def state_for(day: date) -> dict:
    return {
        "version": VERSION,
        "day": day.isoformat(),
        "position": None,
        "history": [],
        "outbox": [],
        "engine": setup_state(),
        "map": None,
        "samples": [],
        "minutes": [],
        "map_attempt_at": None,
        "session": None,
    }


def roll_session(state: dict, day: date):
    if state["day"] != day.isoformat():
        for key in (
            "day",
            "engine",
            "map",
            "samples",
            "minutes",
            "map_attempt_at",
            "session",
        ):
            state[key] = state_for(day)[key]


def closes_position(state: dict, at: datetime, reason: str, spot=None, bid=None):
    position = state["position"]
    details = {
        "position_id": position["id"],
        "position": position,
        "reason": reason,
        "observed_at": at.isoformat(),
        "underlying_reference": spot,
        "option_bid": bid,
    }
    event_id = new_event(state, "EXIT", details, at)
    state["history"].append(
        {**position, "closed_at": at.isoformat(), "exit_reason": reason}
    )
    state["position"] = None
    state["engine"]["last_exit_at"] = at.isoformat()
    return {"action": "EXIT", "reason": reason, "event": event_id}


def manage(
    state: dict,
    bars: list[Candle],
    quotes: dict,
    spot: float | None,
    now: datetime,
    deadline: datetime,
) -> dict:
    p = state["position"]
    if not p:
        return {"action": "NONE"}
    opened = timestamp(p["opened_at"])
    if opened.date() < now.date() or now >= deadline:
        return closes_position(state, now, "SESSION_EXIT", spot)
    option_quote = quotes.get(p["instrument_key"])
    try:
        bid = checked_quote(option_quote, now, 30, "bid")
    except ScannerError:
        bid = None
    side = p["direction_side"]
    expected_bar = exact_minute(timestamp(p["through"]))
    if expected_bar < opened:
        expected_bar += MINUTE
    gap = False
    for bar in bars:
        if bar.start < opened or bar.start < timestamp(p["through"]):
            continue
        if bar.start != expected_bar:
            gap = True
            break
        adverse, favourable = (bar.low, bar.high) if side == 1 else (bar.high, bar.low)
        if side * (adverse - p["stop"]) <= 0:
            return closes_position(state, now, "STRUCTURAL_STOP", adverse, bid)
        if side * (favourable - p["t1"]) >= 0:
            return closes_position(state, now, "FIRST_OBJECTIVE", favourable, bid)
        p["through"] = (bar.start + MINUTE).isoformat()
        expected_bar += MINUTE
    if spot is not None and side * (spot - p["stop"]) <= 0:
        return closes_position(state, now, "STRUCTURAL_STOP", spot, bid)
    if spot is not None and side * (spot - p["t1"]) >= 0:
        return closes_position(state, now, "FIRST_OBJECTIVE", spot, bid)
    context = state["engine"]["context"]
    field = "protected_low" if side == 1 else "protected_high"
    structure = context.get(field)
    known_at = context.get(field + "_known_at")
    if (
        not gap
        and structure is not None
        and spot is not None
        and known_at
        and timestamp(known_at) > opened
    ):
        candidate = structure - side * context["buffer"]
        reached_one_r = side * (spot - p["entry_spot"]) >= p["initial_risk"]
        if (
            reached_one_r
            and side * (candidate - p["stop"]) > 0
            and side * (spot - candidate) > 0
        ):
            previous = p["stop"]
            p["stop"] = candidate
            event_id = new_event(
                state,
                "ADJUST_SL",
                {
                    "position_id": p["id"],
                    "position": p,
                    "reason": "DEFENDED_STRUCTURE",
                    "observed_at": now.isoformat(),
                    "new_stop": candidate,
                    "old_stop": previous,
                    "new_t2": None,
                },
                now,
            )
            return {
                "action": "TRAIL",
                "event": event_id,
                "old_stop": previous,
                "stop": candidate,
            }
    return {
        "action": "HOLD",
        "position_id": p["id"],
        "premium_quote_available": bid is not None,
        "index_quote_available": spot is not None,
        "candle_gap": gap,
    }


def update_minutes(
    state: dict, raw: list, opens: datetime, closes: datetime, now: datetime
) -> list[Candle]:
    cached = {timestamp(row[0]): row for row in state["minutes"]}
    if raw:
        for bar in parse_candles(raw, now):
            if opens <= bar.start < closes:
                cached[bar.start] = serialize_bar(bar)
    state["minutes"] = [cached[key] for key in sorted(cached)]
    return parse_candles(state["minutes"], now) if cached else []


def decision_close(opens: datetime, through: datetime) -> datetime:
    return opens + max(0, (through - opens) // THREE) * THREE


def missing_decision_minutes(
    starts: set[datetime], through: datetime
) -> list[datetime]:
    return [
        through - n * MINUTE for n in (3, 2, 1) if through - n * MINUTE not in starts
    ]


def price_watch(engine: dict, spot: float, quote_at: datetime) -> dict | None:
    """Report the most recent intact price break before the acceptance candle."""
    candidates = []
    for key, pending in engine["breaks"].items():
        side = int(key.rsplit(":", 1)[1])
        level = Level(**pending["level"])
        trigger = level.edge(side)
        distance = side * (spot - trigger)
        age = quote_at - timestamp(pending["at"])
        if timedelta(0) <= age <= 3 * THREE and distance > 0:
            candidates.append((pending["at"], -distance, side, trigger, level.name))
    if not candidates:
        return None
    at, _, side, trigger, level = max(candidates)
    return {
        "direction": "BULLISH" if side == 1 else "BEARISH",
        "side": side,
        "level": level,
        "trigger": trigger,
        "armed_at": at,
    }


def scan(
    state: dict,
    now: datetime,
    opens: datetime,
    closes: datetime,
    raw: list,
    expiry: str | None,
    contracts: list[dict],
    sample: dict | None,
    index_quotes: dict,
    fetch_quotes: Callable,
    expected: datetime,
) -> dict:
    roll_session(state, now.date())
    expected = decision_close(opens, expected)
    engine = state["engine"]
    map_data = state["map"]
    price_error = None
    try:
        bars = update_minutes(state, raw, opens, closes, now)
    except ScannerError as exc:
        bars = update_minutes(state, [], opens, closes, now)
        price_error = str(exc)
    advance_price(engine, bars, opens, map_data)
    if sample:
        state["samples"] = [
            item
            for item in state["samples"]
            if item["at"] != sample["at"]
            and now - timestamp(item["at"]) <= timedelta(minutes=15)
        ] + [sample]
    try:
        spot = checked_quote(index_quotes.get(INDEX), now, 30)
    except ScannerError:
        spot = None
    deadline = min(day_time(now, 15, 15), closes)
    position = state["position"]
    position_quotes = (
        fetch_quotes([position["instrument_key"]])
        if position and now < deadline
        else {}
    )
    managing = manage(state, bars, position_quotes, spot, now, deadline)
    missing = (
        missing_decision_minutes({bar.start for bar in bars}, expected)
        if expected > opens
        else []
    )
    results = {
        "version": VERSION,
        "at": now.isoformat(),
        "market": engine["context"],
        "map_status": (
            "READY" if map_data and map_data["expiry"] == expiry else "MAP_UNAVAILABLE"
        ),
        "map_session": map_data["prior_session"] if map_data else None,
        "spot": spot,
        "data_through": (bars[-1].start + MINUTE).isoformat() if bars else None,
        "expected_through": expected.isoformat(),
        "missing_candle_starts": [at.isoformat() for at in missing],
        "position_action": managing,
        "armed_breaks": list(engine["breaks"].values()),
        "evaluations": [],
        "chain_received_at": sample["at"] if sample else None,
        "candle_error": price_error,
    }
    grid = contract_grid(contracts)
    if managing["action"] == "EXIT":
        results["decision"] = "POSITION_CLOSED"
    elif state["position"]:
        results["decision"] = (
            "POSITION_MONITORING_DEGRADED"
            if managing.get("candle_gap")
            or not managing.get("index_quote_available", True)
            else "POSITION_OPEN"
        )
    elif now < opens or now >= min(day_time(now, 15, 5), deadline - 10 * MINUTE):
        results["decision"] = "OUTSIDE_ENTRY_WINDOW"
    elif expected == opens:
        results["decision"] = "COLLECTING_OPENING_BASELINE"
    elif price_error or missing:
        results["decision"] = "DATA_LATE"
    elif not map_data or map_data["expiry"] != expiry:
        results["decision"] = "OPENING_MAP_UNAVAILABLE"
    elif spot is None:
        results["decision"] = "INDEX_QUOTE_UNAVAILABLE"
    else:
        results["decision"] = "WATCHING_LEVELS"

    blocking = results["decision"] != "WATCHING_LEVELS"
    quote_at = timestamp(index_quotes[INDEX]["timestamp"]) if spot is not None else None
    if spot is not None and results["decision"] in {"WATCHING_LEVELS", "DATA_LATE"}:
        watch = price_watch(engine, spot, quote_at)
        if watch:
            watch["oi"] = oi_pressure(
                state["samples"], grid, watch["trigger"], watch["side"], now, expiry
            )
            results["price_watch"] = watch
    eligible = []
    for setup in engine["setups"].values():
        if setup["id"] in engine["consumed"]:
            continue
        side = setup["side"]
        oi = oi_pressure(state["samples"], grid, setup["trigger"], side, now, expiry)
        plan = (
            risk_plan(side, spot, setup["stop"], setup["target"])
            if (spot is not None and setup["target"] is not None)
            else None
        )
        audit = {"setup": setup, "oi": oi, "risk": plan}
        results["evaluations"].append(audit)
        if engine["last_exit_at"] and timestamp(setup["premise_at"]) <= timestamp(
            engine["last_exit_at"]
        ):
            audit["status"] = "SETUP_PREDATES_EXIT"
        elif quote_at and quote_at < timestamp(setup["confirmed_at"]):
            audit["status"] = "INDEX_QUOTE_PREDATES_CONFIRMATION"
        elif spot is not None and side * (spot - setup["trigger"]) <= 0:
            audit["status"] = "WAIT_FOR_RETEST_CONFIRMATION"
        elif plan is None:
            audit["status"] = (
                "NO_KNOWN_OBJECTIVE"
                if setup["target"] is None
                else "INDEX_QUOTE_UNAVAILABLE"
            )
        elif not plan["eligible"]:
            audit["status"] = "INSUFFICIENT_ROOM"
        elif oi["status"] != "CONFIRMED":
            audit["status"] = oi["status"]
        else:
            audit["status"] = "PRICE_OI_RISK_ALIGNED"
            eligible.append(audit)

    eligible.sort(
        key=lambda x: (
            x["risk"]["reward_risk"],
            x["oi"]["pressure"],
            x["setup"]["confirmed_at"],
        ),
        reverse=True,
    )
    if blocking or not eligible:
        if not blocking and results["evaluations"]:
            results["decision"] = "SETUPS_UNQUALIFIED"
        elif not blocking and results.get("price_watch"):
            results["decision"] = "WATCHING_PRICE_BREAK"
        return results
    if len({item["setup"]["side"] for item in eligible}) > 1:
        results["decision"] = "CONFLICTING_QUALIFIED_DIRECTIONS"
        return results
    best = eligible[0]
    setup, plan = best["setup"], best["risk"]
    choices = strike_candidates(grid, contracts, setup["side"], spot)
    keys = [item["contract"]["instrument_key"] for item in choices if item["contract"]]
    try:
        option_quotes = fetch_quotes(keys)
    except DATA_ERRORS:
        option_quotes = {}
    selected, evaluated = choose_contract(choices, option_quotes, now)
    results["strike_checks"] = evaluated
    if not selected:
        results["decision"] = "NO_ELIGIBLE_CONTRACT"
        return results
    p = {
        **selected["contract"],
        "id": sha256(setup["id"].encode()).hexdigest()[:24],
        "strike": selected["strike"],
        "side": selected["contract"]["instrument_type"],
        "direction_side": setup["side"],
        "entry_ask": selected["ask"],
        "entry_spot": spot,
        "stop": plan["stop"],
        "t1": plan["target"],
        "opened_at": now.isoformat(),
        "through": now.isoformat(),
        "initial_risk": plan["risk"],
        "scenario": setup["kind"],
        "setup": setup,
    }
    state["position"] = p
    engine["consumed"].append(setup["id"])
    event = new_event(
        state,
        "ENTRY",
        {
            "position_id": p["id"],
            "position": p,
            "observed_at": now.isoformat(),
            "reason": setup["kind"],
        },
        now,
    )
    results.update(decision="ENTRY", selected_position=p, entry_event=event)
    return results


def fetch_price(
    api: MarketData, now: datetime, expected: datetime | None, cached: list
) -> tuple[list, str | None]:
    received = {}
    starts = {timestamp(row[0]) for row in cached}
    error = None
    for attempt in range(2):
        try:
            for bar in parse_candles(api.candles(), now):
                received[bar.start] = serialize_bar(bar)
            error = None
        except DATA_ERRORS as exc:
            error = str(exc)
        if expected is None or not missing_decision_minutes(
            starts | received.keys(), expected
        ):
            break
        if attempt == 0:
            time.sleep(1)
    return list(received.values()), error


def run_market(
    state: dict,
    api: MarketData,
    preopen_only: bool,
    clock: Callable = lambda: datetime.now(IST),
) -> dict:
    started = clock()
    today = started.date()
    position = state["position"]
    if (
        not preopen_only
        and position
        and (
            timestamp(position["opened_at"]).date() < today
            or started >= day_time(started, 15, 15)
        )
    ):
        roll_session(state, today)
        return {
            "decision": "POSITION_CLOSED",
            "position_action": closes_position(state, started, "SESSION_EXIT"),
        }
    errors = {}
    try:
        bounds = api.bounds(today)
    except DATA_ERRORS as exc:
        if (
            preopen_only
            or not position
            or state["day"] != today.isoformat()
            or not state["session"]
        ):
            raise
        bounds = tuple(timestamp(value) for value in state["session"])
        errors["calendar"] = str(exc)
    if not bounds:
        if position and not preopen_only:
            raise ScannerError("ACTIVE_POSITION_WITHOUT_VERIFIED_EXCHANGE_SESSION")
        return {"decision": "NO_EXCHANGE_SESSION"}
    opens, closes = bounds
    deadline = min(day_time(started, 15, 15), closes)
    if (
        not preopen_only
        and position
        and (started >= deadline or timestamp(position["opened_at"]).date() < today)
    ):
        return {
            "decision": "POSITION_CLOSED",
            "position_action": closes_position(state, started, "SESSION_EXIT"),
        }
    if started < opens - 25 * MINUTE or started >= deadline:
        return {"decision": "OUTSIDE_SCAN_WINDOW"}
    roll_session(state, today)
    state["session"] = [opens.isoformat(), closes.isoformat()]
    expiry, contracts, sample = None, [], None
    try:
        expiry, contracts = api.contracts(today)
    except DATA_ERRORS as exc:
        errors["contracts"] = str(exc)
    old_map = state["map"]
    attempted = state["map_attempt_at"]
    if (
        expiry
        and (not old_map or old_map["expiry"] != expiry)
        and (
            preopen_only
            or attempted is None
            or started - timestamp(attempted) >= 15 * MINUTE
        )
    ):
        state["map_attempt_at"] = started.isoformat()
        try:
            state["map"] = api.prior_map(today, expiry, contracts)
            # Rebuild price state when the frozen levels first become available
            # or the provider changes the monitored expiry.
            rebuilt = setup_state()
            for key in ("consumed", "last_exit_at"):
                rebuilt[key] = state["engine"][key]
            state["engine"] = rebuilt
        except DATA_ERRORS as exc:
            errors["opening_map"] = str(exc)
    if preopen_only or started < opens:
        return {
            "decision": (
                "OPENING_MAP_SAVED"
                if state["map"] and state["map"]["expiry"] == expiry
                else "OPENING_MAP_UNAVAILABLE"
            ),
            "opening_map": state["map"],
            "errors": errors,
        }
    expected = decision_close(opens, started - timedelta(seconds=1))
    if expiry:
        try:
            chain_started = clock()
            chain = api.chain(expiry, contracts)
            received = clock()
            if received - chain_started > timedelta(seconds=90):
                raise ScannerError("CHAIN_REQUEST_EXCEEDED_FRESHNESS_WINDOW")
            sample = make_sample(chain, expiry, received)
        except DATA_ERRORS as exc:
            errors["live_oi"] = str(exc)
    raw, candle_error = fetch_price(
        api, clock(), expected if expected > opens else None, state["minutes"]
    )
    if candle_error:
        errors["candles"] = candle_error

    quote_cache = {}

    def quotes(keys):
        missing = [key for key in keys if key not in quote_cache]
        if missing:
            try:
                quote_cache.update({key: None for key in missing})
                quote_cache.update(api.quotes(missing))
            except DATA_ERRORS as exc:
                errors["quotes"] = str(exc)
        return {
            key: quote_cache[key] for key in keys if quote_cache.get(key) is not None
        }

    # Batch strike candidates with the retained position where possible.
    index = quotes([INDEX])
    now = clock()
    try:
        spot = checked_quote(index.get(INDEX), now, 30)
    except ScannerError:
        spot = None
    keys = [state["position"]["instrument_key"]] if state["position"] else []
    if spot is not None:
        grid = contract_grid(contracts)
        for side in (1, -1):
            keys.extend(
                item["contract"]["instrument_key"]
                for item in strike_candidates(grid, contracts, side, spot)
                if item["contract"]
            )
    quotes(list(dict.fromkeys(keys)))
    now = clock()
    result = scan(
        state,
        now,
        opens,
        closes,
        raw,
        expiry,
        contracts,
        sample,
        index,
        quotes,
        expected,
    )
    result["errors"] = errors
    return result


def save(path: Path, state: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".v141-", dir=path.parent)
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


def read_state(path: Path) -> dict:
    def invalid_constant(value):
        raise ScannerError(f"INVALID_STATE_CONSTANT_{value}")

    with path.open(encoding="utf-8") as stream:
        state = json.load(stream, parse_constant=invalid_constant)
    if (
        state["version"] != VERSION
        or not state_for(date.today()).keys() <= state.keys()
    ):
        raise ScannerError("INVALID_V141_STATE")
    if not isinstance(state["outbox"], list) or not isinstance(state["engine"], dict):
        raise ScannerError("INVALID_V141_STATE")
    return state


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
    sender = os.environ.get("EMAIL_SENDER")
    recipient = os.environ.get("EMAIL_RECEIVER")
    password = os.environ.get("EMAIL_PASSWORD")
    username = os.environ.get("EMAIL_USERNAME") or sender
    if not sender or not recipient or not password or not token:
        raise ScannerError("SMTP_CREDENTIALS_OR_CLAIM_TOKEN_MISSING")
    uncertain = False
    for item in pending:
        details = item["details"]
        p = details["position"]
        message = EmailMessage()
        message["From"], message["To"] = sender, recipient
        message["Subject"] = (
            f'v141 {item["kind"]} | NIFTY {p["strike"]:g} {p["side"]} | {details["reason"]}'
        )
        message["Message-ID"] = f'<{item["id"]}@{sender.rsplit("@", 1)[-1]}>'
        lines = [
            f'Reference alert at {details["observed_at"]}',
            f'Expiry {p["expiry"]}',
            f'Entry ask {p["entry_ask"]:.2f}',
            f'Entry index {p["entry_spot"]:.2f}',
            f'Index stop {p["stop"]:.2f}',
            f'First objective {p["t1"]:.2f}',
        ]
        if details.get("underlying_reference") is not None:
            lines.append(f'Observed index {details["underlying_reference"]:.2f}')
        if details.get("option_bid") is not None:
            lines.append(f'Observed option bid {details["option_bid"]:.2f}')
        message.set_content("\n".join(lines))
        item["smtp_stage"] = "LOCAL_SEND_STARTED"
        save(path, state)
        try:
            with smtplib.SMTP_SSL(
                "smtp.gmail.com", 465, timeout=20, context=ssl.create_default_context()
            ) as client:
                client.login(username, password)
                refused = client.send_message(message)
                if refused:
                    raise smtplib.SMTPRecipientsRefused(refused)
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
    mode = os.environ.get("V141_MODE", "shadow")
    if mode not in ("shadow", "live"):
        parser.error("V141_MODE must be shadow or live")
    default_path = f"state/market_state_v141_{mode}.json"
    path = Path(os.environ.get("STATE_FILE", default_path))
    if path.resolve() == Path("state/market_state_v120_3.json").resolve():
        parser.error("v141 requires its own state file")
    token = os.environ.get("NOTIFICATION_CLAIM_TOKEN", "")
    try:
        now = datetime.now(IST)
        with local_lock(path):
            state = read_state(path) if path.exists() else state_for(now.date())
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
                p = state["position"]
                if (
                    os.environ.get("MANUAL_FLAT_CONFIRMED") != "1"
                    or not p
                    or p["id"] != args.reconcile_flat
                ):
                    raise ScannerError(
                        "POSITION_ID_AND_OPERATOR_FLAT_VERIFICATION_REQUIRED"
                    )
                result = {"decision": "OPERATOR_RECONCILIATION", "position_id": p["id"]}
                state["history"].append(
                    {
                        **p,
                        "closed_at": now.isoformat(),
                        "exit_reason": "OPERATOR_VERIFIED_FLAT_UNKNOWN_FILL",
                    }
                )
                state["position"] = None
                state["engine"]["last_exit_at"] = now.isoformat()
            elif args.requeue_alert:
                event = next(
                    (e for e in state["outbox"] if e["id"] == args.requeue_alert), None
                )
                if (
                    mode != "live"
                    or os.environ.get("MANUAL_ALERT_UNDELIVERED_CONFIRMED") != "1"
                    or not event
                    or event["status"] not in ("CLAIMED", "DELIVERY_UNCERTAIN")
                ):
                    raise ScannerError(
                        "ELIGIBLE_ALERT_ID_AND_OPERATOR_MAILBOX_VERIFICATION_REQUIRED"
                    )
                event.update(
                    status="PENDING", claim=None, manually_requeued_at=now.isoformat()
                )
                event.pop("attempted_at", None)
                result = {"decision": "OPERATOR_REQUEUED_ALERT", "event": event["id"]}
            else:
                if mode == "live" and not args.preopen and not token:
                    raise ScannerError("NOTIFICATION_CLAIM_TOKEN_MISSING")
                result = run_market(
                    state,
                    MarketData(os.environ.get("UPSTOX_ANALYTICS_TOKEN", "")),
                    args.preopen,
                )
                if mode == "live" and not args.preopen:
                    claim_outbox(state, token, datetime.now(IST))
                if mode == "shadow":
                    state["outbox"].clear()
            event = {"version": VERSION, "mode": mode, "at": now.isoformat(), **result}
            save(path, state)
            audit = Path(os.environ.get("AUDIT_DIR", "audit"))
            append_audit(audit / f"market_scan_v141_{mode}_{now.date()}.jsonl", event)
            print(json.dumps(event, allow_nan=False, sort_keys=True))
            return int(args.preopen and result["decision"] == "OPENING_MAP_UNAVAILABLE")
    except DATA_ERRORS as exc:
        print(
            json.dumps({"version": VERSION, "decision": "ERROR", "reason": str(exc)}),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
