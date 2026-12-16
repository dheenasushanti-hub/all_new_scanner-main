"""Symmetric trend, reversal and range tests for the v147.1 gates."""

import unittest
from datetime import datetime

import market_scanner as m
import selection as s

OPEN = datetime(2026, 12, 16, 9, 15, tzinfo=m.IST)


def path(points, side):
    values = [26000 + side * x for x in points]
    return [
        m.Candle(OPEN + i * m.THREE, left, max(left, right) + 1, min(left, right) - 1, right)
        for i, (left, right) in enumerate(zip(values, values[1:]))
    ]


class MarketScenarios(unittest.TestCase):
    def test_trends_without_fixed_crossings(self):
        for side in (1, -1):
            bars = path([0, 10, 20, 30, 40, 60], side)
            minutes = []
            for b in bars:
                for n in range(3):
                    a = b.open + (b.close - b.open) * n / 3
                    z = b.open + (b.close - b.open) * (n + 1) / 3
                    minutes.append(m.Candle(b.start + n * m.MINUTE, a, max(a, z) + 1, min(a, z) - 1, z))
            ctx, sig = m.price_event(minutes, OPEN, OPEN + 5 * m.THREE, None)
            self.assertEqual(sig["level_label"], "RECENT_RANGE_BREAK")
            self.assertEqual(sig["side"], side)
            self.assertEqual(ctx["regime"], "CONTINUOUS_BULLISH" if side > 0 else "CONTINUOUS_BEARISH")
            self.assertIsNone(s.price_check(sig, ctx, minutes[-1], minutes[-1].close, False))

    def test_small_directional_body_and_close_follow_through(self):
        for side in (1, -1):
            bar = path([0, 1], side)[0]
            signal = dict(side=side, kind="CONTINUATION", level=26000, invalidation=26000 - side)
            ctx = dict(open=bar.open, close=bar.close, high=26010, low=25990, previous_close=26000)
            for expiry in (False, True):
                self.assertIsNone(s.price_check(signal, ctx, bar, bar.close, expiry))
                stalled = dict(ctx, previous_close=bar.close + side)
                self.assertEqual(
                    s.price_check(signal, stalled, bar, bar.close, expiry), "NO_CLOSE_FOLLOW_THROUGH"
                )
                contrary = dict(ctx, open=bar.close + side)
                self.assertEqual(
                    s.price_check(signal, contrary, bar, bar.close, expiry), "DIRECTION_NOT_CONFIRMED"
                )

    def test_first_countertrend_break_needs_rejection(self):
        for side in (1, -1):
            bars = path([60, 50, 40, 30, 20, 70], side)
            at = bars[-1].start + m.THREE
            ctx = {"through": at.isoformat(), "close": bars[-1].close}
            self.assertFalse(
                m.directional_context(bars, at, ctx, [dict(side=side, kind="CONTINUATION")])
            )
            self.assertEqual(ctx["recent_structure"]["breakout"], side)

    def test_confirmed_reversals_both_directions(self):
        for side in (1, -1):
            bars = path([60, 50, 40, 30, 20, 48], side)
            at = bars[-1].start + m.THREE
            ctx = {"through": at.isoformat(), "close": bars[-1].close}
            sig = dict(
                side=side,
                kind="DOUBLE_REJECTION",
                scenario="BEARISH_TO_BULLISH" if side > 0 else "BULLISH_TO_BEARISH",
            )
            signals = m.directional_context(bars, at, ctx, [sig])
            self.assertEqual(ctx["regime"], sig["scenario"])
            self.assertEqual(signals[0]["confirmation_level"], 26000 + side * 31)

    def test_countertrend_bounce_is_not_reversal(self):
        for side in (1, -1):
            bars = path([60, 50, 40, 30, 20, 25], side)
            at = bars[-1].start + m.THREE
            ctx = {"through": at.isoformat(), "close": bars[-1].close}
            sig = dict(side=side, kind="DOUBLE_REJECTION", scenario="REVERSAL")
            self.assertFalse(m.directional_context(bars, at, ctx, [sig]))

    def test_range_rejects_both_directions(self):
        for side in (1, -1):
            bars = path([0, 10, -10, 8, -6, 6], side)
            at = bars[-1].start + m.THREE
            ctx = {"through": at.isoformat(), "close": bars[-1].close}
            candidates = [dict(side=side, kind=k) for k in ("DOUBLE_REJECTION", "CONTINUATION")]
            self.assertFalse(m.directional_context(bars, at, ctx, candidates))
            self.assertEqual(ctx["regime"], "SIDEWAYS")

    def test_gap_and_future_bar(self):
        bars = path([0, 10, 20, 30, 40, 60], 1)
        at = bars[-1].start + m.THREE
        ctx = {"through": at.isoformat(), "close": bars[-1].close}
        self.assertFalse(m.directional_context(bars[:2] + bars[3:], at, ctx, []))
        self.assertEqual(ctx["regime"], "DATA_GAP")
        self.assertFalse(
            m.directional_context(
                bars,
                at - m.THREE,
                dict(through=(at - m.THREE).isoformat(), close=bars[-2].close),
                [{"side": 1}],
            )
        )

    def test_reclaimed_range_on_fresh_quote(self):
        for side in (1, -1):
            bar = path([0, 20], side)[0]
            signal = dict(side=side, kind="CONTINUATION", level=26000, invalidation=26000 - side)
            ctx = dict(
                open=bar.open,
                close=bar.close,
                high=bar.high,
                low=bar.low,
                recent_structure=dict(breakout=side, high=26010, low=25990),
            )
            self.assertEqual(
                s.price_check(signal, ctx, bar, 26000 + side * 5, False), "BREAKOUT_RECLAIMED"
            )

    def test_opening_reversal_requires_live_confirmation(self):
        for side in (-1, 1):
            bars = path([10, 5, 0, 5.5], side)
            at = bars[-1].start + m.THREE
            ctx = dict(
                through=at.isoformat(),
                close=bars[-1].close,
                open=bars[-1].open,
                low=bars[-1].low,
                high=bars[-1].high,
            )
            signal = dict(
                side=side,
                kind="WICK_RETEST",
                level=26000,
                invalidation=26000 - side,
                scenario="REVERSAL",
            )
            admitted = m.directional_context(bars, at, ctx, [signal])[0]
            edge = admitted["confirmation_level"]
            self.assertEqual(
                s.price_check(admitted, ctx, bars[-1], edge, False), "REVERSAL_NOT_CONFIRMED"
            )
            self.assertIsNone(s.price_check(admitted, ctx, bars[-1], edge + side, False))

    def test_weakening_never_removes_confirmed_level(self):
        for side in (1, -1):
            own, defense = s.LEGS[::side]
            changes = {defense: 12, own: 4}
            flow = {defense: dict(inference="WRITING_BUILDUP"), own: dict(premium_change=5)}
            price = 26000 + side * 10
            row = dict(
                oi={own: 150, defense: 100},
                strike=price,
                change_pct=changes,
                indicative_premium_flow=flow,
                prior_flow=flow,
                prior_oi={own: 155, defense: 100},
                prior_change_pct=changes,
            )
            self.assertTrue(s.weakening_wall(row, side))
            self.assertEqual(s.levels(side, 26000, {}, [row], [(price, "MAP")], 50), [(price, "MAP")])
            ctx = dict(
                defended_intraday=[dict(role="RESISTANCE" if side == 1 else "SUPPORT", level=price)]
            )
            self.assertEqual(s.levels(side, 26000, ctx, [row], [], 50), [(price, "DEFENDED_INTRADAY")])
            self.assertFalse(s.weakening_wall(dict(row, prior_flow={}), side))
            self.assertFalse(s.weakening_wall(dict(row, oi={own: 200, defense: 100}), side))


class RecordedScans(unittest.TestCase):
    """Exercise the actual candles present at dispatch, including revisions."""

    def test_december_15_and_16(self):
        import json
        import subprocess
        from pathlib import Path

        from replay_checks import git, historical_prices

        for date, version, slot, rev, expected in [
            (
                15,
                146,
                "09:24",
                "7fa5b52eec5454ff32d9b1e7b3a746c4be75da49",
                ["NEEDS_QUOTES_AND_GREEKS 26050 PE", "NEEDS_QUOTES_AND_GREEKS 26100 PE"],
            ),
            (
                16,
                147,
                "09:30",
                "663efd4bf925d0ab621252d5879fead2ba394ea4",
                ["NEEDS_QUOTES_AND_GREEKS 25900 PE"],
            ),
            (16, 147, "11:24", "2d6a876deeedbd8487223a36f95c9d75576885cf", ["SIDEWAYS_INSIDE_RANGE"]),
        ]:
            with self.subTest(date=date, slot=slot):
                audit = Path(__file__).parent / f"audit/market_scan_v{version}_live_2026-12-{date}.jsonl"
                records = {
                    r.get("expected_through", "")[11:16]: r
                    for r in map(json.loads, audit.read_text().splitlines())
                }
                try:
                    state = json.loads(git("show", rev + ":state/market_state_v145_live.json"))
                except subprocess.CalledProcessError:
                    if git("rev-parse", "--is-shallow-repository").strip() == b"true":
                        self.skipTest("Needs full Git history for recorded scans")
                    raise
                record = records[slot]
                through = m.timestamp(record["expected_through"])
                window = [r["strike"] for r in record["oi_update"]["window"]]
                sample = state["samples"][-1]
                prev = state["samples"][-2]
                self.assertEqual(sample["received_at"], record["chain_received_at"])
                rows = m.window_evidence(
                    state["samples"],
                    through,
                    sample["expiry"],
                    sample,
                    prev,
                    window,
                    m.compare_chain(sample, prev, window),
                )
                floors = m.oi_floors(
                    state["samples"][:-1], rows, through, sample["source"], sample["expiry"]
                )
                self.assertEqual(historical_prices(record, rev, rows, floors), expected)
