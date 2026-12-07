import copy
from datetime import date, datetime, timedelta
import unittest

import v141 as v

OPEN = datetime(2026, 12, 3, 9, 15, tzinfo=v.IST)
EXPIRY = "2026-12-08"
GRID = list(range(25450, 25951, 50))


def candle(at, o, h, low, c):
    return v.Candle(at, o, h, low, c)


def contracts(grid=GRID):
    return [
        {
            "strike_price": strike,
            "instrument_key": f"{strike}-{side}",
            "instrument_type": side,
            "expiry": EXPIRY,
            "lot_size": 65,
        }
        for strike in grid
        for side in ("CE", "PE")
    ]


def sample(at, put_delta=0, call_delta=0):
    rows = [
        {
            "strike": c["strike_price"],
            "side": c["instrument_type"],
            "expiry": EXPIRY,
            "instrument_key": c["instrument_key"],
            "oi": 10000 + (put_delta if c["instrument_type"] == "PE" else call_delta),
        }
        for c in contracts()
    ]
    return v.make_sample(rows, EXPIRY, at)


def quote(at, bid, ask, spot=0):
    return {"timestamp": at.isoformat(), "bid": bid, "ask": ask, "last_price": spot}


class LevelsAndOI(unittest.TestCase):
    def test_opening_map_uses_distinct_zones_and_retains_provenance(self):
        prior = candle(OPEN - timedelta(days=1), 25700, 25850, 25540, 25700)
        end = v.day_time(prior.start, 15, 30)
        closing = {(strike, side): 10 for strike in GRID for side in ("CE", "PE")}
        closing.update(
            {
                (25650, "PE"): 1000,
                (25600, "PE"): 900,
                (25500, "PE"): 800,
                (25800, "CE"): 1000,
                (25900, "CE"): 900,
            }
        )
        result = v.opening_map(prior, EXPIRY, GRID, {}, closing, end)
        self.assertEqual(result["prior_session"], "2026-12-02")
        self.assertEqual(result["source_at"], end.isoformat())
        self.assertEqual(
            [(x["name"], x["anchor"]) for x in result["levels"]],
            [("S1", 25650), ("S2", 25500), ("R1", 25800), ("R2", 25900)],
        )
        self.assertEqual(result["levels"][0]["low"], 25575)
        self.assertEqual(result["levels"][0]["high"], 25675)
        self.assertTrue(all(item["change"] is None for item in result["scores"]["PE"]))
        closing.pop((25650, "PE"))
        with self.assertRaisesRegex(v.ScannerError, "INCOMPLETE_PRIOR_CLOSE_CHAIN"):
            v.opening_map(prior, EXPIRY, GRID, {}, closing, end)

    def test_opening_without_any_positive_buildup(self):
        prior = candle(OPEN - timedelta(days=1), 25700, 25800, 25600, 25700)
        closing = {(s, side): 80 for s in GRID for side in ("CE", "PE")}
        opening = {(s, side): 90 for s in GRID for side in ("CE", "PE")}
        result = v.opening_map(
            prior, EXPIRY, GRID, opening, closing, OPEN - timedelta(hours=18)
        )
        self.assertTrue(
            all(
                r["score"] == 0.8 and r["change"] == -10 for r in result["scores"]["CE"]
            )
        )

    def test_holiday_lookup_and_exact_closing_minute(self):
        monday = date(2026, 12, 7)
        thursday = OPEN.date()
        start = OPEN
        end = v.day_time(start, 15, 30)

        class Historical(v.MarketData):
            omit_final = False

            def __init__(self):
                self.calendar = []

            def bounds(self, session):
                self.calendar.append(session)
                return (start, end) if session == thursday else None

            def historical(self, key, interval, since, until):
                if interval == "days/1":
                    return [[start.isoformat(), 25700, 25840, 25620, 25710]]
                self.asserted_day = since
                final_minute = end - (2 if self.omit_final else 1) * v.MINUTE
                return [
                    [start.isoformat(), 1, 1, 1, 1, 0, 100],
                    [final_minute.isoformat(), 1, 1, 1, 1, 0, 200],
                ]

        api = Historical()
        result = api.prior_map(monday, EXPIRY, contracts())
        self.assertEqual(result["prior_session"], thursday.isoformat())
        self.assertEqual(
            api.calendar,
            [thursday, date(2026, 12, 6), date(2026, 12, 5), date(2026, 12, 4)],
        )
        api.omit_final = True
        with self.assertRaisesRegex(v.ScannerError, "INCOMPLETE_PRIOR_CLOSE_CHAIN"):
            api.prior_map(monday, EXPIRY, contracts())

    def test_live_pressure_exact_threshold_and_expiry_matching(self):
        now = OPEN + 3 * v.MINUTE
        old, latest = sample(OPEN), sample(now, put_delta=100)
        result = v.oi_pressure([old, latest], GRID, 25714, 1, now, EXPIRY)
        self.assertEqual(result["status"], "CONFIRMED")
        self.assertEqual(result["pressure"], 0.005)
        self.assertEqual([r["strike"] for r in result["deltas"]], [25650, 25700, 25750])
        self.assertEqual(
            v.oi_pressure([old, latest], GRID, 25714, -1, now, EXPIRY)["status"],
            "OI_NOT_ALIGNED",
        )
        self.assertEqual(
            v.oi_pressure([old, latest], GRID, 25714, 1, now, "2026-12-15")["status"],
            "OI_UNAVAILABLE",
        )

    def test_single_strike_cannot_confirm_and_bad_identity_is_unavailable(self):
        now = OPEN + 3 * v.MINUTE
        old, latest = sample(OPEN), sample(now)
        latest["legs"]["25700.0:PE"][1] += 4000
        result = v.oi_pressure([old, latest], GRID, 25700, 1, now, EXPIRY)
        self.assertGreater(result["pressure"], 0.005)
        self.assertEqual(result["status"], "OI_NOT_ALIGNED")
        latest["legs"]["25750.0:CE"][0] = "different"
        result = v.oi_pressure([old, latest], GRID, 25700, 1, now, EXPIRY)
        self.assertEqual(result["reason"], "MISSING_COMPARABLE_LEG")

    def test_live_baseline_accepts_the_december_7_receipt_gap(self):
        previous = v.timestamp("2026-12-07T10:01:01.517805+05:30")
        now = v.timestamp("2026-12-07T10:03:55.306462+05:30")
        result = v.oi_pressure(
            [sample(previous), sample(now, put_delta=100)],
            GRID,
            25700,
            1,
            now,
            EXPIRY,
        )
        self.assertEqual(result["status"], "CONFIRMED")
        self.assertAlmostEqual(result["interval_seconds"], 173.788657)

    def test_live_baseline_prefers_the_gap_closest_to_three_minutes(self):
        now = OPEN + 5 * v.MINUTE
        samples = [sample(now - timedelta(seconds=age)) for age in (215, 174, 150)]
        result = v.oi_pressure(
            samples + [sample(now, put_delta=100)], GRID, 25700, 1, now, EXPIRY
        )
        self.assertEqual(result["interval_seconds"], 174)

    def test_live_baseline_rejects_gaps_outside_the_window(self):
        now = OPEN + 3 * v.MINUTE
        latest = sample(now, put_delta=100)
        for interval in (149, 241, 360):
            with self.subTest(interval=interval):
                result = v.oi_pressure(
                    [sample(now - timedelta(seconds=interval)), latest],
                    GRID,
                    25700,
                    1,
                    now,
                    EXPIRY,
                )
                self.assertEqual(
                    result["reason"], "NO_BASELINE_IN_150_240_SECOND_WINDOW"
                )
                self.assertEqual(result["closest_prior_gap_seconds"], interval)
        for interval in (150, 240):
            with self.subTest(interval=interval):
                result = v.oi_pressure(
                    [sample(now - timedelta(seconds=interval)), latest],
                    GRID,
                    25700,
                    1,
                    now,
                    EXPIRY,
                )
                self.assertEqual(result["status"], "CONFIRMED")

    def test_stale_current_sample_cannot_trigger(self):
        now = OPEN + 3 * v.MINUTE
        latest = sample(now, put_delta=100)
        self.assertEqual(
            v.oi_pressure(
                [sample(OPEN), latest],
                GRID,
                25700,
                1,
                now + timedelta(seconds=91),
                EXPIRY,
            )["reason"],
            "NO_FRESH_SNAPSHOT",
        )


class RiskAndManagement(unittest.TestCase):
    def test_risk_boundary_and_candidate_ranking(self):
        plan = v.risk_plan(-1, 25580, 25604.55, 25563.50)
        self.assertAlmostEqual(plan["entry_boundary"], 25588.13)
        self.assertFalse(plan["eligible"])
        self.assertTrue(v.risk_plan(-1, 25590, 25604.55, 25563.50)["eligible"])
        ce = v.strike_candidates(GRID, contracts(), 1, 25652)
        pe = v.strike_candidates(GRID, contracts(), -1, 25652)
        self.assertEqual([x["strike"] for x in ce], [25600, 25550])
        self.assertEqual([x["strike"] for x in pe], [25700, 25750])
        q = {"25700-PE": quote(OPEN, 100, 102), "25750-PE": quote(OPEN, 120, 121)}
        selected, _ = v.choose_contract(pe, q, OPEN, v.Limits(10000, 1000))
        self.assertEqual(selected["strike"], 25750)
        selected, checked = v.choose_contract(pe, q, OPEN, v.Limits(7000, 1000))
        self.assertEqual(selected["strike"], 25700)
        self.assertEqual(checked[1]["reason"], "DEBIT_ABOVE_BUDGET")
        self.assertIsNone(v.choose_contract(pe, q, OPEN, v.Limits(None, None))[0])
        self.assertIsNone(
            v.choose_contract(pe, q, OPEN + v.MINUTE, v.Limits(10000, 1000))[0]
        )

    def test_scan_selects_once_then_pessimistically_handles_same_bar_stop_and_target(
        self,
    ):
        now = OPEN + 15 * v.MINUTE
        state = v.state_for(OPEN.date())
        state["map"] = {
            "prior_session": "2026-12-02",
            "expiry": EXPIRY,
            "prior": v.serialize_bar(
                candle(OPEN - timedelta(days=1), 25700, 25820, 25580, 25700)
            ),
            "levels": [],
        }
        engine = state["engine"]
        engine["through"] = now.isoformat()
        confirmed = now - 3 * v.MINUTE
        base = v.level_at("S1", 25700, "PRIOR_SESSION_OI")
        v.new_setup(
            engine,
            "CONTINUOUS_BEARISH",
            -1,
            base,
            25700,
            25705,
            2,
            [v.level_at("S2", 25650, "PRIOR_SESSION_OI")],
            confirmed,
            confirmed - 3 * v.MINUTE,
        )
        state["samples"] = [sample(confirmed)]
        raw = [
            v.serialize_bar(
                candle(now - (3 - i) * v.MINUTE, 25695, 25700, 25690, 25695)
            )
            for i in range(3)
        ]
        now += timedelta(seconds=20)
        index = {v.INDEX: quote(now, 0, 0, 25695)}
        q = {"25750-PE": quote(now, 100, 101), "25800-PE": quote(now, 110, 112)}
        current = sample(now, call_delta=200)
        args = (
            now,
            OPEN,
            v.day_time(OPEN, 15, 30),
            raw,
            EXPIRY,
            contracts(),
            current,
            index,
            lambda keys: {key: q[key] for key in keys if key in q},
            v.Limits(10000, 1000),
            v.exact_minute(now),
        )
        result = v.scan(state, *args)
        self.assertEqual(result["decision"], "ENTRY")
        self.assertEqual(state["position"]["strike"], 25750)
        self.assertEqual(v.scan(state, *args)["decision"], "POSITION_OPEN")
        self.assertEqual(len(state["outbox"]), 1)
        later = now + 3 * v.MINUTE
        bar = candle(v.exact_minute(now) + v.MINUTE, 25695, 25715, 25645, 25670)
        action = v.manage(state, [bar], {}, None, later, v.day_time(OPEN, 15, 15))
        self.assertEqual(action["reason"], "STRUCTURAL_STOP")
        self.assertIsNone(state["position"])
        self.assertEqual(len(state["outbox"]), 2)

    def test_premium_loss_cannot_use_stale_bid(self):
        state = v.state_for(OPEN.date())
        state["position"] = {
            "id": "test",
            "instrument_key": "25750-PE",
            "opened_at": OPEN.isoformat(),
            "through": OPEN.isoformat(),
            "direction_side": -1,
            "stop": 25800,
            "t1": 25600,
            "entry_ask": 100,
            "lot_size": 65,
            "premium_loss_limit": 500,
        }
        now = OPEN + 3 * v.MINUTE
        stale = {"25750-PE": quote(OPEN, 85, 87)}
        self.assertEqual(
            v.manage(
                copy.deepcopy(state), [], stale, 25700, now, v.day_time(OPEN, 15, 15)
            )["action"],
            "HOLD",
        )
        fresh = {"25750-PE": quote(now, 85, 87)}
        self.assertEqual(
            v.manage(state, [], fresh, 25700, now, v.day_time(OPEN, 15, 15))["reason"],
            "PREMIUM_LOSS_LIMIT",
        )


if __name__ == "__main__":
    unittest.main()
