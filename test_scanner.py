"""Offline integration tests. No credentials, SMTP or live exchange required."""

import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import market_scanner as m
import selection as s

OPEN = m.timestamp("2026-12-15T09:15:00+05:30")
EXP = "2026-12-15"
DEADLINE = m.day_time(OPEN, 15, 15)
M = m.MINUTE
GRID = range(25750, 26300, 50)


class Feed:
    source = "UPSTOX"

    def __init__(self):
        self.at = OPEN
        self.spot = 26005
        self.premium = 100
        self.broken = False

    def clock(self):
        return self.at + m.timedelta(seconds=20)

    def bounds(self, day):
        return OPEN, DEADLINE + 15 * M

    def contracts(self, day):
        return EXP, [
            dict(strike_price=k, instrument_key=f"{k}{l}", instrument_type=l, expiry=EXP, lot_size=65)
            for k in GRID
            for l in s.LEGS
        ]

    def prior_map(self, *args):
        return dict(
            session="2026-12-14",
            expiry=EXP,
            strike_step=50,
            missing=[],
            prior=["2026-12-14", 25920, 25990, 25850, 25950],
            levels=[dict(price=k, role="RESISTANCE", label=f"R{k}") for k in [26000, 26050, 26100]],
        )

    def candles(self, key=m.INDEX):
        result = []
        for n in range((self.at - OPEN) // M):
            a, b = (25975 + n * 10, 25985 + n * 10) if key == m.INDEX else (self.premium, self.premium)
            result.append([(OPEN + n * M).isoformat(), a, b + 1, a - 1, b, 100])
        return result

    def chain(self, *args):
        if self.broken:
            raise m.ProviderError("test outage")
        return [
            dict(
                strike=k,
                side=l,
                expiry=EXP,
                instrument_key=f"{k}{l}",
                oi=(2000 if l == "PE" else 1000)
                + (0 if self.at == OPEN else 200 if l == "PE" else -100),
                ltp=90 if self.at == OPEN else 100 if l == "CE" else 80,
                delta=0.75 if l == "CE" else -0.7,
                gamma=0.002,
                theta=-8.0,
                iv=19.0,
                volume=5000,
            )
            for k in GRID
            for l in s.LEGS
        ]

    def quotes(self, keys):
        return {
            k: dict(
                timestamp=self.clock().isoformat(),
                last_price=self.spot if k == m.INDEX else 15,
                ask=100.0,
                bid=99.8,
            )
            for k in keys
        }


class Pipeline(unittest.TestCase):
    def setUp(self):
        self.api = Feed()
        self.state = m.new_state(OPEN.date())
        self.assertEqual(self.run_at(-24, True)["decision"], "OPENING_MAP_SAVED")
        self.run_at(0)

    def run_at(self, n, pre=False, backup=None):
        self.api.at = OPEN + n * M
        if backup:
            backup.at = self.api.at
        return m.run_market(self.state, self.api, pre, self.api.clock, backup)

    def enter(self):
        r = self.run_at(3)
        self.assertEqual(r["decision"], "ENTRY", r)
        return self.state["position"]

    def refresh_spot(self, value):
        original = self.api.quotes

        def refresh(keys):
            data = original(keys)
            if m.INDIA_VIX not in keys:
                data[m.INDEX]["last_price"] = value
            return data

        self.api.quotes = refresh

    def test_extension_with_room_and_same_atm(self):
        # More than half the 32-point candle beyond 26005 and more than
        # five points of drift. The structure, window and net RR still hold.
        self.refresh_spot(26022)
        p = self.enter()
        self.assertEqual(p["entry_spot"], 26022)
        self.assertGreaterEqual(p["reward_risk"], s.MIN_RR)

    def test_last_quote_cannot_change_atm_or_roll_targets(self):
        self.refresh_spot(26051)
        self.assertEqual(self.run_at(3)["decision"], "ENTRY_MOVED_OR_EXPIRED")
        self.assertIsNone(self.state["position"])
        self.assertFalse(self.state["outbox"])

    def test_last_quote_inside_same_window_reprices_risk(self):
        self.state["map"]["levels"][1]["price"] = 26035
        self.refresh_spot(26020)
        scan = self.run_at(3)
        self.assertEqual(scan["decision"], "NO_ELIGIBLE_STRIKE")
        for r in scan["setup_checks"][0]["strike_checks"]:
            self.assertIn("NET_RR_OR_T2_DECAY", r["failures"])
        self.assertIsNone(self.state["position"])

    def test_first_quote_already_past_nearest_objective(self):
        self.state["map"]["levels"].append(dict(price=26015, role="RESISTANCE", label="NEAR"))
        self.api.spot = 26018
        self.assertEqual(self.run_at(3)["decision"], "FIRST_OBJECTIVE_ALREADY_REACHED")
        self.assertFalse(self.state["outbox"])

    def test_risk_decisions_reproducible_from_audit(self):
        import json

        scan = json.loads(json.dumps(self.run_at(3), allow_nan=False))
        self.assertEqual(scan["decision"], "ENTRY")
        for check in scan["setup_checks"][0]["strike_checks"]:
            replayed = dict(premium_change=check["premium_change"])
            self.assertIsNone(s.risk(replayed, **check["risk_inputs"]))
            for key in ("trail", "rr", "reward", "reward_t2"):
                self.assertEqual(replayed[key], check[key])

    def test_integration(self):
        p = self.enter()
        self.assertEqual(p["strike"], 25950)
        self.assertIn("India VIX", m.format_alert(self.state["outbox"][0])[1])
        self.run_at(3)
        self.assertEqual(len(self.state["outbox"]), 1)
        self.api.premium = 112
        self.run_at(6)
        self.assertEqual(self.state["position"]["premium_stop"], round(112 - p["trail"], 2))
        self.assertFalse(self.state["position"]["target1_hit"])
        self.api.premium = 124
        self.run_at(9)
        self.assertEqual(self.state["position"]["fraction"], 0.5)
        self.assertTrue(self.state["position"]["target2_active_at"])
        self.api.premium = 140
        self.assertEqual(self.run_at(15)["position_action"]["reason"], "T2_REACHED")
        self.assertIsNone(self.state["position"])
        self.assertEqual(
            [x["kind"] for x in self.state["outbox"]], ["ENTRY", "SL_REVISED", "T1", "EXIT"]
        )
        for x in self.state["outbox"]:
            m.format_alert(x)

    def test_trail_before_t1(self):
        self.enter()
        self.api.premium = 150
        self.run_at(6)
        self.api.premium = 125
        self.assertEqual(self.run_at(9)["position_action"]["reason"], "PREMIUM_STOP")

    def test_missing_option(self):
        self.enter()
        candles = self.api.candles
        self.api.candles = lambda key=m.INDEX: candles() if key == m.INDEX else []
        self.assertEqual(self.run_at(6)["decision"], "POSITION_EVENT_UNRESOLVED")
        self.assertEqual(self.run_at(360)["position_action"]["reason"], "SESSION_EXIT")

    def test_outage(self):
        self.api.broken = True
        self.assertEqual(self.run_at(3)["decision"], "MISSING_CHAIN")
        self.assertIsNone(self.state["position"])

    def test_backup(self):
        alt = Feed()
        alt.source = "NSE_LICENSED"
        self.state["samples"][0]["source"] = alt.source
        self.api.broken = True
        self.assertEqual(self.run_at(3, backup=alt)["decision"], "ENTRY")
        self.assertEqual(len(self.state["outbox"]), 1)

    def test_cross_source_blocked(self):
        self.state["samples"][0]["source"] = "NSE_LICENSED"
        self.assertEqual(self.run_at(3)["decision"], "NO_COMPARABLE_CHAIN")

    def test_duplicate_and_delivery(self):
        self.enter()
        now = self.api.clock()
        m.claim(self.state, "test", now)
        self.assertEqual(m.arm_delivery(self.state, "test", now), 1)
        self.assertEqual(m.arm_delivery(self.state, "test", now), 0)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.json"
            m.save(path, self.state)
            self.assertEqual(m.load(path, now.date()), self.state)
            with (
                patch.dict(
                    m.os.environ,
                    EMAIL_SENDER="a@example.org",
                    EMAIL_RECEIVER="b@example.org",
                    EMAIL_PASSWORD="x",
                ),
                patch.object(m.smtplib, "SMTP_SSL") as smtp,
            ):
                smtp.return_value.__enter__.return_value.send_message.return_value = {}
                self.assertEqual(m.deliver(self.state, path, "test"), 0)
                self.assertEqual(m.deliver(self.state, path, "test"), 0)
                self.assertEqual(smtp.call_count, 1)

    def test_cutoff(self):
        self.assertEqual(self.run_at(345)["decision"], "ENTRY_CUTOFF")

    def test_preopen_missing(self):
        self.state["map"] = None
        self.api.prior_map = lambda *args: None
        self.assertEqual(self.run_at(-20, True)["decision"], "OPENING_MAP_UNAVAILABLE")

    def test_missing_greeks(self):
        chain = self.api.chain
        self.api.chain = lambda *args: [dict(r, iv=None) for r in chain()]
        self.assertEqual(self.run_at(3)["decision"], "INCOMPLETE_ENTRY_FEED")

    def test_invalid_quotes(self):
        quotes = self.api.quotes
        self.api.quotes = lambda keys: {k: dict(r, bid=110) for k, r in quotes(keys).items()}
        self.assertEqual(self.run_at(3)["decision"], "NO_ELIGIBLE_STRIKE")

    def test_missing_one_minute(self):
        read = self.api.candles
        self.api.candles = lambda: read()[:-1]
        with patch.object(m.time, "sleep"):
            self.assertEqual(self.run_at(3)["decision"], "INCOMPLETE_SPOT_BAR")

    def test_stale_quotes(self):
        quotes = self.api.quotes
        self.api.quotes = lambda keys: {
            k: dict(v, timestamp=OPEN.isoformat()) for k, v in quotes(keys).items()
        }
        self.assertEqual(self.run_at(3)["decision"], "STALE_SPOT_OR_VIX")

    def test_missing_strike(self):
        old = self.api.chain
        self.api.chain = lambda *args: [r for r in old() if r["instrument_key"] != "26000CE"]
        self.assertEqual(self.run_at(3)["decision"], "NO_COMPARABLE_CHAIN")

    def test_same_direction_lock(self):
        self.state.update(
            last_strategy_exit=dict(side=1, at=OPEN.isoformat()), direction_exits={"1": OPEN.isoformat()}
        )
        self.assertEqual(self.run_at(3)["decision"], "FRESH_STRUCTURE_REQUIRED")

    def test_reversal_requires_own_qualified_signal(self):
        self.state["last_strategy_exit"] = {"side": -1, "at": OPEN.isoformat()}
        self.state["position"] = dict(
            strategy=147,
            id="old",
            strike=26050,
            instrument_type="PE",
            instrument_key="26050PE",
            side=-1,
            trail=12,
            peak=120,
            premium_stop=108,
            target=25900,
            target2=25850,
            stop=26020,
            opened_at=OPEN.isoformat(),
            target1_hit=False,
            monitored_through=OPEN.isoformat(),
            fraction=1.0,
        )
        r = self.run_at(3)
        self.assertEqual(r["decision"], "POSITION_CLOSED")
        self.assertEqual(r["next_setup_decision"], "FRESH_STRUCTURE_REQUIRED")
        self.assertIsNone(self.state["position"])

    def test_same_scan_reversal(self):
        self.state["position"] = dict(
            strategy=147,
            id="old",
            strike=26050,
            instrument_type="PE",
            instrument_key="26050PE",
            side=-1,
            trail=12,
            peak=120,
            premium_stop=108,
            target=25900,
            target2=25850,
            stop=26020,
            opened_at=OPEN.isoformat(),
            target1_hit=False,
            monitored_through=OPEN.isoformat(),
            fraction=1.0,
        )
        price = m.price_event

        def reversal(*args):
            context, signal = price(*args)
            signal["kind"] = "DOUBLE_REJECTION"
            signal["scenario"] = "BEARISH_TO_BULLISH"
            return context, signal

        with patch.object(m, "price_event", reversal):
            r = self.run_at(3)
        self.assertEqual(r["decision"], "ENTRY")
        self.assertEqual([a["kind"] for a in self.state["outbox"]], ["EXIT", "ENTRY"])

    def test_unavailable_calendar(self):
        self.state["session"] = None
        original = self.state.copy()
        self.api.bounds = lambda day: (_ for _ in ()).throw(m.ProviderError("no calendar"))
        with self.assertRaises(m.ProviderError):
            self.run_at(3)
        self.assertEqual(self.state, original)

    def test_day_review(self):
        self.api.at = OPEN + 9 * M
        self.state["minutes"] = self.api.candles()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.jsonl"
            m.append_audit(
                path,
                dict(
                    at=(OPEN + 3 * M).isoformat(),
                    decision="SKIP",
                    setup_checks=[
                        dict(
                            decision="REJECT",
                            signal={"id": "X", "level": 26000, "side": 1, "invalidation": 25960},
                            objectives=[[26050, "R"]],
                        )
                    ],
                ),
            )
            result = m.day_review(path, self.state, DEADLINE)
            self.assertEqual(len(result["rejected_then_spot_t1_before_invalidation"]), 1)

    def test_rollover(self):
        self.enter()
        self.api.at = OPEN + m.timedelta(days=1)
        result = m.run_market(self.state, self.api, False, self.api.clock)
        self.assertEqual(result["position_action"]["reason"], "SESSION_EXIT")
        self.assertNotIn("last_entry_slot", self.state)

    def test_alert_expiration(self):
        self.enter()
        m.claim(self.state, "t", OPEN + 8 * M)
        self.assertEqual(self.state["outbox"][0]["status"], "EXPIRED")

    def test_delivery_ambiguous(self):
        self.enter()
        now = self.api.clock()
        m.claim(self.state, "t", now)
        m.arm_delivery(self.state, "t", now)
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(
                m.os.environ,
                EMAIL_SENDER="a@example.org",
                EMAIL_RECEIVER="b@example.org",
                EMAIL_PASSWORD="x",
            ),
            patch.object(m.smtplib, "SMTP_SSL", side_effect=TimeoutError) as smtp,
        ):
            path = Path(tmp) / "test.json"
            self.assertEqual(m.deliver(self.state, path, "t"), 1)
            self.assertEqual(m.deliver(self.state, path, "t"), 0)
            self.assertEqual(smtp.call_count, 1)
            self.assertEqual(self.state["outbox"][0]["status"], "DELIVERY_UNCERTAIN")

    def test_standby_baseline(self):
        alt = Feed()
        alt.source = "NSE_LICENSED"
        self.run_at(0, backup=alt)
        self.api.broken = True
        r = self.run_at(3, backup=alt)
        self.assertEqual(r["provider"], alt.source)
        self.assertEqual(r["decision"], "ENTRY")

    def test_hold_on_missing_both_providers(self):
        self.enter()
        standby = Feed()
        standby.source = "NSE_LICENSED"
        self.api.candles = standby.candles = lambda *a: []
        with patch.object(m.time, "sleep"):
            self.assertEqual(self.run_at(6, backup=standby)["decision"], "POSITION_EVENT_UNRESOLVED")
        self.assertTrue(self.state["position"])

    def test_prior_map_pipeline(self):
        api = m.MarketData("offline")
        prior = OPEN - m.timedelta(days=1)
        api.bounds = lambda d: (prior, prior + 375 * M)
        _, contracts = self.api.contracts(None)

        def read(key, interval, start, end):
            if key == m.INDEX:
                return [[prior.isoformat(), 25990, 26025, 25900, 26000, 0]]
            return [
                [prior.isoformat(), 1, 2, 1, 1, 10, 1000],
                [(prior + 374 * M).isoformat(), 1, 2, 1, 1, 10, 2000],
            ]

        api.historical = read
        result = api.prior_map(OPEN.date(), EXP, contracts)
        self.assertEqual(result["session"], "2026-12-14")
        self.assertTrue(result["levels"])
        self.assertFalse(result["missing"])

    def test_end_of_day_cli(self):
        from datetime import datetime

        class Fixed(datetime):
            @classmethod
            def now(cls, tz=None):
                return DEADLINE

        self.enter()
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(m, "datetime", Fixed),
            patch.dict(
                m.os.environ,
                V146_MODE="shadow",
                STATE_FILE=tmp + "/session.json",
                AUDIT_DIR=tmp,
                UPSTOX_ANALYTICS_TOKEN="test",
                NSE_GATEWAY_URL="",
            ),
            patch("builtins.print"),
        ):
            path = Path(tmp) / "session.json"
            m.save(path, self.state)
            with patch.object(
                m.MarketData, "get", side_effect=AssertionError("network at session close")
            ):
                self.assertEqual(m.main(["--scan"]), 0)
            self.assertIsNone(m.load(path, OPEN.date())["position"])
            self.assertIn("SESSION_EXIT", next(Path(tmp).glob("*.jsonl")).read_text())


class Logic(unittest.TestCase):
    def rows(self, side):
        legs = s.LEGS if side == 1 else s.LEGS[::-1]
        own, other = legs
        return [
            dict(
                strike=k,
                oi={own: 100, other: 200},
                change_pct={own: -3, other: 8},
                indicative_premium_flow={
                    own: dict(inference="WRITING_UNWIND", premium_change=5),
                    other: dict(inference="WRITING_BUILDUP", premium_change=-4),
                },
            )
            for k in range(5)
        ]

    def test_both_directions(self):
        for side in (1, -1):
            rows = self.rows(side)
            checks = s.assess_oi(rows, side, 0.1)
            self.assertEqual(
                [r["strike"] for r in checks if not r["failures"]], [2 - side, 2 - 2 * side]
            )
            for i in [2 - side, 2 - 2 * side]:
                rows[i]["oi"] = dict(CE=100, PE=100)
            self.assertIsNone(s.rank(s.assess_oi(rows, side, 0.1)))

    def test_dual(self):
        rows = self.rows(1)
        rows[3]["change_pct"]["CE"] = 5
        rows[3]["indicative_premium_flow"]["CE"]["inference"] = "WRITING_BUILDUP"
        self.assertTrue(all("TWO_SIDED_WRITING" in r["failures"] for r in s.assess_oi(rows, 1, 0.1)))

    def test_small_writing_cannot_evade_veto(self):
        for side in (-1, 1):
            own, defense = s.LEGS[::side]
            rows = self.rows(side)
            rows[2]["change_pct"][own] = 0.01
            rows[2]["indicative_premium_flow"][own] = dict(
                inference="WRITING_BUILDUP", premium_change=-1
            )
            for r in s.assess_oi(rows, side, 0.1):
                self.assertIn("OPPOSING_WRITING", r["failures"])
                self.assertIn("TWO_SIDED_WRITING", r["failures"])
            for row in rows:
                del row["indicative_premium_flow"][defense]
            for r in s.assess_oi(rows, side, 0.1):
                self.assertIn("OPPOSING_WRITING", r["failures"])
                self.assertNotIn("TWO_SIDED_WRITING", r["failures"])

    def test_relative_floor_scope_and_no_lookahead(self):
        rows = self.rows(1)

        def sample(at, ce, source="UPSTOX", expiry=EXP):
            return dict(
                received_at=at.isoformat(),
                source=source,
                expiry=expiry,
                legs={
                    "0.0:CE": ["c", ce],
                    "0.0:PE": ["p", 100],
                    "1.0:CE": ["c1", 1],
                    "1.0:PE": ["p1", 99],
                },
            )

        samples = [
            sample(OPEN, 80),
            sample(OPEN + m.THREE, 1),
            sample(OPEN, 1, source="NSE"),
            sample(OPEN, 1, expiry="2026-12-22"),
            sample(OPEN - m.timedelta(days=1), 1),
        ]
        floors = m.oi_floors(samples, rows, OPEN + m.THREE, "UPSTOX", EXP)
        self.assertAlmostEqual(floors[0], 20 / 180)
        self.assertAlmostEqual(floors[1], 1 / 3)
        self.assertEqual(floors[2], 1.0)

    def test_neighbour_flow_alone_never_qualifies_a_strike(self):
        for side in (-1, 1):
            own, other = s.LEGS[::side]
            rows = self.rows(side)
            for row in rows:
                row["oi"] = {own: 200, other: 100}
            for check in s.assess_oi(rows, side, 0.1):
                self.assertIn("INSUFFICIENT_OI_DOMINANCE", check["failures"])
            rows[2 - 2 * side]["oi"] = {own: 100, other: 200}
            second = s.assess_oi(rows, side, 0.1)[1]
            self.assertFalse(second["failures"])
            self.assertEqual(len(second["neighbours"]), 2)
            rows[2]["indicative_premium_flow"][own]["premium_change"] = -1
            second = s.assess_oi(rows, side, 0.1)[1]
            self.assertIn("NO_NEIGHBOUR_CONFIRMATION", second["failures"])

    def test_rank(self):
        a = dict(
            gap=100,
            dominance=0.25,
            fresh=3,
            premium_change=5,
            ask=100,
            spread=0.1,
            volume=400,
            delta=0.6,
            rr=2,
            offset=1,
            failures=[],
        )
        b = dict(a, gap=300, offset=2)
        self.assertIs(s.rank([a, b]), b)
        b["failures"] = ["stale"]
        self.assertIs(s.rank([a, b]), a)

    def test_stop_monotonic(self):
        rng = random.Random(147)
        for i in range(1000):
            p = dict(
                side=1,
                peak=100,
                premium_stop=85,
                trail=rng.uniform(12, 15),
                target=110,
                target2=120,
                target1_hit=False,
                stop=90,
            )
            for _ in range(20):
                before = p["premium_stop"]
                result = s.protection(p, 100, rng.uniform(85, 120))
                self.assertGreaterEqual(p["premium_stop"], before)
                if result != "HOLD":
                    break

    def test_target_only_on_spot(self):
        p = dict(
            side=-1,
            peak=100,
            premium_stop=85,
            trail=15,
            target=90,
            target2=80,
            target1_hit=False,
            stop=110,
        )
        self.assertEqual(s.protection(p, 91, 180), "HOLD")
        self.assertEqual(s.protection(p, 90, 180), "T1")
        self.assertEqual(s.protection(p, 80, 170), "T2_REACHED")
        self.assertEqual(s.protection(p, 80, 165), "PREMIUM_STOP")
        self.assertEqual(s.protection(p, 110, 180), "STRUCTURAL_STOP")

    def test_wrong_feed(self):
        with self.assertRaises(m.ProviderError):
            m.LicensedNSE("https://www.nseindia.com", "token")

    def test_api_chain(self):
        feed = m.MarketData("local")
        _, contracts = Feed().contracts(None)
        row = dict(
            underlying_key=m.INDEX,
            expiry=EXP,
            strike_price=26000,
            call_options=dict(
                instrument_key="26000CE",
                market_data=dict(oi=200, volume=1200, ltp=125, bid_price=124.9, ask_price=125.1),
                option_greeks=dict(delta=0.68, iv=14.8, theta=-11, gamma=0.001),
            ),
        )
        with patch.object(feed, "get", return_value=[row]):
            sample = m.oi_sample(feed.chain(EXP, contracts), EXP, OPEN)
            self.assertEqual(sample["quotes"]["26000.0:CE"]["iv"], 14.8)
        with patch.object(feed, "get", return_value=[row, row]):
            with self.assertRaises(m.ProviderError):
                feed.chain(EXP, contracts)

    def test_risk(self):
        def check(dist=40, remain=250, expiry=False, **opts):
            r = {"premium_change": 4}
            greeks = dict(iv=16, delta=0.75, theta=-10, gamma=0.001, volume=200)
            greeks.update(opts)
            return s.risk(
                r, 1, 26000, (26000 + dist, 26100), 16, remain, expiry, 99.8, 100, greeks, 65, 0.75
            )

        self.assertEqual(check(dist=14), "NET_RR_OR_T2_DECAY")
        self.assertEqual(check(remain=5), "INSUFFICIENT_REMAINING_MOVE")
        self.assertEqual(check(expiry=True, gamma=0.02), "EXPIRY_GAMMA_RISK")
        self.assertEqual(check(theta=-500), "NET_RR_OR_T2_DECAY")
        self.assertEqual(check(volume=0), "ILLIQUID")
        self.assertEqual(check(delta=-0.5), "INVALID_GREEKS")
        self.assertEqual(check(iv=float("nan")), "MISSING_GREEKS_OR_VOLUME")
        self.assertIsNone(check())

    def test_independent_target_decay(self):
        greeks = dict(iv=16, delta=0.75, theta=-60, gamma=0.001, volume=200)
        for side in (1, -1):
            r = {"premium_change": 4}
            greeks["delta"] = 0.75 * side
            self.assertIsNone(
                s.risk(
                    r,
                    side,
                    26000,
                    (26000 + 40 * side, 26000 + 70 * side),
                    16,
                    300,
                    False,
                    99.8,
                    100,
                    greeks,
                    65,
                    0.75,
                )
            )
            self.assertLess(r["minutes_t1"], r["minutes_t2"])
            self.assertLess(r["minutes_t2"], 300)
            self.assertAlmostEqual(r["theta_cost_t2"], 60 * r["minutes_t2"] / 375)
            self.assertGreater(r["reward_t2"], r["reward"])

    def test_close_boundary(self):
        self.assertEqual(m.decision_close(OPEN, OPEN + 3 * M), OPEN)
        self.assertEqual(m.decision_close(OPEN, OPEN + 3 * M + m.timedelta(seconds=1)), OPEN + 3 * M)

    def test_stronger_buying_is_not_writing(self):
        rows = self.rows(-1)
        for row in rows:
            row["change_pct"]["PE"] = 15
            row["indicative_premium_flow"]["PE"]["inference"] = "BUYING_BUILDUP"
        self.assertTrue(all(not r["failures"] for r in s.assess_oi(rows, -1, 0.10)))

    def test_bad_candle(self):
        bar = [OPEN.isoformat(), 100, 90, 80, 95]
        with self.assertRaises(m.DataError):
            m.parse_candles([bar], OPEN + 3 * M)

    def test_historical_source(self):
        import json
        from glob import glob

        paths = glob("audit/market_scan_v146_live_2026-12-15.jsonl")
        if not paths:
            self.skipTest("historical archive unavailable")
        with open(paths[0]) as f:
            records = [json.loads(line) for line in f]
        for r in records:
            if (r.get("expected_through") or "")[11:16] == "09:24":
                rows = r["oi_update"]["window"]
                passed = [t["strike"] for t in s.assess_oi(rows, -1, 0.30) if not t["failures"]]
                self.assertEqual(passed, [26050, 26100])
                return
        self.fail("missing 09:24 scan")
