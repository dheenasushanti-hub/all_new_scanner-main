"""Offline decision, adapter, state and notification regressions for v5.2."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import market_scanner as m

DAY = date(2026, 1, 6)
OPENS = m.instant(DAY, 9, 15)
CLOSES = m.instant(DAY, 15, 30)
RULES = m.Rules()


def at(minute, seconds=0):
    return OPENS + minute * m.MINUTE + timedelta(seconds=seconds)


def reading(price, instant, **fields):
    return dict(timestamp=m.iso(instant), last_price=price, **fields)


def option(strike, leg, bid, oi, at_):
    return dict(
        instrument_key=f"{strike}_{leg}", strike=strike, side=leg, lot_size=65,
        expiry=DAY.isoformat(), oi=oi, volume=6500, bid=bid, ask=bid + 0.2, ltp=bid,
        iv=14, delta=0.75 if leg == "CE" else -0.75, gamma=0.001,
        market_at=m.iso(at_), tick_size=0.05,
    )


def chain(slot, spot, bid, oi, source="UPSTOX", route="OPTION_CHAIN"):
    time = at(slot, 8)
    rows = [
        option(strike, leg, bid if leg == "CE" else 260 - bid, oi if leg == "CE" else 250000,
               time)
        for strike in range(25100, 25501, 50) for leg in ("CE", "PE")
    ]
    return dict(source=source, expiry=DAY.isoformat(), oi_basis=route, received_at=m.iso(at(slot, 12)),
                event_at=m.iso(time), spot_value=spot, rows=rows)


def context(slot):
    return dict(open=OPENS, close=CLOSES, scan=at(slot), now=at(slot, 18),
                exit=m.instant(DAY, 15, 15), source="UPSTOX", bars=[], options=[],
                listed_expiry=DAY.isoformat())


def make_position():
    return dict(
        id="integration-position", delivery="replay", status="OPEN", provider="UPSTOX",
        instrument_key="25250_CE", instrument_type="CE", expiry=DAY.isoformat(),
        strike=25250, side=1, lot_size=65, opened_at=m.iso(at(3, 20)),
        stop=25275, premium_stop=88, initial_premium_stop=88, entry_ask=100, entry_estimate=100,
        entry_spot=25300, target=25315, target2=25345, premium_targets=[120, 160],
        target_basis=["OI_DEFENDED", "OI_DEFENDED"], fraction=1, setup_id="episode",
        entry_risk_stop=88, risk_policy={"premium_stop_points": 12}, forward_test=True,
    )


def tape(price, stamp, bid):
    return dict(source="UPSTOX", expiry=DAY.isoformat(), key="25250_CE",
                quote=reading(bid, stamp, bid=bid, ask=bid + 0.2, bid_size=130),
                spot_quote=reading(price, stamp))


def runner_price():
    return dict(protected=1, progress=26, gap=None, regime="CONTINUOUS_BULLISH",
                pause=False, noise=5, a=24, a10=50,
                corridor={"floor": {"level": 25300}, "ceiling": {"level": 25350}})


class StructureTests(unittest.TestCase):
    def test_remote_closes_cannot_flip_untouched_level(self):
        item = m.ladder_item(25300, {"PE": 2000, "CE": 500}, OPENS, "PRIOR")
        for i in range(4):
            bar = m.Bar(at(i), 25265, 25269, 25258, 25260, 0)
            m.advance_level(item, bar, 5, 4)
            m.accept_levels({"wall": item}, None, bar, 4, at(i + 1))
        self.assertEqual((item["role"], item["interaction"], item["flips"]), (1, "UNTESTED", 0))

    def test_provisional_failed_break_and_accepted_retest(self):
        item = m.ladder_item(25300, {"PE": 2000, "CE": 500}, OPENS, "PRIOR")
        bars = [(25303, 25306, 25296, 25298), (25298, 25308, 25297, 25306),
                (25306, 25306, 25285, 25291), (25291, 25293, 25285, 25288),
                (25288, 25293, 25280, 25286), (25286, 25301, 25285, 25290)]
        seen = []
        for i, ohlc in enumerate(bars):
            bar = m.Bar(at(i), *ohlc, 0)
            m.advance_level(item, bar, 5, 4)
            m.accept_levels({"wall": item}, None, bar, 4, at(i + 1))
            seen.append(item["interaction"])
        self.assertEqual(seen, ["WEAKENING", "FAILED_BREAK", "PROVISIONAL_BREAK",
                                "PROVISIONAL_BREAK", "ACCEPTED_BREAK", "RETEST_HELD"])
        self.assertEqual(item["role"], -1)

    def test_current_oi_accepts_a_test_only_at_current_receipt(self):
        item = m.ladder_item(25300, {"PE": 2000, "CE": 500}, OPENS, "PRIOR")
        a = m.Bar(at(0), 25302, 25303, 25296, 25298, 0)
        b = m.Bar(at(1), 25298, 25301, 25293, 25295, 0)
        for bar in (a, b):
            m.advance_level(item, bar, 5, 4)
        m.accept_levels({"wall": item}, None, b, 4, at(2))
        self.assertEqual(item["role"], 1)
        receipt = m.iso(at(2, 12))
        item.update(last_observed=receipt, interest={
            "PE": {"flow": {"mid_change": 4, "oi_change": -150, "classification": "COVERING"}},
            "CE": {"flow": {"mid_change": -2, "oi_change": 200, "classification": "WRITING"}},
        })
        m.accept_levels({"wall": item}, receipt, b, 4, at(2, 12))
        self.assertEqual((item["role"], item["accepted_at"], item["acceptance_basis"]),
                         (-1, receipt, "PRICE_AND_PAIRED_OI"))

    def test_future_candles_and_duplicate_dispatch(self):
        frame = dict(opens=m.iso(OPENS), closes=m.iso(CLOSES), dispatch_at=m.iso(at(3)),
                     decision_at=m.iso(at(3, 15)), spot_minutes=[
                         [m.iso(at(i)), 25300 + i, 25304 + i, 25298 + i, 25303 + i, 0]
                         for i in range(3)
                     ])
        state, decision, audit, events = m.process_scan(frame, {}, m.ScanConfig(mode="replay"))
        future = {**frame, "spot_minutes": [*frame["spot_minutes"],
                  [m.iso(at(3)), 25300, 25400, 25000, 25000, 0]]}
        self.assertEqual(m.process_scan(future, {}, m.ScanConfig(mode="replay")),
                         (state, decision, audit, events))
        _, duplicate, _, alerts = m.process_scan(future, state, m.ScanConfig(mode="replay"))
        self.assertEqual(duplicate["decision"], "DUPLICATE_SCAN")
        self.assertEqual(alerts, [])

    def test_preserved_anchored_family(self):
        memory = {}
        px = dict(noise=4, a=20, a10=40, step=50)
        grid = list(range(25100, 25501, 50))
        s = dict(side=1, anchor=25295, candidate=True, price_ready=True, pattern="BOUNDARY_DEFENCE",
                 test_at=m.iso(at(1)), first_test=m.iso(at(1)), level=25300, trigger_level=25305,
                 reason="CONFIRMED", reasons=[], evidence={"progress": 8}, priority=(True,))
        one, _ = m.prepare_corridor(memory, [s], px, context(3), 25318, grid, None)
        two, _ = m.prepare_corridor(memory, [s], px, context(6), 25332, grid, None)
        self.assertEqual(one["id"], two["id"])
        self.assertEqual(two["strikes"], [25250, 25200])

    def test_unverified_map_still_seeds_prior_price_range(self):
        previous = DAY - timedelta(days=1)
        opens = m.instant(previous, 9, 15)
        frame = dict(opens=m.iso(OPENS), closes=m.iso(CLOSES), dispatch_at=m.iso(at(3)),
                     decision_at=m.iso(at(3, 12)), spot_minutes=[
                         [m.iso(at(i)), 25300, 25315, 25298, 25310 + i, 0] for i in range(3)
                     ], prior_session=dict(opens=m.iso(opens), closes=m.iso(m.instant(previous, 15, 30)),
                                           bars_by_width={"10": [[m.iso(opens), 25275, 25345, 25255, 25320, 0]], "3": []}))
        _, d, a, events = m.process_scan(frame, {}, m.ScanConfig(mode="replay"))
        self.assertIn("PRIOR_OBSERVED_HIGH", [level[2] for level in a["price_context"]["levels"]])
        self.assertEqual(a["price_context"]["map_issue"], "NO_OPENING_MAP")
        self.assertNotEqual(d["decision"], "ENTRY")
        self.assertFalse(events)


class ParticipationTests(unittest.TestCase):
    def samples(self):
        prices = [112, 108, 104, 98, 92, 98]
        interest = [100000, 130000, 150000, 180000, 210000, 200000]
        captures = [chain(i * 3, 25300 + i, price, oi)
                    for i, (price, oi) in enumerate(zip(prices, interest, strict=True))]
        return captures

    def test_rolling_windows_and_persistent_writing(self):
        captures = self.samples()
        latest = captures[-1]
        h = m.participation_history(latest, captures[:-1], context(15), RULES, 25305)
        rolling = m.strike_participation(m.Option.read(latest["rows"][0]), h, context(15), RULES)
        self.assertEqual(list(rolling["windows"]), ["3", "6", "9", "15"])
        self.assertEqual(rolling["windows"]["15"]["writing"], 4)
        self.assertEqual(rolling["intervals"][0]["classification"], "COVERING")
        quality = m.participation_quality(rolling, {"aligned": True}, {"emerging": True}, 0.2)
        self.assertTrue(quality["persistent_writing"])
        self.assertFalse(quality["recovered"])
        locked_market = dict(intervals=[dict(classification="WEAK_OR_UNCHANGED", bid_change=0,
                                             neighbour_support=0, neighbours=2, oi_change=0)])
        self.assertEqual(m.participation_quality(locked_market, {}, {}, 0)["quality"], 0)

    def test_roll_stops_at_route_or_contract_identity_change(self):
        captures = self.samples()
        latest = captures[-1]
        captures[2]["oi_basis"] = "FULL_MARKET_QUOTES"
        h = m.participation_history(latest, captures[:-1], context(15), RULES, 25305)
        self.assertEqual(len(h), 2)
        captures[-2]["rows"][0]["lot_size"] = 130
        h = m.participation_history(latest, captures[:-1], context(15), RULES, 25305)
        r = m.strike_participation(m.Option.read(latest["rows"][0]), h, context(15), RULES)
        self.assertEqual(r, {"intervals": [], "windows": {}})

    def test_genuine_recovery_is_eligible(self):
        captures = self.samples()
        for row in captures[-2]["rows"]:
            if row["side"] == "CE":
                row.update(bid=107, ask=107.2, oi=160000)
        for row in captures[-1]["rows"]:
            if row["side"] == "CE":
                row.update(bid=125, ask=125.2, oi=50000)
        h = m.participation_history(captures[-1], captures[:-1], context(15), RULES, 25305)
        r = m.strike_participation(m.Option.read(captures[-1]["rows"][0]), h, context(15), RULES)
        q = m.participation_quality(r, {"aligned": True, "migration": [25300]}, {"emerging": True}, 0.2)
        self.assertTrue(q["persistent_writing"] and q["recovered"] and q["sustained"])

    def test_unknown_theta_uses_favourable_bid_erosion_only(self):
        row = option(25250, "CE", 110, 10000, at(300, 5))
        roll = {"intervals": [
            dict(minutes=3, move=4, bid_change=-3, iv_change=-0.4),
            dict(minutes=3, move=-20, bid_change=-80, iv_change=-0.2),
        ]}
        result = m.premium_decay(m.Option.read(row), row, True, roll, 0.75, 25300, 110,
                                 context(300), at(300, 10))
        self.assertIsNone(result["theta_per_minute"])
        self.assertEqual(result["decay_per_minute"], 2)
        self.assertEqual(result["decay_samples"], 1)
        self.assertEqual(result["extrinsic"], 60)
        self.assertAlmostEqual(result["iv_trend"], -0.3)
        self.assertLess(m.premium_projection(110, 0.75, 0, 2, 0.05, 25, 5),
                        m.premium_projection(110, 0.75, 0, 0, 0.05, 25, 5))

    def test_expiry_reserve_and_explicit_greek_units(self):
        row = option(25250, "CE", 110, 10000, at(310, 5))
        result = m.premium_decay(m.Option.read(row), row, False, {"intervals": []}, 0.75, 25300, 110,
                                 context(310), at(310, 10))
        self.assertGreater(result["decay_per_minute"], 0)
        self.assertEqual(result["decay_basis"], "EXTRINSIC_EXPIRY_RESERVE")
        self.assertIsNone(m.normalize_theta({"theta": -45}))
        self.assertEqual(m.normalize_theta({"theta": -1440, "theta_unit": "CALENDAR_DAY"}), -1)
        self.assertEqual(m.normalize_theta({"theta": -375, "theta_unit": "TRADING_DAY_375M"}), -1)


class RunnerTests(unittest.TestCase):
    def test_prior_verified_evidence_and_non_retroactive_pending(self):
        p = make_position()
        p.update(target1_hit=True, trail_peak=125, premium_stop=105)
        snap = context(9)
        quote = m.Reading(at(9, 5), 131)
        path = dict(prior_bid=125, evidence=dict(at=m.iso(at(9, 12)), supporting=False, comparable=True),
                    previous_evidence=dict(slot=m.iso(at(6)), at=m.iso(at(6, 10)), comparable=True,
                                           supporting=True, directional=True))
        self.assertEqual(m.trail_condition(snap, p, runner_price(), quote, 25320, path, RULES), "DIRECTIONAL")
        path["previous_evidence"]["slot"] = m.iso(at(3))
        self.assertEqual(m.trail_condition(snap, p, runner_price(), quote, 25320, path, RULES), "AWAIT_OI_RECEIPT")
        m.protect_runner(p, quote.price, quote.at, "AWAIT_OI_RECEIPT")
        self.assertEqual((p["trail_peak"], p["premium_stop"]), (131, 105))
        m.protect_runner(p, None, at(9, 12), "OI_WEAK_OR_MIXED")
        self.assertEqual(p["premium_stop"], 116)
        m.protect_runner(p, 132, at(9, 15), "DIRECTIONAL")
        self.assertEqual(p["premium_stop"], 116)

    def test_executed_bid_t1_then_t2_and_half_exit(self):
        p = make_position()
        state = {"position": p, "outbox": [], "structure_memory": {}}
        one = context(6)
        one["position_tape"] = tape(25330, at(6, 5), 121)
        events = []
        m.manage_position(one, state, runner_price(), RULES, events)
        self.assertEqual([e["kind"] for e in events], ["T1"])
        self.assertEqual(p["fraction"], 0.5)
        self.assertEqual(p["trail_peak"], 121)
        self.assertEqual(p["premium_stop"], 106)
        two = context(9)
        two["position_tape"] = tape(25320, at(9, 5), 160)
        m.manage_position(two, state, runner_price(), RULES, events)
        self.assertEqual([e["kind"] for e in events], ["T1", "T2"])
        self.assertEqual(events[-1]["exit_fraction"], 0.5)
        self.assertIsNone(state["position"])

    def test_spot_touch_without_premium_and_existing_stop_binds(self):
        p = make_position()
        state = {"position": p, "outbox": [], "structure_memory": {}}
        one = context(6)
        one["position_tape"] = tape(25360, at(6, 5), 111)
        events = []
        m.manage_position(one, state, runner_price(), RULES, events)
        self.assertEqual(events, [])
        two = context(9)
        two["position_tape"] = tape(25345, at(9, 5), 85)
        m.manage_position(two, state, runner_price(), RULES, events)
        self.assertEqual(events[0]["reason"], "PREMIUM_STOP")
        self.assertEqual(events[0]["premium"], 85)

    def test_t2_extension_requires_causal_support_and_intervening_barrier(self):
        p = make_position()
        p.update(trail_peak=140, trail_reason="DIRECTIONAL", target1_hit=True, fraction=0.5)
        px = runner_price()
        snap = context(12)
        raw = chain(12, 25330, 140, 150000)
        snap.update(chain=raw, bars=[
            m.Bar(at(10), 25318, 25329, 25317, 25326, 0),
            m.Bar(at(11), 25326, 25332, 25324, 25330, 0),
        ])
        px.update(oi_at=m.iso(at(12, 8)), nodes=[
            (25345, -1, "OI_DEFENDED", 0.8), (25390, -1, "PRIOR_HIGH", 0.8),
        ], flows={"CE": dict(sustained=True, aligned=True, forward_migration=[25345], migration=[],
                              demand=[], signed_move=10)}, efficiency=0.65)
        path = dict(evidence=dict(supporting=True, at=raw["received_at"], rolling={"intervals": []}),
                    aligned=4, paired=5, advances=4, quotes=5, setbacks=0, transitions=2, streak=3)
        quote = m.Reading(at(12, 16), 140)
        self.assertEqual(m.review_runner(snap, p, {}, quote, 25330, path, RULES),
                         "KEEP_NO_NEW_STRUCTURE")
        self.assertEqual(m.review_runner(snap, p, px, quote, 25330, path, RULES), "KEEP_INTACT_WALL")
        px["flows"]["CE"]["migration"] = [25345]
        self.assertEqual(m.review_runner(snap, p, px, m.Reading(at(12, 10), 140), 25330, path, RULES),
                         "KEEP_AWAIT_CURRENT_PARTICIPATION")
        self.assertEqual(m.review_runner(snap, p, px, quote, 25330, path, RULES), "EXTEND_TO_PRIOR_HIGH")
        self.assertEqual(p["target2"], 25390)
        self.assertGreater(p["premium_targets"][1], 160)


class IntegrationTests(unittest.TestCase):
    def test_upstox_full_market_quote_fallback(self):
        raw = chain(6, 25312, 110, 200000, route="FULL_MARKET_QUOTES")
        feed = Mock(source="UPSTOX")
        feed.chain.side_effect = m.ScannerError("PRIMARY_UNAVAILABLE")
        feed.chain_from_quotes.return_value = raw
        errors = {}
        chosen, trace = m.option_snapshot({}, feed, DAY.isoformat(), raw["rows"], m.Reading(at(6, 4), 25312),
                                          at(6), lambda: at(6, 12), errors)
        self.assertEqual(chosen["oi_basis"], "FULL_MARKET_QUOTES")
        self.assertEqual([r["route"] for r in trace], ["OPTION_CHAIN", "OPTION_CHAIN", "FULL_MARKET_QUOTES"])
        self.assertEqual(errors, {})

    def test_release_workflow_only_changes_local_version_guard(self):
        from replay_v52 import BASE, git
        old = git(ROOT, "show", f"{BASE}:.github/workflows/market-scanner.yml").decode()
        new = (ROOT / ".github/workflows/market-scanner.yml").read_text()
        self.assertEqual(new, old.replace("5.1.0-rc1", m.VERSION))

    def test_historical_entry_through_live_cli_and_durable_mocked_smtp(self):
        path = ROOT / "audit/market_scan_v2_live_2026-12-29.jsonl"
        with path.open() as f:
            frames = [m.legacy_frame(r) for r in m.iter_audit_rows(f) if "09:15" <= (r.get("slot") or "")[11:16] <= "09:33"]
        self.assertEqual(len(frames), 7)
        second = frames[-1]
        current = m.timestamp(second["refresh"]["received_at"]) + timedelta(seconds=1)
        day = current.date()
        initial = {"version": m.STATE_SCHEMA, "v2_schema": m.V2_SCHEMA, "day": day.isoformat(),
                   "position": None, "outbox": []}
        state = initial
        for frame in frames[:-1]:
            state, decision, _, _ = m.process_scan(frame, state, m.ScanConfig(mode="live"))
            self.assertIsNone(state["position"])
            if frame["through"][11:16] == "09:18":
                self.assertEqual(decision["decision"], "AWAIT_OPENING_PARTICIPATION")
        with patch.dict(os.environ, {m.ENTRY_APPROVAL_ENV: "0"}):
            paused, decision, _, events = m.process_scan(second, state, m.ScanConfig(mode="live"))
        self.assertEqual(decision["decision"], "SHADOW_ENTRY_DISABLED")
        self.assertIsNone(paused["position"])
        self.assertFalse(events)
        fake = Mock(source="UPSTOX")
        fake.session.return_value = (m.timestamp(second["opens"]), m.timestamp(second["closes"]))
        class FrozenClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return current.astimezone(tz) if tz else current.replace(tzinfo=None)
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            state_path = Path(directory) / "state.json"
            m.save(state_path, state)
            variables = dict(
                STATE_FILE=str(state_path), AUDIT_DIR=directory, V146_MODE="live",
                NIFTY_V3_APPROVE_ENTRIES="1", NOTIFICATION_CLAIM_TOKEN="test-run",
                EMAIL_SENDER="scanner@example.test", EMAIL_RECEIVER="owner@example.test", EMAIL_PASSWORD="mock-only",
            )
            with patch.dict(os.environ, variables), patch.object(m, "datetime", FrozenClock), (
                patch.object(m, "get_feeds", return_value=[fake])
            ), patch.object(m, "collect_snapshot", return_value=second):
                self.assertEqual(m.main(["--scan"]), 0)
                saved = json.loads(state_path.read_text())
                self.assertEqual(saved["position"]["strike"], 25250)
                self.assertEqual(saved["outbox"][0]["status"], "CLAIMED")
                self.assertEqual(m.main(["--arm-delivery"]), 0)
                self.assertEqual(json.loads(state_path.read_text())["outbox"][0]["smtp_stage"], "ARMED_NO_NETWORK")
                with patch.object(m.smtplib, "SMTP_SSL") as factory:
                    smtp = factory.return_value.__enter__.return_value
                    def send(message):
                        item = json.loads(state_path.read_text())["outbox"][0]
                        self.assertEqual(item["smtp_stage"], "LOCAL_SEND_STARTED")
                        self.assertEqual(str(message["Subject"]), "NIFTY 25250 CE ENTRY")
                        self.assertIn("Premium T1/T2", message.get_content())
                        return {}
                    smtp.send_message.side_effect = send
                    self.assertEqual(m.main(["--deliver-armed"]), 0)
                    self.assertEqual(m.main(["--deliver-armed"]), 0)
                    smtp.send_message.assert_called_once()
                self.assertEqual(json.loads(state_path.read_text())["outbox"][0]["status"], "SENT")

    def test_state_migration_keeps_original_risk(self):
        original = dict(version="144.0.0", day=DAY.isoformat(), outbox=[], position=make_position())
        p = original["position"]
        p.update(target1_hit=True, fraction=0.5, premium_stop=128)
        migrated = m.migrate_state(original)
        self.assertEqual(migrated["position"]["premium_stop"], 128)
        self.assertEqual(migrated["position"]["fraction"], 0.5)
        self.assertEqual(migrated["position"]["status"], "T1_REACHED")
        self.assertEqual(original["position"]["delivery"], "replay")


if __name__ == "__main__":
    unittest.main(verbosity=2)
