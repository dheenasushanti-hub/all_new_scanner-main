"""Causal market structure, opportunity transitions and archived regressions."""
from copy import deepcopy
from datetime import date
import unittest

import market_scanner as m
from replay_v6 import frames
from test_v52 import at, make_position


class Regimes(unittest.TestCase):
    def market(self, side, previous=0, neutral=False):
        day = date(2026, 12, 31)
        start = m.instant(day, 9, 15)
        bars = []
        for i in range(12):
            o = 25000 + side * i * 5
            c = o + side * 5
            bars.append(m.Bar(start + i*m.MINUTE, o, max(o, c)+1, min(o, c)-1, c, 0))
        if neutral:
            bars = [m.Bar(start + i*m.MINUTE, 25000, 25005, 24995, 25000, 0) for i in range(12)]
        memory = {"protected": previous, "guard": 25000 + side * 15 if previous else None}
        accepted = [dict(side=side, level=memory["guard"], source="OI_ACCEPTED_BREAK")] if previous else []
        return m.corridor_step(memory, [], bars, [], 50, 18, 5, 45, None, {}, accepted=accepted)

    def test_all_five_regimes(self):
        for side, previous, regime, neutral in (
            (1, 0, "CONTINUOUS_BULLISH", False), (-1, 0, "CONTINUOUS_BEARISH", False),
            (1, -1, "BEARISH_TO_BULLISH", False), (-1, 1, "BULLISH_TO_BEARISH", False),
            (1, 0, "SIDEWAYS", True),
        ):
            with self.subTest(regime=regime):
                self.assertEqual(self.market(side, previous, neutral)["regime"], regime)

    def test_normal_pullback_retains_guard(self):
        opened = at(0)
        bars = [m.Bar(opened+i*m.MINUTE, 25340-i, 25345-i, 25335-i, 25339-i, 0) for i in range(12)]
        state = dict(protected=1, guard=25300)
        px = m.corridor_step(state, [], bars, [], 50, 18, 5, 40, None, {})
        self.assertTrue(px["pause"])
        self.assertEqual((px["protected"], px["guard"]), (1, 25300))

    def test_wall_never_flips_on_wick(self):
        item = m.ladder_item(25050, {"PE": 10}, at(0), "PRIOR")
        approach = m.Bar(at(0), 25068, 25071, 25062, 25064, 0)
        wick = m.Bar(at(1), 25064, 25067, 25027, 25062, 0)
        m.advance_level(item, approach, 8, 9)
        self.assertEqual(item["interaction"], "APPROACHED")
        m.advance_level(item, wick, 8, 9)
        m.accept_levels({"wall": item}, None, wick, 9, at(2))
        self.assertEqual((item["role"], item["interaction"]), (1, "DEFENDED"))


class ArchiveV6(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = {}
        for day in ("23", "29", "30", "31"):
            state = {}
            tape = {}
            for raw, _ in frames(day):
                before = state
                state, decision, audit, events = m.process_scan(raw, state, m.ScanConfig(mode="replay"))
                tape[raw["through"][11:16]] = (raw, before, state, decision, audit, events)
            cls.data[day] = tape

    def test_dec31_support_and_delayed_release_resolved(self):
        tape = self.data["31"]
        for slot in ("09:21", "10:33", "12:09", "12:24", "12:33", "12:36", "12:39", "13:36", "14:54"):
            self.assertFalse(any(e["kind"] == "ENTRY" for e in tape[slot][-1]), slot)
        carried = [tape[s][2]["structure_memory"]["opportunities"]["CE:REACTION"]
                   for s in ("12:33", "12:36", "12:39")]
        self.assertEqual({p["id"] for p in carried}, {carried[0]["id"]})
        self.assertEqual({p["stage"] for p in carried}, {"PREPARED"})
        self.assertEqual({p["level"] for p in carried}, {25050})
        self.assertEqual({p["trigger_level"] for p in carried}, {25070.7})
        self.assertEqual({tuple(p["strikes"]) for p in carried}, {(25000, 24950)})
        entry, = tape["12:42"][-1]
        self.assertEqual(entry["kind"], "ENTRY")
        position = entry["position"]
        self.assertEqual((position["instrument_type"], position["strike"]), ("CE", 25000))
        self.assertEqual((position["target"], position["target2"]), (25100, 25150))
        self.assertAlmostEqual(position["entry_ask"] - position["initial_premium_stop"], 12)
        self.assertEqual(tape["12:42"][2]["structure_memory"]["opportunities"]["CE:REACTION"]["stage"], "ACTIVE")
        self.assertEqual(tape["12:57"][2]["structure_memory"]["last_opportunity"]["stage"], "COMPLETED")

    def test_dec31_afternoon_rejection_and_independent_recovery(self):
        tape = self.data["31"]
        watch = tape["13:21"][2]["structure_memory"]["opportunities"]["PE:REACTION"]
        self.assertEqual(watch["level"], 25250)
        self.assertEqual(watch["trigger_level"], 25219.60)
        self.assertNotIn("holds", watch)
        assessed = next(p for p in tape["13:21"][4]["price_context"]["assessments"] if p.get("id") == watch["id"])
        self.assertEqual(assessed["holds"], 2)
        self.assertFalse(tape["13:21"][-1])
        rejection, = tape["13:24"][-1]
        self.assertEqual(rejection["kind"], "ENTRY")
        position = rejection["position"]
        self.assertEqual(position["setup_id"], watch["id"])
        self.assertEqual(position["opportunity_kind"], "BULLISH_TO_BEARISH_REVERSAL")
        self.assertIn(position["strike"], (25250, 25300))
        self.assertEqual(position["target2"], 25150)
        self.assertGreater(tape["13:24"][4]["price_context"]["last_close"], 25200)
        self.assertFalse(any(e["kind"] == "ENTRY" for e in tape["13:30"][-1]))
        recovery, = tape["14:15"][-1]
        self.assertEqual((recovery["kind"], recovery["position"]["instrument_type"]), ("ENTRY", "CE"))

    def test_no_entry_if_refresh_reclaims_trigger(self):
        raw, before, *_ = self.data["31"]["12:42"]
        changed = deepcopy(raw)
        changed["refresh"]["quotes"][m.INDEX]["last_price"] = 25069
        new, decision, _, events = m.process_scan(changed, before, m.ScanConfig(mode="replay"))
        self.assertEqual(decision["decision"], "TRIGGER_RECLAIMED_AT_REFRESH")
        self.assertFalse(events)
        self.assertIsNone(new["position"])

    def test_restart_and_duplicate_after_entry(self):
        import json
        raw, _, state, *_ = self.data["31"]["12:42"]
        persisted = json.loads(json.dumps(state))
        restored, decision, _, events = m.process_scan(raw, persisted, m.ScanConfig(mode="replay"))
        self.assertEqual(decision["decision"], "DUPLICATE_SCAN")
        self.assertFalse(events)
        self.assertEqual(restored["position"]["id"], state["position"]["id"])
        self.assertEqual(restored["position"]["premium_stop"], state["position"]["premium_stop"])

    def test_dec30_reversal_is_kept(self):
        tape = self.data["30"]
        watch = tape["09:48"][2]["structure_memory"]["opportunities"]["PE:REACTION"]
        self.assertEqual((watch["level"], watch["stage"]), (25500, "PREPARED"))
        self.assertGreater(watch["trigger_level"], 25450)
        entry, = tape["09:57"][-1]
        self.assertEqual(entry["kind"], "ENTRY")
        pos = entry["position"]
        self.assertEqual((pos["instrument_type"], pos["strike"], pos["entry_ask"]), ("PE", 25550, 159.9))
        self.assertEqual(pos["setup_id"], watch["id"])

    def test_dec23_rejection_and_reversal_are_distinct(self):
        tape = self.data["23"]
        self.assertFalse(tape["09:33"][-1])
        self.assertFalse(tape["11:45"][-1])
        pe, = tape["09:54"][-1]
        ce, = tape["10:33"][-1]
        self.assertEqual((pe["kind"], pe["position"]["strike"], pe["position"]["entry_ask"]),
                         ("ENTRY", 25500, 160.50))
        self.assertEqual((ce["kind"], ce["position"]["strike"], ce["position"]["entry_ask"]),
                         ("ENTRY", 25250, 211.90))
        boundary, = tape["12:18"][-1]
        setup = tape["12:18"][3]["selected"]["setup"]
        self.assertEqual(setup["confirmation_basis"], "QUOTE_AFTER_ORDERED_RETEST")
        self.assertEqual((boundary["kind"], boundary["position"]["strike"], boundary["position"]["entry_ask"]),
                         ("ENTRY", 25250, 218.80))
        self.assertEqual([(e["kind"], e["premium"]) for slot in ("12:21", "12:24") for e in tape[slot][-1]],
                         [("T1", 234.55), ("T2", 258.85)])

    def test_expiry_and_no_overlapping_positions(self):
        tape = self.data["29"]
        self.assertEqual(tape["09:33"][2]["position"]["strike"], 25250)
        self.assertEqual(tape["10:15"][2]["position"]["strike"], 25400)
        self.assertEqual(tape["10:15"][2]["position"]["entry_ask"], 65.70)
        continuation, = tape["12:09"][-1]
        self.assertEqual((continuation["kind"], continuation["position"]["strike"]), ("ENTRY", 25350))
        for day, frames_ in self.data.items():
            for slot, (_, before, _, _, _, events) in frames_.items():
                self.assertLessEqual(sum(e["kind"] == "ENTRY" for e in events), 1)
                if before.get("position"):
                    self.assertFalse(any(e["kind"] == "ENTRY" for e in events), (day, slot))

    def test_same_session_schema_migration_keeps_book_and_held_risk(self):
        raw, _, current, *_ = self.data["31"]["12:42"]
        legacy = deepcopy(current)
        legacy["unified_schema"] = 6
        legacy["structure_memory"]["reversal_watch"] = {"side": -1}
        legacy["position"]["premium_stop"] = 201
        result, decision, _, events = m.process_scan(raw, legacy, m.ScanConfig(mode="replay"))
        self.assertEqual(decision["decision"], "DUPLICATE_SCAN")
        self.assertFalse(events)
        self.assertEqual(result["unified_schema"], m.ENGINE_SCHEMA)
        self.assertEqual(result["oi_levels"], legacy["oi_levels"])
        self.assertEqual(result["position"]["premium_stop"], 201)
        self.assertNotIn("reversal_watch", result["structure_memory"])

    def test_schema_7_migration_rebases_legacy_destination_without_losing_strike_family(self):
        state = deepcopy(self.data["31"]["13:21"][2])
        state["unified_schema"] = 7
        state["last_closed_by_side"] = dict(PE=dict(side=-1, level=25100, trigger=25090, target=25050,
                                                     closed_at=m.iso(at(40))))
        legacy = state["structure_memory"]["opportunities"].pop("PE:REACTION")
        state["structure_memory"]["opportunities"]["PE"] = legacy
        legacy.update(barrier=25200, trigger_level=25200, holds=1, structure_evidence={"holds": 2})
        identity, family = legacy["id"], legacy["strikes"][:]
        m.migrate_opportunities(state)
        restored = state["structure_memory"]["opportunities"]["PE:REACTION"]
        self.assertEqual((restored["id"], restored["strikes"]), (identity, family))
        self.assertTrue(restored["rebase_trigger"])
        self.assertNotIn("holds", restored)
        self.assertEqual(state["closed_routes"][0]["destination"], 25050)
