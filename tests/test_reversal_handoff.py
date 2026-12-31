"""Verify the persisted reversal and its executable entry on the December 30 audit."""
from copy import deepcopy
import unittest

import replay_v52 as replay

from replay_v6 import load_baseline

m = load_baseline()


class ReversalHandoff(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        audit = replay.ROOT / "audit/market_scan_v2_live_2026-12-30.jsonl"
        cls.frames = {}
        with audit.open() as log:
            for row in m.iter_audit_rows(log):
                if row.get("slot"):
                    cls.frames[row["slot"][11:16]] = row["replay"]
        cls.states, cls.decisions, cls.events = {}, {}, {}
        state = {}
        for slot, frame in cls.frames.items():
            if slot > "10:03":
                break
            state, decision, _, events = m.process_scan(frame, state, m.ScanConfig(mode="replay"))
            cls.states[slot], cls.decisions[slot], cls.events[slot] = state, decision, events

    def test_original_wall_and_strike_family_survive_until_break(self):
        first = self.states["09:48"]["structure_memory"]["reversal_watch"]
        for slot in ("09:48", "09:51", "09:54", "09:57", "10:00"):
            state = self.states[slot]
            watch = state["structure_memory"]["reversal_watch"]
            self.assertEqual(watch["level"], 25500)
            self.assertEqual(watch["opposing_level"], 25450)
            self.assertEqual(watch["anchor"], first["anchor"])
            self.assertEqual(watch["prepared_at"], first["prepared_at"])
            self.assertEqual(watch["strikes"], [25500, 25550])
            self.assertEqual(watch["keys"], first["keys"])
            self.assertTrue({(25500, "PE"), (25550, "PE")} <= m.anchored_strike_pairs(state, watch["expiry"]))
            self.assertFalse(any(e["kind"] == "ENTRY" for e in self.events[slot]))
        self.assertEqual(self.states["09:48"]["position"]["instrument_type"], "CE")
        self.assertEqual(self.events["10:00"][0]["kind"], "SL/EXIT")
        self.assertIsNone(self.states["10:00"]["position"])

        entry, = self.events["10:03"]
        position = entry["position"]
        self.assertEqual(entry["kind"], "ENTRY")
        self.assertEqual((position["instrument_type"], position["strike"]), ("PE", 25550))
        self.assertIs(position["setup_evidence"]["reversal_handoff"], True)
        self.assertEqual(position["setup_level"], 25500)
        self.assertEqual(position["trigger"], 25450)
        self.assertEqual(position["entry_ask"], 169.60)
        self.assertAlmostEqual(position["entry_ask"] - position["initial_premium_stop"], 12)
        self.assertEqual([c["reason"] for c in self.decisions["10:03"]["candidates"]],
                         ["QUALIFIED", "QUALIFIED"])
        self.assertNotIn("reversal_watch", self.states["10:03"]["structure_memory"])

    def test_refresh_can_invalidate_the_persisted_turn(self):
        raw = deepcopy(self.frames["10:03"])
        raw["refresh"]["quotes"][m.INDEX]["last_price"] = 25449.5
        state, decision, _, events = m.process_scan(raw, self.states["10:00"], m.ScanConfig(mode="replay"))
        self.assertEqual(decision["decision"], "REFRESH_PRICE_INVALIDATED")
        self.assertFalse(events)
        self.assertIsNone(state["position"])

    def test_gap_retires_the_prepared_watch(self):
        raw = deepcopy(self.frames["10:03"])
        raw["spot_minutes"].pop()
        state, decision, _, events = m.process_scan(raw, self.states["10:00"], m.ScanConfig(mode="replay"))
        self.assertEqual(decision["decision"], "MISSING_LATEST_CLOSED_MINUTE")
        self.assertFalse(events)
        self.assertNotIn("reversal_watch", state["structure_memory"])
