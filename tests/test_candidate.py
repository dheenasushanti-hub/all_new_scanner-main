"""Focused offline regressions using only the release-review archive."""
import unittest

import replay_v52 as replay

from replay_v6 import load_baseline

m = load_baseline()


class Participation(unittest.TestCase):
    def test_local_recovery_needs_bid_mid_neighbours_and_defence(self):
        def recovered(kind="LONG_BUILDUP", bid=8, mid=8, linked=2, defended=True):
            def interval(label, b, change):
                return dict(classification=label, oi_change=100 if label != "COVERING" else -100,
                            mid_change=change, bid_change=b, neighbour_support=linked, neighbours=2,
                            opposite_oi_change=0)
            rows = [interval(kind, bid, mid)] + [interval("WRITING", -3, -3) for _ in range(4)]
            result = m.participation_quality(dict(intervals=rows), dict(demand=[100], aligned=True),
                                             dict(edge_response=defended), 0.5)
            self.assertTrue(result["persistent_writing"])
            return result["recovered"]

        self.assertTrue(recovered())
        self.assertFalse(recovered("COVERING"))
        self.assertFalse(recovered(bid=6))
        self.assertFalse(recovered(mid=6))
        self.assertFalse(recovered(linked=1))
        self.assertFalse(recovered(defended=False))


class Archive(unittest.TestCase):
    def session(self, day):
        frames = sorted(replay.audit_frames(replay.ROOT, day), key=lambda f: (f[0]["through"], f[0]["decision_at"]))
        scans, events, _ = replay.replay(m, day, frames)
        for e in events:
            if e["kind"] == "ENTRY":
                self.assertAlmostEqual(e["entry"] - e["stop"], 12)
                self.assertLess(e["entry"], e["t1_premium"])
                self.assertLess(e["t1_premium"], e["t2_premium"])
                self.assertLess(e["slot"], "15:00")
        return {s["slot"]: s for s in scans}, events

    def test_defended_boundary_and_continuation(self):
        scans, events = self.session("23")
        entries = {e["slot"]: e for e in events if e["kind"] == "ENTRY"}
        self.assertNotIn("09:33", entries)
        self.assertNotIn("11:45", entries)
        self.assertEqual(scans["11:45"]["ce_reason"], "FAILED_BREAK_ON_QUOTE")
        for slot, strike, leg in [("09:54", 25500, "PE"), ("10:33", 25250, "CE"),
                                  ("12:18", 25250, "CE"), ("12:30", 25300, "CE"),
                                  ("13:39", 25300, "CE"), ("14:15", 25350, "CE")]:
            self.assertEqual((entries[slot]["strike"], entries[slot]["leg"]), (strike, leg))
        self.assertEqual(entries["14:15"]["t2_spot"], 25550)
        self.assertEqual(entries["14:15"]["t1_spot"], 25500)

    def test_expiry_runner_and_rotation(self):
        _, events = self.session("29")
        entries = {e["slot"]: e for e in events if e["kind"] == "ENTRY"}
        self.assertFalse(any("13:06" <= t <= "14:10" for t in entries))
        self.assertEqual(entries["09:33"]["strike"], 25250)
        self.assertEqual(entries["12:09"]["leg"], "PE")
        pos = entries["10:15"]
        self.assertEqual(pos["entry"], 65.7)
        self.assertEqual(pos["t2_premium"], 143.8)
        records = [e for e in events if e["position"] == pos["position"]]
        self.assertEqual([(e["kind"], e["ref_bid"]) for e in records[1:]], [("T1", 112.8), ("SL/EXIT", 123)])
        self.assertEqual(records[-1]["reference_points"], 52.2)

    def test_insufficient_data_keeps_single_position(self):
        scans, events = self.session("22")
        self.assertEqual(scans["09:21"]["decision"], "ENTRY")
        self.assertTrue(scans["13:18"]["holding"])
        self.assertEqual(sum(e["kind"] == "ENTRY" for e in events), 1)

    def test_december_17_continuation(self):
        _, events = self.session("17")
        self.assertEqual((events[0]["slot"], events[0]["leg"]), ("11:54", "CE"))
        self.assertFalse(any(e["kind"] == "ENTRY" and e["leg"] == "PE" for e in events))

    def test_december_18_defence(self):
        scans, events = self.session("18")
        self.assertEqual(scans["09:45"]["decision"], "REFRESH_PRICE_INVALIDATED")
        self.assertEqual((events[0]["slot"], events[0]["leg"]), ("09:48", "CE"))

    def test_december_24_decline(self):
        _, events = self.session("24")
        self.assertEqual((events[0]["slot"], events[0]["leg"]), ("09:45", "PE"))
        self.assertFalse(any(e["kind"] == "ENTRY" and e["leg"] == "CE" for e in events))

    def test_december_28_noise(self):
        _, events = self.session("28")
        times = {e["slot"] for e in events if e["kind"] == "ENTRY"}
        self.assertFalse(times.intersection({"10:00", "13:24", "14:57"}))
        self.assertTrue({"11:42", "12:54", "14:27"} <= times)
