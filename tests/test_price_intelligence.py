"""Generalized regressions for the price-led scanner."""
import unittest

import market_scanner as m
from test_v52 import at


class PriceIntelligenceTests(unittest.TestCase):
    def test_regime_and_guard_are_invariant_to_the_sign_of_oi(self):
        for side in (-1, 1):
            bars = []
            for i in range(12):
                opened, closed = 25000 + side * i * 6, 25000 + side * (i + 1) * 6
                bars.append(m.Bar(at(i), opened, max(opened, closed) + 2, min(opened, closed) - 2, closed, 0))
            opposed = {side: dict(aligned=False), -side: dict(aligned=True, sustained=True)}
            price = m.corridor_step({}, [], bars, [], 50, 18, 5, 45, 25000, {})
            with_oi = m.corridor_step({}, [], bars, [], 50, 18, 5, 45, 25000, opposed)
            self.assertEqual((price["protected"], price["regime"], price["guard"]),
                             (with_oi["protected"], with_oi["regime"], with_oi["guard"]))
            self.assertEqual(price["protected"], side)

    def test_trend_consolidation_and_missing_minute_preserve_price_state(self):
        flat = [m.Bar(at(i), 25040, 25045, 25035, 25040, 0) for i in range(12)]
        memory = dict(protected=1, guard=25000, swing_peak=25065)
        price = m.corridor_step(memory, [], flat, [], 50, 18, 5, 45, 25000, {})
        self.assertEqual((price["regime"], price["guard"]), ("TREND_CONSOLIDATION", 25000))
        watch = dict(stage="PREPARED", id="earlier-structure")
        memory["opportunities"] = {"CE:REACTION": watch}
        snapshot = dict(open=at(0), scan=at(15), bars=flat, price_issue=None, warmup={})
        state = dict(oi_levels={}, structure_memory=memory, oi_identity=["UPSTOX", None])
        gap = m.market_step(snapshot, state, None, None, None, m.Rules())
        self.assertEqual((gap["gap"], gap["regime"]), ("MISSING_LATEST_CLOSED_MINUTE", price["regime"]))
        self.assertEqual(memory["opportunities"]["CE:REACTION"], watch)

    def test_rolling_market_oi_uses_a_common_basket_and_resets_on_route_change(self):
        memory = {}
        at_ = lambda minute: m.iso(at(minute))
        chain = dict(source="UPSTOX", expiry="2026-12-31", oi_basis="OPTION_CHAIN")

        def book(minute, strikes):
            return {k: dict(level=k, last_observed=at_(minute), interest={
                "CE": {"flow": {"classification": "COVERING"}},
                "PE": {"flow": {"classification": "WRITING"}},
            }) for k in strikes}

        first = m.basket_participation(memory, book(6, (24950, 25000, 25050, 25100)), at_(6), at_(3), chain, 25000, 50)
        self.assertEqual(m.broad_participation(first[1]), "MIXED")
        second = m.basket_participation(memory, book(9, (25000, 25050, 25100, 25150)), at_(9), at_(6), chain, 25000, 50)
        self.assertEqual(m.broad_participation(second[1]), "SUPPORTIVE")
        self.assertEqual(m.broad_participation(second[-1]), "PERSISTENT_ADVERSE")
        self.assertEqual(second[1]["rolling_migration"], [25000, 25050, 25100])
        self.assertEqual([w["strikes"] for w in second[1]["basket_windows"]], [3, 3])
        chain["oi_basis"] = "FULL_MARKET_QUOTES"
        third = m.basket_participation(memory, book(12, (25050, 25100, 25150)), at_(12), at_(9), chain, 25000, 50)
        self.assertEqual(third[1]["rolling_migration"], [])
        self.assertEqual(len(third[1]["basket_windows"]), 1)
        self.assertEqual(m.broad_participation({"basket_windows": [{"balance": 1}, {"balance": -2},
                                                                  {"balance": -2}]}), "MIXED")

    def test_identity_change_preserves_defended_level_opportunity_and_committed_risk(self):
        active = dict(stage="ACTIVE", keys={"24950": "held-key"})
        pending = dict(stage="PREPARED", keys={"25150": "previous-expiry"})
        at_ = m.iso(at(20))
        defended = dict(tests=2, level=25000, opened={"PE": 10}, accepted_at=at_, interest={"PE": 10},
                        support_holds=2, role=1)
        state = dict(
            captures=[{}], position=dict(instrument_key="held-key", premium_stop=115, fraction=0.5),
            outbox=[{"id": "already-sent", "status": "SENT"}],
            oi_levels={"25000": defended, "25300": dict(tests=0, opened={}, concentration=True)},
            structure_memory=dict(protected=1, guard=25000, basket_history=[{}],
                                  opportunities={"CE:REACTION": active, "PE:REACTION": pending}),
        )
        m.reset_oi_identity(state, expiry_changed=True)
        self.assertEqual(state["captures"], [])
        self.assertNotIn("basket_history", state["structure_memory"])
        self.assertNotIn("interest", defended)
        self.assertNotIn("25300", state["oi_levels"])
        self.assertEqual((state["structure_memory"]["guard"], defended["support_holds"]), (25000, 2))
        self.assertEqual(pending["keys"], {})
        self.assertEqual(active["keys"], {"24950": "held-key"})
        self.assertEqual((state["position"]["premium_stop"], state["outbox"][0]["status"]), (115, "SENT"))


if __name__ == "__main__":
    unittest.main()
