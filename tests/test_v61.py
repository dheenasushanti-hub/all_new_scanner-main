"""Generalized lifecycle regressions for price-led, symmetric opportunity decisions."""
from copy import deepcopy
import unittest

import market_scanner as m
from test_v52 import CLOSES, OPENS, at, make_position, reading, tape


class OpportunityTests(unittest.TestCase):
    def bars(self, side, closes, start):
        def bar(index, before, close):
            prices = [25000 + side * value for value in (before, close)]
            return m.Bar(at(start + index), prices[0], max(prices) + 1, min(prices) - 1, prices[1], 0)
        return [bar(i, closes[i - 1] if i else close, close) for i, close in enumerate(closes)]

    def test_retest_updates_live_evidence_and_local_trigger_in_both_directions(self):
        for side in (-1, 1):
            with self.subTest(side=side):
                level, destination = 25000, 25000 + 50 * side
                pivot = m.iso(at(30))
                hold_field = "support_holds" if side == 1 else "resistance_holds"
                item = dict(role=side, defended_test=pivot, **{hold_field: 2})
                origin = dict(side=side, pattern="BOUNDARY_DEFENCE", confirmation="REACTION", level=level,
                              trigger_level=destination, barrier=destination, anchor=level,
                              first_test=m.iso(at(24)), test_at=m.iso(at(24)))
                price = dict(level_book={level: item}, route="OPTION_CHAIN", previous_oi_at=m.iso(at(27, 8)),
                             oi_at=m.iso(at(30, 8)), accepted=[], protected=-side, noise=5, a=12, a10=30,
                             pause=True, progress=0)
                grid = list(range(24800, 25201, 50))
                snapshot = dict(open=at(0), scan=at(24), listed_expiry="2026-01-06")
                watch = m.create_opportunity(snapshot, origin, price, grid, None, level + 10 * side)
                watch["stage"] = "PREPARED"
                family = watch["strikes"][:]
                partial = self.bars(side, [20, 14, 12, 11, 12, 12], 24)
                snapshot["scan"] = at(30)
                flow = dict(aligned=False, sustained=False, advancing=False, migration=[], demand=[],
                            forward_migration=[], signed_move=0)
                price["price_evidence"] = {side: m.directional_prices(partial, side, 5, 12)}
                mixed = m.advance_opportunity(watch, price, snapshot, partial, flow, partial[-1].close, grid, None)
                self.assertEqual(mixed["structure_evidence"]["holds"], 2)
                self.assertEqual(mixed["stage"], "PREPARED")
                self.assertEqual(watch["trigger_level"], level + side * 12)
                self.assertNotIn("holds", watch)
                self.assertNotIn("structure_evidence", watch)

                confirmed = self.bars(side, [11, 12, 12, 14, 19, 25], 27)
                snapshot["scan"] = at(33)
                price.update(previous_oi_at=price["oi_at"], oi_at=m.iso(at(33, 8)))
                flow.update(aligned=True, demand=[destination], signed_move=13)
                spot = confirmed[-1].close
                price["price_evidence"] = {side: m.directional_prices(confirmed, side, 5, 12)}
                release = m.advance_opportunity(watch, price, snapshot, confirmed, flow, spot, grid, None)
                self.assertEqual(release["stage"], "CONFIRMED")
                self.assertEqual(release["reason"], "QUALIFIED_STRUCTURE")
                self.assertEqual(release["structure_evidence"]["holds"], 2)
                self.assertEqual(release["kind"], "BEARISH_TO_BULLISH_REVERSAL" if side == 1
                                 else "BULLISH_TO_BEARISH_REVERSAL")
                self.assertEqual((release["id"], release["anchor"], release["strikes"]),
                                 (mixed["id"], origin["anchor"], family))
                self.assertLess(side * (spot - destination), 0)

    def test_independence_requires_new_structure_or_measured_round_trip(self):
        for side in (-1, 1):
            with self.subTest(side=side):
                origin = 25000
                current = dict(side=side, level=origin)
                old = dict(side=side, level=origin, trigger=origin + 10 * side,
                           destination=origin + 60 * side, closed_at=m.iso(at(30)))
                item = dict(role=side, defended_test=m.iso(at(36)))
                price = dict(level_book={origin: item}, noise=6, a10=30)
                flow = dict(migration=[], forward_migration=[])
                small = self.bars(side, [10, 12, 8, 9, 4, 9], 30)
                reset = self.bars(side, [11, 40, 45, 27, 17, 10], 30)
                self.assertFalse(m.independent_route([old], current, price, small, small[-1].close, flow))
                self.assertTrue(m.independent_route([old], current, price, reset, reset[-1].close, flow))

                distinct = {**current, "level": origin - side * 100}
                self.assertTrue(m.independent_route([old], distinct, price, small, small[-1].close, flow))
                item["defended_test"] = m.iso(at(29))
                self.assertFalse(m.independent_route([old], current, price, reset, reset[-1].close, flow))

    def test_route_cannot_buy_through_same_side_demand_at_an_intact_boundary(self):
        for side in (-1, 1):
            with self.subTest(side=side):
                origin, destination = 25000, 25000 + 50 * side
                hold_field = "resistance_holds" if side == 1 else "support_holds"
                wall = dict(role=-side, defence_at=m.iso(at(30)), **{hold_field: 5})
                price = dict(a=14, a10=26, noise=8, pause=True, last_close=origin + side * 33,
                             nodes=[(destination, -side, "OI_DEFENDED", 0.8)],
                             level_book={destination: wall})
                setup = dict(side=side, level=origin, anchor=origin, trigger_level=origin + 15 * side,
                             confirmation="REACTION", structure_evidence=dict(route_evidence=[]))
                flow = dict(migration=[], demand=[destination], forward_migration=[],
                            sustained=True, advancing=False, aligned=True, signed_move=14)
                self.assertEqual(m.objectives(price, setup, flow, price["last_close"])["reason"],
                                 "DEFENDED_OPPOSING_LEVEL")
                untouched = deepcopy(price)
                untouched["last_close"] = origin + 21 * side
                plan = m.objectives(untouched, setup, flow, untouched["last_close"])
                self.assertEqual(plan["reason"], "PLAN")
                self.assertEqual(plan["spot_targets"][-1], destination)

    def test_expired_delivery_retires_the_active_opportunity(self):
        position = dict(id="p", setup_id="opportunity", instrument_type="PE")
        alert = dict(position=position, status="PENDING")
        state = dict(position=position, outbox=[alert], structure_memory={
            "opportunities": {"PE": {"id": "opportunity", "side": -1, "stage": "ACTIVE"}}
        })
        m.expire_unattempted_entry(state, alert, at(36))
        self.assertIsNone(state["position"])
        self.assertEqual(alert["status"], "EXPIRED")
        self.assertFalse(state["structure_memory"]["opportunities"])
        self.assertEqual(state["structure_memory"]["last_opportunity"]["reason"], "ENTRY_DELIVERY_EXPIRED")

    def test_live_path_keeps_tracking_held_quote_when_the_chain_is_missing(self):
        position = make_position()
        position["delivery"] = "live"
        state = dict(position=position, outbox=[])
        snapshot = dict(opens=m.iso(OPENS), closes=m.iso(CLOSES), dispatch_at=m.iso(at(6)),
                        decision_at=m.iso(at(6, 18)), source="UPSTOX", through=m.iso(at(6)),
                        listed_expiry=position["expiry"], spot=reading(25320, at(6, 5)),
                        position_tape=tape(25320, at(6, 5), 121),
                        spot_minutes=[m.Bar(at(i), 25312, 25324, 25310, 25320, 0).serialize() for i in range(6)])
        result, decision, audit, events = m.process_scan(snapshot, state, m.ScanConfig(mode="live"))
        self.assertEqual(audit["chain_issue"], "MISSING_CURRENT_CHAIN")
        self.assertNotEqual(decision["decision"], "ENTRY")
        self.assertEqual([event["kind"] for event in events], ["T1"])
        self.assertEqual(result["position"]["instrument_key"], position["instrument_key"])
        self.assertEqual(result["position"]["fraction"], 0.5)
        self.assertEqual(result["outbox"][0]["id"], events[0]["id"])
