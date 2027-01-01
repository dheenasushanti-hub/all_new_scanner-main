"""Symmetric regressions for an option entry's price route and executable value."""
import unittest

import market_scanner as m
from test_v52 import at


class EntryRouteTests(unittest.TestCase):
    def bars(self, side, closes, start=30):
        prices = [25000 + side * value for value in closes]
        return [
            m.Bar(at(start + i), opened, max(opened, closed) + 1, min(opened, closed) - 1, closed, 0)
            for i, (opened, closed) in enumerate(zip([prices[0], *prices[:-1]], prices, strict=True))
        ]

    def test_destination_role_flip_requires_fresh_follow_through(self):
        for side in (1, -1):
            with self.subTest(side=side):
                boundary = 25000
                route = dict(side=side, level=boundary - side * 60, trigger=boundary - side * 50,
                             destination=boundary, closed_at=m.iso(at(30)))
                setup = dict(side=side, level=boundary)
                wall = dict(role=side, previous_role=-side, accepted_at=m.iso(at(33)),
                            interaction="ACCEPTED_BREAK")
                price = dict(level_book={boundary: wall}, noise=6, a=15, a10=35)
                flow = dict(migration=[boundary], forward_migration=[boundary])
                stalled = self.bars(side, [14, 11, 13])
                self.assertFalse(m.independent_route([route], setup, price, stalled, stalled[-1].close, flow))
                advanced = self.bars(side, [3, 8, 16])
                self.assertTrue(m.independent_route([route], setup, price, advanced, advanced[-1].close, flow))
                wall.update(interaction="RETEST_HELD", defended_test=m.iso(at(33)))
                self.assertTrue(m.independent_route([route], setup, price, stalled, stalled[-1].close, flow))

                wall.update(interaction="ACCEPTED_BREAK", defended_test=m.iso(at(30)))
                steady = self.bars(side, [-1, 2, 4])
                quote = boundary + side * 8
                self.assertFalse(m.independent_route([route], setup, price, steady, quote, flow))
                route["runner_stop"] = True
                self.assertTrue(m.independent_route([route], setup, price, steady, quote, flow))

    def test_rotation_caps_targets_at_first_live_defence(self):
        for side in (1, -1):
            with self.subTest(side=side):
                level = 25000
                obstacle, distant = level + 60 * side, level + 110 * side
                spot = level + side * 18
                held = "resistance_holds" if side > 0 else "support_holds"
                wall = dict(role=-side, interaction="DEFENDED", defence_at=m.iso(at(28)), **{held: 2})
                price = dict(noise=7, a=15, a10=75, phase="BALANCE", pause=True, last_close=spot,
                             level_book={obstacle: wall, distant: {"role": -side, "price_source": "PRIOR"}},
                             nodes=[(obstacle, -side, "OI_DEFENDED", 0.8), (distant, -side, "PRIOR_HIGH", 0.75)])
                setup = dict(side=side, anchor=level, level=level, trigger_level=level + 10 * side,
                             barrier=obstacle, confirmation="REACTION", kind="BOUNDARY_ROTATION",
                             structure_evidence={"route_evidence": []})
                flow = dict(migration=[obstacle], demand=[obstacle], forward_migration=[obstacle],
                            sustained=True, advancing=True, aligned=True, signed_move=10)
                plan = m.objectives(price, setup, flow, spot)
                self.assertEqual(plan["reason"], "PLAN")
                self.assertEqual(plan["spot_targets"][-1], obstacle)
                self.assertTrue(plan["rotation"])
                late_spot = level + side * 45
                late = m.objectives({**price, "last_close": late_spot}, setup, flow, late_spot)
                self.assertEqual(late["reason"], "ROTATION_ROOM_ALREADY_USED")

    def test_whipsaws_reduce_approach_speed_and_raise_delay_cost(self):
        for side in (1, -1):
            with self.subTest(side=side):
                direct = self.bars(side, [0, 5, 10, 15, 20, 25, 30, 35, 40, 45])
                chopping = self.bars(side, [0, 10, 0, 9, 2, 8, 2, 7, 1, 4])
                speed = m.path_velocity(direct, side, 6, 18, False)
                chop_speed = m.path_velocity(chopping, side, 6, 18, False)
                self.assertGreater(speed, chop_speed)
                distance = 30
                direct_bid = m.premium_projection(100, side * 0.6, 0, 0.25, 0.05, distance, distance / speed)
                delayed_bid = m.premium_projection(100, side * 0.6, 0, 0.25, 0.05, distance, distance / chop_speed)
                self.assertGreater(direct_bid, delayed_bid)


if __name__ == "__main__":
    unittest.main()
