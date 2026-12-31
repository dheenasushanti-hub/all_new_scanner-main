"""Structural opportunity selection and migration regression tests."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import market_scanner as m
from test_v52 import at, context, reading


class ArbitrationTests(unittest.TestCase):
    def test_same_origin_keeps_accepted_break_and_distinct_reversal(self):
        for side in (-1, 1):
            with self.subTest(side=side):
                trigger = 25000
                release = dict(side=side, level=trigger, confirmation="ACCEPTED_LEVEL",
                               test_at=m.iso(at(15)), reasons=[], reason="QUALIFIED_STRUCTURE")
                reaction = {**release, "confirmation": "REACTION", "test_at": m.iso(at(18))}
                distinct = {**reaction, "level": trigger + 50 * side}
                price = {"level_book": {trigger: {"interaction": "ACCEPTED_BREAK"}}}
                blocked, ready, other = m.actionable_views([reaction, release, distinct], price)
                self.assertEqual(blocked["reason"], "ORIGIN_HAS_CONTROLLING_BREAK")
                self.assertEqual(ready, release)
                self.assertEqual(other, distinct)
                price["level_book"][trigger]["interaction"] = "RETEST_HELD"
                self.assertEqual(list(m.actionable_views([reaction, release], price))[0], reaction)

    @patch.object(m, "check_opportunity")
    def test_first_executable_route_wins_when_another_confirmed_route_has_no_quote(self, check):
        snap = context(15)
        rt = at(15, 20)
        snap.update(entry_end=at(60), spot=reading(25320, at(15, 10)),
                    chain={"source": "UPSTOX", "received_at": m.iso(at(15, 12))},
                    refresh={"received_at": m.iso(rt), "quotes": {m.INDEX: reading(25321, rt)}})
        first = dict(id="boundary", level=25300, kind="BOUNDARY_ROTATION",
                     reasons=[], strikes=[25250], atm=25300)
        second = dict(id="breakout", level=25320, kind="RESISTANCE_BREAKOUT",
                      reasons=[], strikes=[25300, 25250], atm=25350)
        no_quotes = [{"reason": "MISSING_OR_INVALID_EXECUTABLE_QUOTE"}]
        bids = [
            {"reason": "QUALIFIED", "score": 0.4, "strike": 25250, "contract": {"spread": 0.20}},
            {"reason": "QUALIFIED", "score": 0.8, "strike": 25300, "contract": {"spread": 0.25}},
        ]
        check.side_effect = [(no_quotes, "NO_EXECUTABLE_STRIKE"), (bids, "NO_EXECUTABLE_STRIKE")]
        price = dict(gap=None, regime="SIDEWAYS", local_direction=1, opportunities=[first, second])
        chain = SimpleNamespace(grid=[25250, 25300, 25350])
        result = m.evaluate_entries(snap, {}, m.ScanConfig(mode="replay"), price, chain, [(None, {})], None)
        self.assertEqual(result["decision"], "QUALIFIED")
        self.assertEqual(result["selected"]["setup"]["id"], "breakout")
        self.assertEqual(result["selected"]["strike"], 25300)
        self.assertEqual([view["reason"] for view in result["assessed"]], ["NO_EXECUTABLE_STRIKE", "QUALIFIED"])
        self.assertEqual(check.call_count, 2)

    def test_migration_preserves_active_position_and_consumed_route(self):
        slot = m.iso(at(15))
        case = dict(id="episode", side=-1, confirmation="REACTION", stage="ACTIVE",
                    trigger_level=25185, barrier=25150)
        route = dict(side=1, level=25200, closed_at=slot, trigger=25207, destination=25300)
        state = dict(unified_schema=8, position={"setup_id": "episode", "premium_stop": 105},
                     closed_routes=[route], structure_memory={"opportunities": {"PE": case}})
        m.migrate_opportunities(state)
        self.assertEqual(state["unified_schema"], m.ENGINE_SCHEMA)
        self.assertEqual(state["position"]["premium_stop"], 105)
        self.assertEqual(state["closed_routes"], [route])
        self.assertEqual(state["structure_memory"]["opportunities"]["PE:REACTION"]["id"], "episode")
