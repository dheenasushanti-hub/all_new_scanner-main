"""Read-only historical evidence checks. Never replace missing quotes with a fill."""

import gzip
import json
import subprocess
from collections import Counter
from pathlib import Path

import market_scanner as m
import selection

REVISIONS = dict(
    zip(
        (4, 7, 8, 9, 10, 11, 14, 15),
        "3c87c37f83 cf3a4b5144 3b930773f8 64f9404db4 33facd6e2a e705207bed ca48c16c86 d76fe02231".split(),
    )
)


def git(*args):
    return subprocess.check_output(["git", *args], cwd=Path(__file__).parent)


def historical_prices(record, revision, rows, minimum):
    """Only use the state as persisted alongside this scan. Later bars can be revised."""
    data = json.loads(git("show", revision + ":state/market_state_v145_live.json"))
    start = m.timestamp(record["at"])
    through = m.timestamp(record["expected_through"])
    if not any(sample["received_at"] == record["chain_received_at"] for sample in data["samples"]):
        return ["UNMATCHED_HISTORY"]
    candles = m.parse_candles(data["minutes"], start)
    bars = [b for b in candles if b.start < through]
    if not bars or bars[-1].start + m.MINUTE != through or not data["map"]:
        return ["MISSING_BARS_OR_MAP"]
    market, _ = m.price_event(bars, m.day_time(start, 9, 15), through, data["map"])
    if market.get("conflicting_level_events"):
        return ["CONFLICT_OR_DATA_GAP"]
    outcomes = []
    spot = record["spot"]
    for signal in market.get("price_candidates", []):
        side = signal["side"]
        if side != (record.get("selected_position") or record["price_event"])["side"]:
            continue
        ref = [(l.price, l.label) for l in m.market_levels(data["map"])]
        ref.append((data["map"]["prior"][4], "PRIOR_CLOSE"))
        result = selection.screen_setup(
            signal,
            market,
            bars[-1],
            spot,
            record["selected_expiry"] == record["at"][:10],
            rows,
            minimum,
            ref,
            data["map"]["strike_step"],
        )
        reason = result["decision"]
        outcomes.append("NEEDS_QUOTES_AND_GREEKS" if reason == "AWAITING_QUOTES" else reason)
    return sorted(set(outcomes)) or ["NO_PRICE_SETUP"]


def screen(day, rev):
    date = f"2026-12-{day:02}"
    files = git("ls-tree", "-r", "--name-only", rev, "audit", "state").decode().splitlines()
    audits = [name for name in files if name.endswith(date + ".jsonl")]
    records = [
        json.loads(line)
        for name in audits
        for line in git("show", rev + ":" + name).splitlines()
        if line
    ]
    by_record = {}
    for audit in audits:
        if "v146_" not in audit:
            continue
        revisions = git("log", "--reverse", "--format=%H", rev, "--", audit).decode().splitlines()
        logged = [json.loads(line) for line in git("show", rev + ":" + audit).splitlines()]
        if len(revisions) == len(logged):
            by_record.update({r["at"]: commit for r, commit in zip(logged, revisions)})
    stats = Counter()
    examples = []
    if day == 4:
        samples = {}
        for record in records:
            if "input_recording" not in record:
                continue
            data = json.loads(gzip.decompress(git("show", rev + ":" + record["input_recording"])))
            calls = {c["name"]: c.get("result") for c in data["calls"]}
            if calls.get("chain"):
                stats["raw_chains"] += 1
                chain = calls["chain"]
                meta = data["result"].get("oi") or {}
                if not meta.get("at") or not meta.get("expiry"):
                    continue
                sample = m.oi_sample(chain, meta["expiry"], m.timestamp(meta["at"]))
                stats["legs_parsed"] += len(sample["legs"])
                samples[meta["at"]] = sample
                old = samples.get(meta.get("baseline"))
                spot = data["result"].get("first_index_spot")
                if not old or not spot or not meta.get("through"):
                    continue
                slot = m.timestamp(meta["through"])
                if not m.snapshot_in_slot(old, slot - m.THREE) or not m.snapshot_in_slot(sample, slot):
                    continue
                window = m.option_window(sorted({leg["strike"] for leg in chain}), spot)
                changes = m.compare_chain(sample, old, window)
                if len(window) != 5 or any(len(changes.get(k, {})) != 2 for k in window):
                    continue
                rows = [m.strike_oi_evidence(k, sample, old, changes, {}) for k in window]
                if any(min(row["oi"].values()) <= 0 for row in rows):
                    continue
                # India VIX is absent in these recordings. Check invariants
                # across both limits of the allowed floor without inventing VIX.
                for side in (1, -1):
                    for minimum in (0.05, 0.30):
                        checks = selection.assess_oi(rows, side, minimum)
                        assert [r["strike"] for r in checks] == [window[2 - side], window[2 - 2 * side]]
                        for r in checks:
                            if not r["failures"]:
                                assert r["dominance"] >= minimum and r["gap"] > 0 and r["fresh"] > 0
                                assert r["premium_change"] > 0 and r["neighbours"]
                                assert not selection.writing(rows)["CE" if side == 1 else "PE"]
                        stats["oi_invariant_checks"] += 1
                stats["paired_windows"] += 1
    else:
        name = [name for name in files if name.startswith("state/")][-1]
        state = json.loads(git("show", rev + ":" + name))
        assert state["day"] == date
        stats["samples"] = len(state["samples"])
        stats["with_premiums"] = sum(bool(x.get("premiums")) for x in state["samples"])
        bars = m.parse_candles(state["minutes"], m.timestamp(date + "T15:31:00+05:30"))
        opens = m.day_time(bars[0].start, 9, 15)
        stats["three_minute_bars"] = len(m.aggregate(bars, 3, opens))
        for n in range(1, 116):
            through = opens + n * m.THREE
            # Confirm the price engine cannot inspect bars after the decision.
            observed = [b for b in bars if b.start < through]
            if not state.get("map") or day == 7:
                continue
            assert m.price_event(observed, opens, through, state["map"]) == m.price_event(
                bars, opens, through, state["map"]
            )
            stats["causality_checks"] += 1
        for record in sorted(records, key=lambda r: r["at"]):
            oi = record.get("oi_update") or {}
            rows = oi.get("window", [])
            vix = (record.get("india_vix") or {}).get("value")
            if (
                len(rows) != 5
                or not vix
                or not all(
                    min(r["oi"].values()) > 0 and len(r["change_pct"]) == 2
                    for r in rows
                    if None not in r["oi"].values()
                )
                or any(None in r["oi"].values() for r in rows)
            ):
                continue
            if not all("indicative_premium_flow" in r for r in rows):
                continue
            stats["oi_windows"] += 1
            ts = record["expected_through"]
            side = (record.get("selected_position") or record.get("price_event") or {}).get("side")
            previous = [s for s in state["samples"] if s["received_at"] < ts]
            minimum = m.oi_floor(
                previous,
                [r["strike"] for r in rows],
                m.timestamp(ts),
                oi["source"],
                record["selected_expiry"],
                vix,
            )
            if not side:
                continue
            checks = selection.assess_oi(rows, side, minimum)
            passed = [r["strike"] for r in checks if not r["failures"]]
            stats["directional_windows"] += 1
            stats["oi_pass"] += bool(passed)
            if record["decision"] == "ENTRY" or (day == 15 and ts[11:16] == "09:24"):
                stats["original_entries"] += record["decision"] == "ENTRY"
                stats["entries_any_oi_pass"] += record["decision"] == "ENTRY" and bool(passed)
                ref = by_record.get(record["at"])
                reasons = historical_prices(record, ref, rows, minimum) if ref else ["UNMATCHED_HISTORY"]
                examples.append(
                    dict(
                        slot=ts[11:16],
                        decision=record["decision"],
                        side=side,
                        oi_pass=passed,
                        price_and_oi=reasons,
                        commit=ref,
                    )
                )
    return dict(date=date, revision=rev, audit_rows=len(records), counts=stats, examples=examples)


if __name__ == "__main__":
    print(json.dumps([screen(day, rev) for day, rev in REVISIONS.items()], indent=2))
