"""Offline paired replay of the twelve release-review sessions."""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import importlib.util
import json
import subprocess
import sys
from collections import Counter
from datetime import timedelta
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import market_scanner as candidate

BASE = "1d613861927eae3ee83aed3fb16fc002e43944d5"
BASE_HASH = "c35e7cf9d2dae3217353f1d189072d7524075494d9ddd6c34b61d52bfd281abc"
ORIGINAL_INPUTS = {
    "03": ("a2acaa7dde638a9a4d97bd113267aa93554f954f", "inputs_v140_1"),
    "04": ("ca3d5c04e88925417246c1acfd688eaff2b59edb", "inputs_v140"),
}
AUDITS = {
    "11": ("v146",), "15": ("v146",), "17": ("v147",), "18": ("v147", "v148"),
    "21": ("v148",), "22": ("v148", "v2"), "23": ("v2",), "24": ("v2",),
    "28": ("v2",), "29": ("v2",),
}
ANCHORS = {
    "28": ("09:18", "09:57", "10:18", "11:30", "11:42", "13:24", "14:27"),
    "29": ("09:18", "09:21", "09:24", "09:27", "09:30", "09:33", "09:48", "09:51", "09:54",
           "10:03", "10:09", "10:15", "10:18", "10:21", "10:24", "10:27", "10:30", "10:33",
           "11:18", "11:21", "11:39", "11:42", "11:54", "12:03", "12:06", "12:09", "12:12",
           "12:15", "13:03", "13:06", "13:36", "13:57", "14:09", "14:12", "14:15", "14:18",
           "15:03", "15:06"),
}


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args])


def load_baseline(repo, destination):
    data = git(repo, "show", f"{BASE}:market_scanner.py")
    if hashlib.sha256(data).hexdigest() != BASE_HASH:
        raise ValueError("Frozen baseline source does not match its manifest")
    path = destination / "baseline_v51.py"
    path.write_bytes(data)
    spec = importlib.util.spec_from_file_location("baseline_v51", path)
    engine = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = engine
    spec.loader.exec_module(engine)
    return engine


def clock_frame(opens, closes, dispatch, decision):
    return dict(
        opens=candidate.iso(opens), closes=candidate.iso(closes),
        dispatch_at=candidate.iso(dispatch), decision_at=candidate.iso(decision),
        through=candidate.iso(min(candidate.slot_at(opens, dispatch), candidate.slot_at(opens, closes))),
    )


def old_input_frames(repo, day):
    revision, folder = ORIGINAL_INPUTS[day]
    prefix = f"audit/{folder}/2026-12-{day}"
    paths = git(repo, "ls-tree", "-r", "--name-only", revision, "--", prefix).decode().splitlines()
    for path in paths:
        tape = json.loads(gzip.decompress(git(repo, "show", f"{revision}:{path}")))
        calls = tape["calls"]
        session = next((c["result"] for c in calls if c["name"] == "session" and c.get("result")), None)
        if not session:
            continue
        opens, closes = map(candidate.timestamp, session)
        dispatch = candidate.timestamp(tape["scan_started_at"])
        decision = candidate.timestamp(tape["clock_samples"][-1])
        if not opens <= dispatch <= decision:
            continue
        raw = clock_frame(opens, closes, dispatch, decision)
        raw.update(
            source="UPSTOX", tier="ORIGINAL_CAPTURE_SPOT_FALLBACK",
            spot_minutes=next((c["result"] for c in calls
                               if c["name"] == "candles" and not c["args"] and c.get("result")), []),
        )
        prior = next((c["result"] for c in calls if c["name"] == "prior_ten" and c.get("result")), [])
        if prior:
            previous_day = candidate.timestamp(prior[0][0]).date()
            prior_opens = candidate.instant(previous_day, 9, 15)
            prior_closes = candidate.instant(previous_day, 15, 30)
            raw["prior_session"] = dict(
                opens=candidate.iso(prior_opens), closes=candidate.iso(prior_closes),
                bars_by_width={"3": [], "10": [row for row in prior
                                                if (candidate.timestamp(row[0]) - prior_opens)
                                                % (10 * candidate.MINUTE) == timedelta()]},
            )
        tick = next((c["result"][candidate.INDEX] for c in calls if c["name"] == "quotes"
                     and candidate.INDEX in (c.get("result") or {})), None)
        if tick:
            raw["spot"] = tick
        yield raw, tape.get("result") or {}


def audit_frames(repo, day):
    for version in AUDITS[day]:
        name = f"audit/market_scan_{version}_live_2026-12-{day}.jsonl"
        lines = git(repo, "show", f"{BASE}:{name}").decode().splitlines()
        for row in candidate.iter_audit_rows(lines):
            raw = candidate.legacy_frame(row)
            if raw:
                yield raw, row
                continue
            market = row.get("market") or {}
            if day not in ("11", "15") or not row.get("expected_through"):
                continue
            slot = candidate.timestamp(row["expected_through"])
            opens = candidate.instant(slot.date(), 9, 15)
            decision = candidate.timestamp(row["at"])
            if decision < slot:
                continue
            raw = clock_frame(opens, candidate.instant(slot.date(), 15, 30), slot, decision)
            raw.update(source="UPSTOX", tier="ARCHIVED_3M_STRUCTURE", spot_minutes=[],
                       opening_map=None, listed_expiry=row.get("selected_expiry"))
            if market.get("through") == raw["through"] and all(k in market for k in ("open", "high", "low", "close")):
                raw["native_3m"] = [candidate.iso(slot - candidate.INTERVAL),
                                     *(market[k] for k in ("open", "high", "low", "close"))]
            yield raw, row


def native_structure(engine, raw, memory, bars):
    """Compare the corridor component at archive resolution without inventing minute bars."""
    if "native_3m" not in raw:
        return {}
    start, o, h, low, c = raw["native_3m"]
    bar = engine.Bar(engine.timestamp(start), o, h, low, c, 0)
    if bars and bar.start <= bars[-1].start:
        return {}
    if bars and bar.start - bars[-1].start != engine.INTERVAL:
        bars.clear()
        memory.clear()
    bars.append(bar)
    scale = max(1, median(b.high - b.low for b in bars[-10:]))
    # The archive contains three-minute ranges. Use non-overlapping groups
    # of three as a scale estimate for the coarse diagnostic only.
    groups = [bars[i:i + 3] for i in range(0, len(bars) - 2, 3)]
    long_scale = median(max(b.high for b in g) - min(b.low for b in g) for g in groups[-6:]) if groups else scale
    nodes = [(x, side, "ARCHIVED_3M_PIVOT", 0.65) for side in (1, -1)
             for _, x in engine.local_pivots(bars[-24:], -side)]
    flows = {side: engine.path_flow({}, None, c, side, 50, None, {}) for side in (1, -1)}
    px = engine.corridor_step(memory, nodes, bars, [], 50, scale, max(1, 0.25 * scale), long_scale, None, flows)
    return dict(native_regime=px["regime"], native_protected=px["protected"], native_close=c,
                native_high=h, native_low=low, native_phase=px["phase"])


def details_for_row(row):
    return {k: row.get(k) for k in ("strike", "side", "reason", "geometry", "contract",
                                   "plan", "participation", "reference_quote", "refresh_at",
                                   "paced_minutes", "paced_targets")}


def recorded_strikes(raw, preflight, chain, history, anchor_family, initial_spot):
    """Use archived receipts to expose both families even when the engine blocked entry."""
    if not chain or not history:
        return []
    refresh = raw.get("refresh") or {}
    lookup = refresh.get("quotes") or {}
    try:
        at = candidate.timestamp(refresh["received_at"])
    except candidate.INPUT_ERRORS:
        at = preflight["now"]
        lookup = {}
    rules = candidate.Rules()
    valid_refresh = preflight["now"] <= at < preflight["scan"] + candidate.INTERVAL
    spot = candidate.fresh_read(lookup.get(candidate.INDEX), "last_price", preflight["scan"], at, rules)
    grid = sorted(set(raw.get("listed_grid") or chain.grid))
    legs = set(anchor_family)
    for side in (1, -1):
        legs.update((candidate.leg_for(side), strike) for strike in
                    candidate.strike_candidates(grid, spot.price if spot and valid_refresh else initial_spot, side))
    data = []
    for leg, strike in sorted(legs):
        opt = chain.legs.get((strike, leg))
        if not opt:
            continue
        bid = candidate.confirmed_bid(lookup.get(opt.key), preflight["scan"], at, rules) if valid_refresh else None
        ask = candidate.fresh_read(lookup.get(opt.key), "ask", preflight["scan"], at, rules) if bid else None
        use_refresh = bid and ask and spot and ask.price >= bid.price
        result = candidate.strike_participation(
            opt, history, preflight, rules, bid=bid.price if use_refresh else None,
            ask=ask.price if use_refresh else None, spot=spot.price if use_refresh else None,
        )
        data.append(dict(leg=leg, strike=strike, basis="REFRESH_BID_ASK" if use_refresh else "CHAIN_SAMPLE",
                         quote=bid.at.isoformat() if use_refresh else None,
                         bid=bid.price if use_refresh else opt.bid, ask=ask.price if use_refresh else opt.ask,
                         **result))
    return data


def event_record(engine, day, slot, event):
    p = event["position"]
    v = event.get("premium")
    final = event["kind"] in ("T2", "SL/EXIT")
    first = p.get("t1_premium_reference")
    entry = p.get("entry_ask")
    pl = ((v + first) / 2 - entry if first is not None else v - entry) if final and v is not None else None
    peak = p.get("trail_peak")
    return dict(
        engine=engine.VERSION, day=day, slot=slot, kind=event["kind"], id=event["id"], position=p["id"],
        detected=event["detected_at"], observed=event["observed_at"],
        strike=p["strike"], leg=p["instrument_type"], expiry=p.get("expiry"), pattern=p.get("pattern"),
        opportunity_kind=p.get("opportunity_kind"),
        entry=entry, ref_bid=v, entry_spot=p["entry_spot"], stop=p["initial_premium_stop"],
        t1_spot=p["target"], t2_spot=p["target2"],
        t1_premium=(p.get("premium_targets") or [None, None])[0],
        t2_premium=(p.get("premium_targets") or [None, None])[1],
        result=event["reason"], fraction=p.get("fraction"), trail_peak=peak,
        peak_giveback=round(peak - v, 4) if final and peak is not None and v is not None else None,
        reference_points=round(pl, 4) if pl is not None else None,
        sequence_validated_points=event.get("reference_result_points"),
        extension=p.get("target2_extended_at"),
        quote_basis=p.get("last_bid_basis"), sequence=p.get("bid_sequence"),
        gap=p.get("gap_from"), stop_ambiguity=p.get("trade_stop_ambiguity"),
    )


def replay(engine, day, frames):
    scans, events, evidence = [], [], []
    state, native_memory, native_bars, captures = {}, {}, [], []
    for raw, historical in frames:
        was = state.get("position")
        state, decision, audit, observed = engine.process_scan(raw, state, engine.ScanConfig(mode="replay"))
        ctx = audit.get("price_context", {})
        slot = raw["through"][11:16]
        if raw["through"][8:10] != day:
            raise AssertionError("Replay leaked a session")
        setup = ctx.get("prepared") or {}
        selected = decision.get("selected") or {}
        manage = audit.get("management", {})
        bids = manage.get("observations", [])
        chosen = details_for_row(selected)
        entry = next((e for e in observed if e["kind"] == "ENTRY"), None)
        if len({e["id"] for e in observed}) != len(observed):
            raise AssertionError("Duplicate event in one scan")
        if was and entry:
            raise AssertionError("Opened while a prior position occupied the scan")
        norm = candidate.normalize_snapshot(raw)
        market = raw.get("chain")
        chain = candidate.valid_chain(market, norm, candidate.Rules())[0] if market else None
        tick = candidate.fresh_read(raw.get("spot"), "last_price", norm["scan"], norm["now"], candidate.Rules())
        history = candidate.participation_history(market, captures, norm, candidate.Rules(),
                                                  tick.price if tick else None) if chain else []
        review = slot in ANCHORS.get(day, ()) or entry is not None
        contracts = []
        if review and tick:
            family = [(candidate.leg_for(c["side"]), c["strike"]) for c in decision.get("candidates", [])]
            contracts = recorded_strikes(raw, norm, chain, history, family, tick.price)
        writing = None
        if entry:
            p = entry["position"]
            evidence_at_entry = next((c for c in contracts
                                      if (c["leg"], c["strike"]) == (p["instrument_type"], p["strike"])), None)
            if evidence_at_entry and evidence_at_entry["intervals"]:
                previous = evidence_at_entry["intervals"][1:]
                count = sum(x["classification"] == "WRITING" for x in previous)
                writing = count >= 2 and 2 * count >= len(previous)
        if chain and not any(candidate.slot_at(norm["open"], candidate.capture_time(c)) == norm["scan"]
                             for c in captures):
            captures.append({**market, "spot_value": tick.price if tick else None})
            del captures[:-candidate.PARTICIPATION_INTERVALS]
        retired = ctx.get("last_opportunity") or {}
        reasons = [decision["decision"], *(setup.get("reasons") or [])]
        if retired.get("at") == candidate.iso(norm["scan"]):
            reasons.append(retired.get("reason"))
        scan = dict(
            engine=engine.VERSION, day=day, slot=slot, decision_at=raw["decision_at"], tier=raw["tier"],
            minute_bars=len(raw.get("spot_minutes", [])), chain=bool(raw.get("chain")),
            refresh=bool(raw.get("refresh")), held_tape=bool(raw.get("position_tape")),
            original=historical.get("decision"), decision=decision["decision"],
            spot=ctx.get("observed_spot"), close=ctx.get("last_close"), regime=audit.get("regime"),
            protected=audit.get("protected"), phase=ctx.get("phase"), local=ctx.get("local_direction"),
            map_issue=ctx.get("map_issue"), chain_issue=audit.get("chain_issue"),
            ce_reason=next((c.get("reason") for c in ctx.get("assessments", []) if c["side"] == 1), None),
            pe_reason=next((c.get("reason") for c in ctx.get("assessments", []) if c["side"] == -1), None),
            strike_checks="|".join(str(c.get("reason")) for c in decision.get("candidates", [])),
            setup_reason=setup.get("reason"), pattern=setup.get("pattern"),
            family=setup.get("strikes"), selected=selected.get("strike"),
            selected_participation=(selected.get("participation") or {}).get("classification"),
            prior_persistent_writing=writing,
            exhausted=any(r in ("RELEASE_ALREADY_TRAVELLED", "REACTION_TOO_LATE", "MEASURED_ROUTE_CONSUMED",
                                "MOVE_ALREADY_TRAVELLED", "ORIGINAL_ROUTE_SPENT", "ROUTE_MOSTLY_CONSUMED",
                                "RELEASE_LOST_PACE", "ROTATION_ROOM_ALREADY_USED") for r in reasons),
            holding=was["id"] if was else None, updates=len(bids),
            amendments=sum(str(b.get("review", "")).startswith("EXTEND_TO_") for b in bids),
            events="|".join(e["kind"] for e in observed),
        )
        scan.update(native_structure(engine, raw, native_memory, native_bars))
        scans.append(scan)
        events.extend(event_record(engine, day, slot, event) for event in observed)
        if review and day in ANCHORS:
            evidence.append(dict(
                **scan, initial_bid_at=(raw.get("spot") or {}).get("timestamp"),
                completed_candles=[b.serialize() for b in norm["bars"][-3:]],
                reversal_watch=ctx.get("reversal_watch"),
                chain_receipt=(raw.get("chain") or {}).get("received_at"),
                refresh_receipt=(raw.get("refresh") or {}).get("received_at"),
                held_strike=was["strike"] if was else None,
                corridor=ctx.get("corridor"), assessments=ctx.get("assessments"),
                guard=ctx.get("guard"), price_evidence=ctx.get("price_evidence"), opening=ctx.get("opening"),
                flows=ctx.get("flows"), eligible=decision.get("anchor_strikes"),
                candidates=list(map(details_for_row, decision.get("candidates", []))),
                observed_strikes=contracts,
                selected_details=chosen, blockers=decision.get("blockers"),
                management=manage, outcome=[event_record(engine, day, slot, e) for e in observed],
            ))
    if len({e["id"] for e in events}) != len(events):
        raise AssertionError("Duplicate event across scans")
    closes = {raw["through"]: scan["close"] for (raw, _), scan in zip(frames, scans, strict=True)
              if scan["close"] is not None}
    by_position = {e["slot"]: e for e in events if e["kind"] == "ENTRY"}
    for (raw, _), scan in zip(frames, scans, strict=True):
        if "ENTRY" in scan["events"]:
            event = by_position[scan["slot"]]
            later = closes.get(candidate.iso(candidate.timestamp(raw["through"]) + 5 * candidate.INTERVAL))
            if later is not None:
                scan["signed_spot_after_15m"] = round((later - event["entry_spot"])
                                                      * (1 if event["leg"] == "CE" else -1), 4)
    return scans, events, evidence


def summarize(scans, events):
    entries = [e for e in events if e["kind"] == "ENTRY"]
    t1 = {e["position"] for e in events if e["kind"] == "T1"}
    finals = [e for e in events if e["kind"] in ("T2", "SL/EXIT")]
    measured = [e["reference_points"] for e in finals if e["reference_points"] is not None]
    givebacks = [e["peak_giveback"] for e in finals if e["peak_giveback"] is not None]
    forecasts = [s["signed_spot_after_15m"] for s in scans if "signed_spot_after_15m" in s]
    return dict(
        frames=len(scans), source_tiers=dict(Counter(s["tier"] for s in scans)),
        exact_minute_frames=sum(s["minute_bars"] >= 3 for s in scans),
        native_3m_frames=sum("native_regime" in s for s in scans),
        chain_frames=sum(s["chain"] for s in scans), refresh_frames=sum(s["refresh"] for s in scans),
        held_tape_frames=sum(s["held_tape"] for s in scans), entries=len(entries), t1=len(t1),
        t2=sum(e["kind"] == "T2" for e in finals),
        pre_t1_exit=sum(e["position"] not in t1 for e in finals),
        unresolved=len(entries) - len(finals), observed_exit_pairs=len(measured),
        reference_points=round(sum(measured), 4) if measured else None,
        median_observed_giveback=round(median(givebacks), 4) if givebacks else None,
        sideways_entries=sum(s["regime"] == "SIDEWAYS" and "ENTRY" in s["events"] for s in scans),
        rotation_entries=sum(s["phase"] == "ROTATION" and "ENTRY" in s["events"] for s in scans),
        entries_after_persistent_writing=sum(s["prior_persistent_writing"] is True for s in scans),
        directional_positive_15m=sum(value > 0 for value in forecasts),
        directional_observed_15m=len(forecasts),
        extensions=sum(s["amendments"] for s in scans), exhausted_blocks=sum(s["exhausted"] for s in scans),
        directions=dict(Counter(mark for s in scans if (mark := s.get("native_regime") or s.get("regime")))),
        decisions=dict(Counter(s["decision"] for s in scans)),
    )


def csv_output(path, rows):
    fields = list(dict.fromkeys(k for row in rows for k in row))
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    baseline = load_baseline(args.source, args.output)
    all_scans, all_events, all_evidence, results = [], [], [], {}
    for day in sorted(ORIGINAL_INPUTS.keys() | AUDITS.keys()):
        frames = list(old_input_frames(args.source, day) if day in ORIGINAL_INPUTS else audit_frames(args.source, day))
        frames.sort(key=lambda item: (candidate.timestamp(item[0]["through"]),
                                      candidate.timestamp(item[0]["decision_at"])))
        if not frames:
            raise AssertionError(f"No usable archive for December {day}")
        results[day] = {}
        for engine in (baseline, candidate):
            scans, events, evidence = replay(engine, day, frames)
            all_scans.extend(scans)
            all_events.extend(events)
            all_evidence.extend(evidence)
            results[day][engine.VERSION] = summarize(scans, events)
        print(day, [(key, value["frames"], value["entries"], value["t1"], value["t2"])
                    for key, value in results[day].items()], flush=True)
    csv_output(args.output / "scans.csv", all_scans)
    csv_output(args.output / "events.csv", all_events)
    payload = dict(
        baseline_commit=BASE, baseline_sha256=BASE_HASH, candidate_sha256=candidate.CODE_HASH,
        sessions=results,
        aggregate={engine.VERSION: summarize([s for s in all_scans if s["engine"] == engine.VERSION],
                                             [e for e in all_events if e["engine"] == engine.VERSION])
                   for engine in (baseline, candidate)},
    )
    (args.output / "summary.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    with (args.output / "anchor_evidence.json").open("w", encoding="utf-8") as stream:
        stream.write("[\n")
        stream.write(",\n".join(json.dumps(row, separators=(",", ":")) for row in all_evidence))
        stream.write("\n]\n")


if __name__ == "__main__":
    main()
