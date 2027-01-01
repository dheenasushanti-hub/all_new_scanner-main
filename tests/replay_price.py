"""Compare the price-structure release with v6.2 on pinned chronological tapes."""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
import json
from pathlib import Path
from zipfile import ZipFile

import csv

import replay_v6 as previous

ref = previous.evidence
ROOT = ref.ROOT
V62 = "745e756ecc4fcf1fba0677ff30a12f017371e144"
V62_HASH = "c0bf88cee31906850784cbb468cd756dbff5071ed05febb64f48fcca5e0742a0"
JAN_AUDIT = "7fa371d7b81e1ac7582275e43064c5052368c326"
SESSIONS = ("11", "17", "18", "21", "22", "23", "24", "28", "29", "30", "31", "01")
JAN_SLOTS = ("09:21", "09:36", "09:45", "09:48", "09:51", "09:54", "10:09", "10:54", "11:27",
             "11:30", "12:03", "12:21", "13:18", "13:36", "13:39", "13:48", "14:27", "14:57")
ABLATION = "7.0.0_NO_MARKET_OI_VETO"


def frames(day):
    if day != "01":
        return previous.frames(day)
    name = "audit/market_scan_v2_live_2027-01-01.jsonl"
    capture = ref.git(ROOT, "show", f"{JAN_AUDIT}:{name}").decode().splitlines()
    return [(row["replay"], row) for row in ref.candidate.iter_audit_rows(capture) if row.get("slot")]


def baseline():
    return previous.load_reference(V62, V62_HASH, "nifty_v62_reference")


def run(day):
    tape = frames(day)
    ref.ANCHORS[day] = JAN_SLOTS if day == "01" else previous.REVIEW_SLOTS.get(day, ())
    engines = [baseline(), ref.candidate]
    results = []
    for engine in engines:
        scans, events, details = ref.replay(engine, day, tape)
        results.append((engine.VERSION, scans, events, details))
    # This is an offline ablation of the broad entry veto alone. Quotes,
    # contract-level OI, targets, and risk controls all remain in force.
    original_version = ref.candidate.VERSION
    original_participation = ref.candidate.broad_participation
    def without_veto(flow):
        label = original_participation(flow)
        return "MIXED" if label == "PERSISTENT_ADVERSE" else label

    try:
        ref.candidate.VERSION = ABLATION
        ref.candidate.broad_participation = without_veto
        scans, events, _ = ref.replay(ref.candidate, day, tape)
        results.append((ABLATION, scans, events, []))
    finally:
        ref.candidate.VERSION = original_version
        ref.candidate.broad_participation = original_participation
    if day == "01":
        expected = [(r["slot"][11:16], event["kind"], event["position"]["strike"], event["position"]["instrument_type"],
                     event["position"]["entry_ask"], event.get("premium")) for _, r in tape for event in r["events"]]
        observed = [(r["slot"], r["kind"], r["strike"], r["leg"], r["entry"], r["ref_bid"]) for r in results[0][2]]
        if observed != expected or len(tape) != 121:
            raise AssertionError("The baseline did not reproduce the January 1 live audit")
        baseline_scans, baseline_evidence = results[0][1], results[0][3]
        if sum(row["regime"] == "SIDEWAYS" for row in baseline_scans) != 108:
            raise AssertionError("The baseline did not reproduce the January 1 sideways count")
        for row in baseline_evidence:
            for event in row["outcome"]:
                if event["kind"] == "ENTRY":
                    flow = row["flows"][event["leg"]]
                    if not (flow["aligned"] and flow["sustained"]):
                        raise AssertionError("The baseline did not reproduce the January 1 entry participation")
    metrics = [(version, ref.summarize(scans, events)) for version, scans, events, _ in results]
    print(day, [(v, m["entries"], m["t1"], m["t2"], m["pre_t1_exit"], m["reference_points"])
                for v, m in metrics], flush=True)
    return day, results


def checked_release(events, bundle):
    if bundle is None:
        return
    with ZipFile(bundle) as z:
        old = list(csv.DictReader(z.read("docs/v6.2/events.csv").decode().splitlines()))
    fields = ("day", "slot", "kind", "position", "strike", "entry", "ref_bid", "t1_spot", "t2_spot")
    keys = lambda entries: [tuple(str(row[k]) if row[k] is not None else "" for k in fields)
                            for row in entries if row["engine"] == "6.2.0" and row["day"] in previous.SESSIONS]
    if keys(old) != keys(events):
        raise AssertionError("The archived v6.2 release did not reproduce")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "docs/v7")
    parser.add_argument("--v62-package", type=Path, help="Verify the archived December baseline against the previous release")
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    scans, events, evidence, metrics = [], [], [], []

    def summarize(day, version, frames, outcomes):
        m = ref.summarize(frames, outcomes)
        return dict(day=day, engine=version, **{k: v for k, v in m.items() if not isinstance(v, dict)})

    with ProcessPoolExecutor(max_workers=args.jobs) as pool:
        for day, rows in pool.map(run, SESSIONS):
            for engine, session_scans, session_events, session_evidence in rows:
                scans.extend(session_scans)
                events.extend(session_events)
                evidence.extend(session_evidence)
                metrics.append(summarize(day, engine, session_scans, session_events))
    checked_release(events, args.v62_package)
    for version in ("6.2.0", ref.candidate.VERSION, ABLATION):
        metrics.append(summarize("all", version, [r for r in scans if r["engine"] == version],
                                 [r for r in events if r["engine"] == version]))
    matched = previous.matched_entries(events, "6.2.0", ref.candidate.VERSION)
    regimes = Counter((r["day"], r["engine"], r["native_regime"] if "native_regime" in r else r["regime"],
                       r["native_phase"] if "native_phase" in r else r["phase"], "ENTRY" in r["events"])
                      for r in scans)
    classifications = [dict(day=day, engine=engine, regime=regime, phase=phase, entry=entry, scans=count)
                       for (day, engine, regime, phase, entry), count in regimes.items()]
    for name, rows in (("metrics", metrics), ("scans", scans), ("events", events), ("matched_entries", matched),
                       ("market_states", classifications)):
        ref.csv_output(args.output / (name + ".csv"), rows)
    with (args.output / "decision_evidence.jsonl").open("w", encoding="utf-8") as log:
        for row in evidence:
            log.write(json.dumps(row, separators=(",", ":")) + "\n")
    sources = dict(historical_capture=previous.ARCHIVE, january_audit=JAN_AUDIT, baseline=V62,
                   baseline_sha256=V62_HASH, candidate_sha256=ref.candidate.CODE_HASH, sessions=SESSIONS)
    (args.output / "sources.json").write_text(json.dumps(sources, indent=2) + "\n")


if __name__ == "__main__":
    main()
