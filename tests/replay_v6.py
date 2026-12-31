"""Replay the ten representative sessions from frozen chronological archives."""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import replay_v52 as evidence

ROOT = evidence.ROOT
ARCHIVE = "fa613fd0354c866573b457e98967c9e949b05d8e"
BASELINE = "06c01dacaedc954b66734a46664e50c0f3d15d35"
BASELINE_HASH = "e873efca4c73004c5420748c169ae21f0f02365ca0f05c698ba74256de980cf2"
SESSIONS = ("11", "18", "21", "22", "23", "24", "28", "29", "30", "31")
REVIEW_SLOTS = {
    "11": ("09:27", "10:03", "11:21", "13:30"),
    "18": ("09:42", "09:45", "09:48", "10:42", "13:30"),
    "21": ("09:57", "10:00", "12:12", "14:24"),
    "22": ("09:21", "12:45", "13:15", "13:18"),
    "23": ("09:48", "09:54", "10:33", "11:45", "12:18", "12:21", "12:30", "13:39", "14:15"),
    "24": ("09:42", "09:45", "09:48", "12:48", "13:33"),
    "28": ("09:45", "10:00", "10:15", "10:18", "11:42", "12:54", "13:24", "14:27", "14:57"),
    "29": ("09:18", "09:27", "09:33", "10:15", "10:18", "12:09", "13:03", "13:57", "14:09", "14:18"),
    "30": ("09:48", "09:57", "10:00", "10:03", "10:33"),
    "31": ("09:21", "10:33", "12:24", "12:33", "12:36", "12:39", "12:42", "12:45", "13:00", "13:36", "14:54"),
}


def frames(day):
    if day in ("30", "31"):
        path = f"audit/market_scan_v2_live_2026-12-{day}.jsonl"
        lines = evidence.git(ROOT, "show", f"{ARCHIVE}:{path}").decode().splitlines()
        rows = [(r["replay"], r) for r in evidence.candidate.iter_audit_rows(lines) if r.get("slot")]
    else:
        rows = evidence.audit_frames(ROOT, day)
    return sorted(rows, key=lambda pair: (pair[0]["through"], pair[0]["decision_at"]))


def load_baseline():
    source = evidence.git(ROOT, "show", f"{BASELINE}:market_scanner.py")
    if hashlib.sha256(source).hexdigest() != BASELINE_HASH:
        raise AssertionError("Baseline source hash differs")
    with TemporaryDirectory() as directory:
        path = Path(directory) / "nifty_v53_reference.py"
        path.write_bytes(source)
        spec = importlib.util.spec_from_file_location("nifty_v53_reference", path)
        engine = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = engine
        spec.loader.exec_module(engine)
        return engine


def run(day):
    data = frames(day)
    evidence.ANCHORS[day] = REVIEW_SLOTS[day]
    results = []
    for engine in (load_baseline(), evidence.candidate):
        scans, events, details = evidence.replay(engine, day, data)
        results.append((engine.VERSION, scans, events, details, evidence.summarize(scans, events)))

    def key(slot, e):
        p = e["position"]
        return (slot, e["kind"], p["strike"], p["instrument_type"], p["entry_ask"], e.get("premium"))

    if day == "31":
        native = [key(r["slot"][11:16], e) for _, r in data for e in r["events"]]
        observed = [(e["slot"], e["kind"], e["strike"], e["leg"], e["entry"], e["ref_bid"])
                    for e in results[0][2]]
        if observed != native:
            raise AssertionError("Dec 31 v5.3 replay does not reproduce live events")
    print(day, [(v, m["entries"], m["t1"], m["t2"], m["pre_t1_exit"]) for v, _, _, _, m in results], flush=True)
    return day, results


def notification_latency():
    path = "state/market_state_v145_live.json"
    delivery = json.loads(evidence.git(ROOT, "show", f"{ARCHIVE}:{path}"))
    result = []
    for _, row in frames("31"):
        for event in row["events"]:
            item = next((n for n in delivery.get("outbox", []) if n["id"] == event["id"]), {})
            def elapsed(start, end):
                if start and end:
                    return round((evidence.candidate.timestamp(end) - evidence.candidate.timestamp(start)).total_seconds(), 3)
                return None
            result.append(dict(slot=row["slot"][11:16], kind=event["kind"], id=event["id"],
                observed_at=event["observed_at"], detected_at=event["detected_at"], smtp_sent_at=item.get("sent_at"),
                observation_to_detection_s=elapsed(event["observed_at"], event["detected_at"]),
                detection_to_smtp_s=elapsed(event["detected_at"], item.get("sent_at")),
                dispatch_to_decision_s=elapsed(row["replay"]["dispatch_at"], row["replay"]["decision_at"]),
                status=item.get("status"), smtp_stage=item.get("smtp_stage")))
    return result


def matched_entries(events):
    reference, candidate = {}, {}
    final = {(e["engine"], e["position"]): e for e in events if e["kind"] in ("T2", "SL/EXIT")}
    for event in events:
        if event["kind"] == "ENTRY":
            key = tuple(event[field] for field in ("day", "slot", "strike", "leg", "entry"))
            table = reference if event["engine"] == "5.3.0" else candidate
            table[key] = event
    pairs = []
    for key in sorted(reference.keys() & candidate.keys()):
        left, right = reference[key], candidate[key]
        ref_exit = final.get((left["engine"], left["position"]), {})
        new_exit = final.get((right["engine"], right["position"]), {})
        ref_points, new_points = ref_exit.get("reference_points"), new_exit.get("reference_points")
        pairs.append(dict(
            day=key[0], slot=key[1], strike=key[2], leg=key[3], ask=key[4],
            v53_exit_slot=ref_exit.get("slot"), v6_exit_slot=new_exit.get("slot"),
            v53_exit_bid=ref_exit.get("ref_bid"), v6_exit_bid=new_exit.get("ref_bid"),
            v53_points=ref_points, v6_points=new_points,
            point_change=round(new_points - ref_points, 4)
            if ref_points is not None and new_points is not None else None,
        ))
    return pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "docs/v6")
    parser.add_argument("--jobs", default=4, type=int)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    metrics, scans, events, details = [], [], [], []
    with ProcessPoolExecutor(args.jobs) as pool:
        for day, results in pool.map(run, SESSIONS):
            for engine, source_scans, source_events, review, summary in results:
                metrics.append(dict(day=day, engine=engine, **{k: v for k, v in summary.items() if not isinstance(v, dict)}))
                scans.extend(source_scans)
                events.extend(source_events)
                details.extend(review)
    for engine in ("5.3.0", evidence.candidate.VERSION):
        summary = evidence.summarize([r for r in scans if r["engine"] == engine],
                                     [r for r in events if r["engine"] == engine])
        metrics.append(dict(day="all", engine=engine, **{k: v for k, v in summary.items() if not isinstance(v, dict)}))
    for name, rows in (("metrics", metrics), ("scans", scans), ("events", events), ("matched_entries", matched_entries(events)),
                       ("dec31_notification_latency", notification_latency())):
        evidence.csv_output(args.output / (name + ".csv"), rows)
    payload = dict(archive=ARCHIVE, baseline=BASELINE, baseline_sha256=BASELINE_HASH,
                   candidate_sha256=evidence.candidate.CODE_HASH, sessions=SESSIONS)
    (args.output / "sources.json").write_text(json.dumps(payload, indent=2) + "\n")
    with (args.output / "decision_evidence.jsonl").open("w", encoding="utf-8") as log:
        for row in details:
            log.write(json.dumps(row, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
