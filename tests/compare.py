"""Offline component controls. Run from the checkout with python tests/compare.py."""
from concurrent.futures import ProcessPoolExecutor
import hashlib
import json
import tempfile
from pathlib import Path

import replay_v52 as r

V52 = "c615fdc5de9515cac3f2187a9945800507d52223"
V53 = "06c01dacaedc954b66734a46664e50c0f3d15d35"
OUT = r.ROOT / "docs/candidate"
MODES = ("51", "52", "candidate", "51_common_management", "52_structure",
         "52_participation", "spread_rank", "52_targets", "no_decay", "tight_runner")


def load(name, source, folder):
    path = folder / (name + ".py")
    path.write_bytes(source)
    spec = r.importlib.util.spec_from_file_location(name, path)
    engine = r.importlib.util.module_from_spec(spec)
    r.sys.modules[name] = engine
    spec.loader.exec_module(engine)
    return engine


def configure(mode, folder):
    old = r.load_baseline(r.ROOT, folder)
    base = load("base52", r.git(r.ROOT, "show", V52 + ":market_scanner.py"), folder)
    if mode in ("51", "52"):
        return old if mode == "51" else base
    engine = load("trial", r.git(r.ROOT, "show", V53 + ":market_scanner.py"), folder)
    if mode == "51_common_management":
        engine.market_step = old.market_step

        def legacy(snapshot, state, config, price, chain, history, issue):
            return old.evaluate_entries(snapshot, state, config, price, chain,
                                        history[0][3] if history else None, issue)
        engine.evaluate_entries = legacy
    elif mode == "52_structure":
        engine.market_step = base.market_step
    elif mode == "52_participation":
        engine.qualify_strike = base.qualify_strike
    elif mode == "spread_rank":
        qualify = engine.qualify_strike

        def spread_only(*args):
            result = qualify(*args)
            if result["reason"] == "QUALIFIED":
                result["score"] = 0  # Existing tie-break chooses the narrowest spread.
            return result
        engine.qualify_strike = spread_only
    elif mode == "52_targets":
        engine.objectives = base.objectives
    elif mode == "no_decay":
        engine.premium_projection = lambda b, d, g, rate, tick, x, t: base.premium_projection(b, d, g, 0, tick, x, t)
    elif mode == "tight_runner":
        engine.trail_condition = lambda *args: "CONTROL_TIGHT"
    if mode != "candidate":
        engine.VERSION = mode
    return engine


def run(job):
    day, modes = job
    reader = r.old_input_frames if day in r.ORIGINAL_INPUTS else r.audit_frames
    frames = sorted(reader(r.ROOT, day), key=lambda f: (f[0]["through"], f[0]["decision_at"]))
    assert frames
    rows = []
    with tempfile.TemporaryDirectory() as directory:
        for mode in modes:
            engine = configure(mode, Path(directory))
            scans, events, _ = r.replay(engine, day, frames)
            rows.append((day, mode, scans, events))
    print(day, [(m, sum(e["kind"] == "ENTRY" for e in ev)) for _, m, _, ev in rows], flush=True)
    return rows


def main():
    OUT.mkdir(exist_ok=True)
    days = sorted(r.ORIGINAL_INPUTS.keys() | r.AUDITS.keys())
    with ProcessPoolExecutor(4) as pool:
        rows = [x for group in pool.map(run, [(d, MODES) for d in days]) for x in group]
    scans, events, summary = [], [], []
    for mode in MODES:
        cases = [(d, s, e) for d, m, s, e in rows if m == mode]
        ss = [x for _, s, _ in cases for x in s]
        ee = [x for _, _, e in cases for x in e]
        for day, s, e in cases + [("all", ss, ee)]:
            metrics = r.summarize(s, e)
            summary.append(dict(mode=mode, day=day, **{k:v for k,v in metrics.items() if not isinstance(v, dict)}))
        if mode in MODES[:3]:
            scans.extend(ss)
        events.extend(ee)
    for name, data in (("scans", scans), ("events", events), ("metrics", summary)):
        r.csv_output(OUT / (name + ".csv"), data)
    sources = {rev: hashlib.sha256(r.git(r.ROOT, "show", rev + ":market_scanner.py")).hexdigest()
               for rev in (r.BASE, V52)}
    sources["candidate"] = hashlib.sha256(r.git(r.ROOT, "show", V53 + ":market_scanner.py")).hexdigest()
    (OUT / "sources.json").write_text(json.dumps(sources, indent=2) + "\n")


if __name__ == "__main__":
    main()
