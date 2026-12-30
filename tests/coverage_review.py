"""Summarise exact common entries and diagnostics without filling missing exits."""
import csv
from collections import defaultdict
from compare import OUT, r

versions = ("5.1.0-rc1", "5.2.0-rc1", r.candidate.VERSION)


def read(name):
    with (OUT / (name + ".csv")).open() as f:
        return list(csv.DictReader(f))


def main():
    trades = defaultdict(list)
    for row in read("events"):
        if row["engine"] in versions:
            trades[row["engine"], row["position"]].append(row)
    results = []
    for (version, position), records in trades.items():
        start, end = records[0], records[-1]
        assert start["kind"] == "ENTRY"
        assert sum(e["kind"] == "T1" for e in records) <= 1
        final = end["kind"] in ("T2", "SL/EXIT")
        first = next((e for e in records if e["kind"] == "T1"), {})
        result = {k: start[k] for k in ("engine", "day", "slot", "detected", "strike", "leg", "pattern",
                  "entry", "entry_spot", "stop", "t1_spot", "t2_spot", "t1_premium", "t2_premium")}
        result.update(t1_time=first.get("observed"), t1_bid=first.get("ref_bid"),
                      exit_time=end["observed"] if final else None,
                      exit_bid=end["ref_bid"] if final else None,
                      outcome=end["result"] if final else "UNRESOLVED")
        result.update({k:end[k] for k in ("reference_points", "peak_giveback", "sequence", "gap", "stop_ambiguity")})
        results.append(result)
    r.csv_output(OUT / "trades.csv", results)
    matched = defaultdict(dict)
    for item in results:
        if item["reference_points"]:
            key = tuple(item[k] for k in ("day", "slot", "strike", "leg", "entry"))
            matched[key][item["engine"]] = float(item["reference_points"])
    common = [dict(day=d, slot=t, strike=k, leg=leg, entry=ask, **vals)
              for (d,t,k,leg,ask), vals in matched.items() if len(vals) == len(versions)]
    r.csv_output(OUT / "common.csv", common)
    for version in versions:
        print(version, "common", len(common), round(sum(x[version] for x in common), 4))
        for day in ("17","18","21","22","23","24","28","29"):
            subset = [x for x in results if x["engine"] == version and x["day"] == day]
            print(day, " ".join(x["slot"]+x["leg"]+x["strike"][:-2]+"="+(x["reference_points"] or "?") for x in subset))
    scans = read("scans")
    by_version = [[s for s in scans if s["engine"] == name] for name in versions]
    timeline = []
    for group in zip(*by_version, strict=True):
        assert len({(x["day"], x["slot"], x["decision_at"], x["tier"]) for x in group}) == 1
        row = {k:group[0][k] for k in ("day", "slot", "decision_at", "tier", "chain", "refresh")}
        for label, s in zip(("51", "52", "candidate"), group, strict=True):
            for field in ("regime", "decision", "ce_reason", "pe_reason", "setup_reason",
                          "strike_checks", "selected", "events", "signed_spot_after_15m"):
                row[label + "_" + field] = s[field]
        timeline.append(row)
    r.csv_output(OUT / "timeline.csv", timeline)
    for engine in versions:
        entries = [s for s in scans if s["engine"] == engine and "ENTRY" in s["events"]]
        print(engine,"writing",[(s["day"],s["slot"]) for s in entries if s["prior_persistent_writing"]=="True"])
        print("sideways with negative 15m", sum(s["regime"]=="SIDEWAYS" and bool(s["signed_spot_after_15m"])
              and float(s["signed_spot_after_15m"])<0 for s in entries))


if __name__ == "__main__":
    main()
