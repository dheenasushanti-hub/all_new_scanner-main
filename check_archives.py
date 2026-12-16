"""Check external option snapshots against archived NIFTY contracts. No trade simulation."""

import csv
import gzip
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

import market_scanner as m
import selection as s
from replay_checks import REVISIONS, git


def market_data(day):
    rev = REVISIONS[day]
    if day == 4:
        audit = git("show", rev + ":audit/market_scan_v140_2026-12-04.jsonl")
        recording = next(
            json.loads(line)["input_recording"]
            for line in reversed(audit.splitlines())
            if json.loads(line).get("input_recording")
        )
        calls = json.loads(gzip.decompress(git("show", rev + ":" + recording)))["calls"]
        contracts = next(c["result"][1] for c in calls if c["name"] == "contracts")
        keys = {
            (r["expiry"], f"{r['strike_price']:.1f}:{r['instrument_type']}"): r["instrument_key"]
            for r in contracts
        }
        minutes = next(c["result"] for c in calls if c["name"] == "candles" and not c["args"])
    else:
        version = {7: "v141_shadow", 8: "v144_live"}.get(day, "v145_live")
        state = json.loads(git("show", f"{rev}:state/market_state_{version}.json"))
        keys = {(x["expiry"], name): leg[0] for x in state["samples"] for name, leg in x["legs"].items()}
        minutes = state["minutes"]
    return keys, {m.timestamp(row[0]) + m.MINUTE: row[4] for row in minutes}


def check(day, directory):
    keys, spots = market_data(day)
    counts = Counter()
    slots = defaultdict(dict)
    with (directory / f"{day:02}.csv").open(newline="") as file:
        for row in csv.DictReader(file):
            counts["quotes"] += 1
            assert row["date"] == f"2026-12-{day:02}"
            at = m.timestamp(row["date"] + "T" + row["slot_ist"] + "+05:30")
            assert 0 < (at - m.timestamp(row["received_utc"])).total_seconds() <= 5
            strike, leg = float(row["strike"]), row["leg"]
            expiry = row["expiry"]
            name = f"{strike:.1f}:{leg}"
            key = "NSE_FO|" + row["exchange_token"]
            if (expiry, name) not in keys:
                counts["no_archived_contract"] += 1
                continue
            assert key == keys[expiry, name] and leg in s.LEGS
            assert name not in slots[at, expiry]
            bid, ask, last, oi = map(float, [row["bid"], row["ask"], row["last"], row["oi"]])
            assert 0 < bid <= ask and last > 0 and oi > 0
            slots[at, expiry][name] = dict(
                strike=strike,
                side=leg,
                instrument_key=key,
                expiry=expiry,
                oi=oi,
                ltp=last,
                bid=bid,
                ask=ask,
            )
            counts["matched"] += 1
    history = []
    for (at, expiry), quotes in sorted(slots.items()):
        counts["slots"] += 1
        sample = m.oi_sample(list(quotes.values()), expiry, at, source="TICKS")
        previous = m.chain_at(history, at - m.THREE, expiry, "TICKS")
        history.append(sample)
        if not previous or at not in spots or at >= m.day_time(at, 15, 0):
            continue
        grid = sorted({float(k.split(":")[0]) for exp, k in keys if exp == expiry})
        window = m.option_window(grid, spots[at])
        changes = m.compare_chain(sample, previous, window)
        if len(window) != 5 or any(len(changes[k]) != 2 for k in window):
            continue
        rows = m.window_evidence(history, at, expiry, sample, previous, window, changes)
        floors = m.oi_floors(history, rows, at, "TICKS", expiry)
        counts["paired_windows"] += 1
        for side in (1, -1):
            own, other = s.LEGS[::side]
            checks = s.assess_oi(rows, side, floors)
            assert [r["strike"] for r in checks] == [window[2 - side], window[2 - 2 * side]]
            for r in checks:
                counts["candidate_checks"] += 1
                if r["failures"]:
                    continue
                k = r["strike"]
                name = f"{k:.1f}:{own}"
                assert quotes[f"{k:.1f}:{other}"]["oi"] > quotes[name]["oi"]
                assert r["dominance"] >= floors[k] and r["fresh"] > 0 and r["neighbours"]
                assert quotes[name]["ltp"] > previous["premiums"][name]
                for strike in window:
                    key = f"{strike:.1f}:{own}"
                    assert not (
                        quotes[key]["oi"] > previous["legs"][key][1]
                        and quotes[key]["ltp"] < previous["premiums"][key]
                    )
                counts["passed_oi_only"] += 1
                if quotes[name]["bid"] > previous["premiums"][name]:
                    counts["bid_above_prior_last"] += 1
    assert counts["paired_windows"]
    return counts


if __name__ == "__main__":
    print(json.dumps({day: check(day, Path(sys.argv[1])) for day in REVISIONS if day <= 14}, indent=2))
