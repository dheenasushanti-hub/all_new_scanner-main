"""Replay Dec 3/4 from the committed captures without inventing missing inputs.

Run from the repository with PYTHONPATH=. python tests/replay_v141.py
--workbooks /workspace/attachments --report /tmp/v141-replay.json
"""

import argparse
from collections import Counter
from datetime import datetime, time
import gzip
import json
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

import v141 as v

TARGETS = {"2026-12-03": "inputs_v140_1", "2026-12-04": "inputs_v140"}


def workbook_bars(path):
    with zipfile.ZipFile(path) as workbook:
        root = ET.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
    rows = root.findall(".//{*}sheetData/{*}row")
    assert len(rows) > 1, path
    for row in rows[1:]:
        values = [cell.findtext("{*}v") for cell in row.findall("{*}c")]
        stamp = datetime.strptime(values[0], "%d %b %y %I:%M %p").replace(tzinfo=v.IST)
        yield v.Candle(stamp, *(float(value.replace(",", "")) for value in values[1:5]))


def replay(day, root):
    files = sorted((root / day).glob("*.json.gz"))
    if not files:
        raise ValueError(f"No committed captures for {day}")
    decisions, evaluations, pressure, context, quote_checks, oi_gaps = (
        Counter() for _ in range(6)
    )
    state = None
    timeline = []
    for path in files:
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            record = json.load(stream)
        began = v.timestamp(record["scan_started_at"])
        now = max(v.timestamp(stamp) for stamp in record["clock_samples"])
        if state is None:
            state = v.state_for(began.date())
        calls = {}
        for call in record["calls"]:
            if "result" in call:
                calls.setdefault(call["name"], []).append(call)
        session = calls.get("session", [{}])[0].get("result")
        if session is None:
            decisions["NO_EXCHANGE_SESSION_RECORDED"] += 1
            continue
        opens, closes = map(v.timestamp, session)
        candles = [
            call["result"]
            for call in calls.get("candles", [])
            if not call["args"] or call["args"] == [v.INDEX]
        ]
        # A refetch can revise the current candle. Replay the final captured response.
        raw = candles[-1] if candles else []
        expiry, contracts = calls.get("contracts", [{"result": (None, [])}])[0][
            "result"
        ]
        received = (record["result"].get("oi") or {}).get("at")
        sample = None
        if received and calls.get("chain"):
            sample = v.make_sample(
                calls["chain"][0]["result"], expiry, v.timestamp(received)
            )
            assert v.timestamp(received) <= now
        quotes = {}
        for call in calls.get("quotes", []):
            for key, value in call["result"].items():
                if v.timestamp(value["timestamp"]) <= now:
                    if key not in quotes or v.timestamp(
                        value["timestamp"]
                    ) >= v.timestamp(quotes[key]["timestamp"]):
                        quotes[key] = value
        index = {}
        if v.INDEX in quotes:
            index = {v.INDEX: quotes[v.INDEX]}
        fetch = lambda keys: {key: quotes[key] for key in keys if key in quotes}
        result = v.scan(
            state,
            now,
            opens,
            closes,
            raw,
            expiry,
            contracts,
            sample,
            index,
            fetch,
            v.Limits(None, None),
            v.exact_minute(began - v.timedelta(seconds=1)),
        )
        decisions[result["decision"]] += 1
        context[result["market"].get("local", "UNAVAILABLE")] += 1
        for item in result["evaluations"]:
            evaluations[item["status"]] += 1
            pressure[item["oi"]["status"]] += 1
            if item["oi"]["status"] == "OI_UNAVAILABLE":
                oi_gaps[item["oi"]["reason"]] += 1
        if result["spot"] is not None:
            grid = v.contract_grid(contracts)
            for side in (1, -1):
                choices = v.strike_candidates(grid, contracts, side, result["spot"])
                _, checked = v.choose_contract(
                    choices, quotes, now, v.Limits(None, None)
                )
                quote_checks.update(item["reason"] for item in checked)
        assert (
            result["decision"] != "ENTRY"
        ), "Missing closing map or budget must block entry"
        timeline.append(
            {
                "at": result["at"],
                "decision": result["decision"],
                "through": result["data_through"],
                "market": dict(result["market"]),
                "spot": result["spot"],
                "evaluations": result["evaluations"],
            }
        )
    assert len(timeline) > 100, (day, len(timeline))
    assert len(state["minutes"]) > 300
    return (
        {
            "captures": len(files),
            "decisions": dict(decisions),
            "market_states": dict(context),
            "setup_evaluations": dict(evaluations),
            "oi_evaluations": dict(pressure),
            "oi_unavailable_reasons": dict(oi_gaps),
            "strike_quote_checks": dict(quote_checks),
            "unavailable_inputs": [
                "complete prior-session closing chain",
                "INR risk budgets",
            ],
            "timeline": timeline,
        },
        v.parse_candles(state["minutes"], now),
        opens,
    )


def compare_workbooks(root, day, minutes, opens):
    result = {}
    for duration in (1, 5, 15, 30, 60):
        path = next(root.glob(f"**/*OHLC-{duration}min-*.xlsx"))
        supplied = {
            bar.start: bar
            for bar in workbook_bars(path)
            if bar.start.date().isoformat() == day
        }
        calculated = minutes if duration == 1 else v.aggregate(minutes, duration, opens)
        values = lambda b: (b.open, b.high, b.low, b.close)
        comparable = [b for b in calculated if b.start in supplied]
        mismatches = [
            {
                "start": b.start.isoformat(),
                "capture": values(b),
                "workbook": values(supplied[b.start]),
            }
            for b in comparable
            if values(b) != values(supplied[b.start])
        ]
        if duration > 1:
            lower = next(root.glob(f"**/*OHLC-{1 if duration == 5 else 5}min-*.xlsx"))
            lower_duration = 1 if duration == 5 else 5
            finer = [
                b for b in workbook_bars(lower) if b.start.date().isoformat() == day
            ]
            for stamp, expected in supplied.items():
                group = [
                    b for b in finer if stamp <= b.start < stamp + duration * v.MINUTE
                ]
                if len(group) == duration // lower_duration:
                    actual = (
                        group[0].open,
                        max(b.high for b in group),
                        min(b.low for b in group),
                        group[-1].close,
                    )
                    assert actual == values(expected), (day, duration, stamp, actual)
        result[str(duration)] = {
            "workbook_rows": len(supplied),
            "overlap": len(comparable),
            "exact_matches": len(comparable) - len(mismatches),
            "mismatches": mismatches,
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workbooks", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = {}
    for day, folder in TARGETS.items():
        daily, minutes, opens = replay(day, Path("audit") / folder)
        daily["workbook_comparison"] = compare_workbooks(
            args.workbooks, day, minutes, opens
        )
        report[day] = daily
        comparable = sum(
            row["overlap"] for row in daily["workbook_comparison"].values()
        )
        exact = sum(
            row["exact_matches"] for row in daily["workbook_comparison"].values()
        )
        assert comparable > 45
        assert exact == comparable, (day, exact, comparable)
        assert daily["oi_evaluations"]["CONFIRMED"] > 0
        assert daily["oi_evaluations"]["OI_NOT_ALIGNED"] > 0
        if day == "2026-12-03":
            assert any(
                item["setup"]["side"] == -1 and item["oi"]["status"] == "CONFIRMED"
                for row in daily["timeline"]
                if row["at"][11:16] < "10:10"
                for item in row["evaluations"]
            )
        if day == "2026-12-04":
            assert any(
                row["market"].get("local") == "BEARISH_TO_BULLISH"
                for row in daily["timeline"]
                if "10:15" <= row["at"][11:16] <= "11:00"
            )
        print(
            day,
            daily["captures"],
            "recorded scans;",
            f"{exact}/{comparable} exact captured/workbook OHLC matches;",
            f"OI: {daily['oi_evaluations']}; entries: {daily['decisions'].get('ENTRY', 0)}",
        )
    args.report.write_text(
        json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
