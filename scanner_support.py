"""Shared Upstox, candle, and alert primitives used by the NIFTY scanner."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
import copy
import fcntl
import hashlib
import json
import math
import os
import time


IST = timezone(timedelta(hours=5, minutes=30))


INDEX = "NSE_INDEX|Nifty 50"


ALERT_KINDS = frozenset({"ENTRY", "EXIT", "ADJUST_SL", "T1", "T2"})


class ScannerError(RuntimeError):
    pass


class ProviderError(ScannerError):
    pass


class DataError(ScannerError):
    pass


def finite_json_float(value: Any) -> float:
    f = float(value)
    if not math.isfinite(f):
        raise ValueError("nonfinite value")
    return f


def timestamp(value: Any) -> datetime:
    if isinstance(value, bool) or value is None:
        raise DataError("Invalid timestamp")
    try:
        if isinstance(value, (int, float)) or (
            isinstance(value, str) and value.isdigit()
        ):
            n = float(value)
            if not math.isfinite(n):
                raise ValueError("nonfinite timestamp")
            dt = datetime.fromtimestamp(n / 1000 if n > 1e11 else n, timezone.utc)
        else:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError("timezone absent")
        return dt.astimezone(IST)
    except (ValueError, OverflowError, TypeError) as exc:
        raise DataError("Invalid timestamp") from exc


def read_number(value: Any, name: str, *, positive=False, nonnegative=False) -> float:
    if isinstance(value, bool):
        raise DataError("Boolean numeric field " + name)
    try:
        n = float(value)
    except (ValueError, TypeError) as exc:
        raise DataError("Invalid numeric field " + name) from exc
    if not math.isfinite(n) or (positive and n <= 0) or (nonnegative and n < 0):
        raise DataError("Nonfinite/out of range " + name)
    return n


@dataclass(frozen=True)
class Candle:
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0

    def __post_init__(self):
        if self.start.tzinfo is None or self.start.second or self.start.microsecond:
            raise DataError("Candle start must be timezone-aware, minute aligned")
        values = (self.open, self.high, self.low, self.close, self.volume)
        if (
            not all(math.isfinite(x) for x in values)
            or min(values[:4]) <= 0
            or self.volume < 0
        ):
            raise DataError("Invalid OHLCV")
        if (
            self.low > min(self.open, self.close)
            or self.high < max(self.open, self.close)
            or self.high < self.low
        ):
            raise DataError("Impossible OHLC")


def day_time(now: datetime, hour: int, minute: int) -> datetime:
    return now.astimezone(IST).replace(
        hour=hour, minute=minute, second=0, microsecond=0
    )


def exact_minute(now: datetime) -> datetime:
    return now.astimezone(IST).replace(second=0, microsecond=0)


def serialize_bar(c: Candle) -> list[Any]:
    return [c.start.isoformat(), c.open, c.high, c.low, c.close, c.volume]


def parse_candles(raw: list, now: datetime) -> list[Candle]:
    """Drop uncompleted bars; refuse inconsistent duplicates, duplicates do not shadow data."""
    if not isinstance(raw, list):
        raise DataError("Candle payload must be list")
    unique: dict[datetime, Candle] = {}
    for row in raw:
        try:
            if not isinstance(row, (list, tuple)) or len(row) < 5:
                raise DataError("Malformed candle row")
            start = timestamp(row[0])
            if start.second or start.microsecond:
                raise DataError("Unaligned candle")
            if start + timedelta(minutes=1) > now - timedelta(seconds=1):
                continue
            c = Candle(
                start,
                *(
                    read_number(row[i], f"candle_{i}", positive=True)
                    for i in range(1, 5)
                ),
                read_number(row[5], "volume", nonnegative=True)
                if len(row) > 5
                else 0.0,
            )
        except (DataError, TypeError) as exc:
            raise DataError("Invalid OHLC row") from exc
        if c.start in unique and c != unique[c.start]:
            raise DataError("Conflicting duplicate candles")
        unique[c.start] = c
    ordered = sorted(unique.values(), key=lambda c: c.start)
    if not ordered:
        raise DataError("No completed candles")
    return ordered


def contiguous_tail(bars: list[Candle]) -> list[Candle]:
    if not bars:
        return []
    start = len(bars) - 1
    while start and bars[start].start - bars[start - 1].start == timedelta(minutes=1):
        start -= 1
    return bars[start:]


def bar_end(bar: Candle, duration: int = 1) -> datetime:
    return bar.start + duration * MINUTE


def aggregate(
    bars: list[Candle], duration: int, session_open: datetime
) -> list[Candle]:
    groups: dict[datetime, list[Candle]] = {}
    for bar in bars:
        offset = (bar.start - session_open) // MINUTE
        if offset >= 0:
            start = session_open + (offset // duration) * duration * MINUTE
            groups.setdefault(start, []).append(bar)
    return [
        Candle(
            start,
            group[0].open,
            max(bar.high for bar in group),
            min(bar.low for bar in group),
            group[-1].close,
            sum(bar.volume for bar in group),
        )
        for start, group in sorted(groups.items())
        if len(group) == duration
        and all(bar.start == start + i * MINUTE for i, bar in enumerate(group))
    ]


@dataclass(frozen=True)
class Swing:
    price: float
    at: datetime
    known_at: datetime


def swings(
    bars: list[Candle], side: int, duration: int = 1, left: int = 2, right: int = 1
) -> list[Swing]:
    result = []
    for index in range(left, len(bars) - right):
        bar = bars[index]
        group = bars[index - left : index + right + 1]
        if any(
            b.start != group[0].start + k * duration * MINUTE
            for k, b in enumerate(group)
        ):
            continue
        values = [side * (b.low if side == 1 else b.high) for b in group]
        # Resolve flat extrema once, at the first occurrence.
        if values.index(min(values)) == left and values[left] < min(values[left + 1 :]):
            result.append(
                Swing(side * values[left], bar.start, bar_end(group[-1], duration))
            )
    return result


class Upstox:

    def __init__(self, token: str):
        if not token or any((c in token for c in "\r\n")):
            raise ProviderError("UPSTOX_ANALYTICS_TOKEN missing or invalid")
        self._token = token

    def get(self, path: str, params: dict | None = None):
        url = (
            "https://api.upstox.com"
            + path
            + ("?" + urlencode(params) if params else "")
        )
        req = Request(
            url,
            headers={
                "Authorization": "Bearer " + self._token,
                "Accept": "application/json",
                "User-Agent": "nifty-scanner/141.0.0",
            },
        )
        for attempt in range(2):
            try:
                with urlopen(req, timeout=7) as r:

                    def reject_constant(value):
                        raise ValueError("Invalid numeric JSON")

                    obj = json.load(
                        r, parse_constant=reject_constant, parse_float=finite_json_float
                    )
                if (
                    not isinstance(obj, dict)
                    or obj.get("status") != "success"
                    or "data" not in obj
                ):
                    raise ProviderError(
                        "Upstox returned an unsuccessful or invalid response"
                    )
                return obj["data"]
            except HTTPError as e:
                if e.code in (429, 500, 502, 503, 504) and attempt < 1:
                    time.sleep(1 + attempt)
                    continue
                raise ProviderError(f"Upstox request failed HTTP {e.code}") from None
            except (URLError, TimeoutError, OSError, ValueError):
                if attempt < 1:
                    time.sleep(1 + attempt)
                    continue
                raise ProviderError(
                    "Upstox request failed or returned invalid JSON"
                ) from None
        raise ProviderError("Upstox request failed")

    def candles(self, key=INDEX):
        data = self.get(
            "/v3/historical-candle/intraday/" + quote(key, safe="") + "/minutes/1"
        )
        if not isinstance(data, dict) or not isinstance(data.get("candles"), list):
            raise ProviderError("Invalid candle response")
        return data["candles"]

    def contracts(self, today: date):
        data = self.get("/v2/option/contract", {"instrument_key": INDEX})
        if not isinstance(data, list):
            raise ProviderError("Invalid option contract response")
        rows = []
        for r in data:
            if not isinstance(r, dict):
                raise ProviderError("Malformed contract record")
            if r.get("underlying_key") != INDEX or r.get("instrument_type") not in (
                "CE",
                "PE",
            ):
                continue
            try:
                exp = date.fromisoformat(str(r["expiry"]))
            except (ValueError, KeyError):
                continue
            if exp >= today:
                try:
                    strike = read_number(
                        r["strike_price"], "listed_strike", positive=True
                    )
                    lot = read_number(r["lot_size"], "listed_lot", positive=True)
                    key = r["instrument_key"]
                    if not lot.is_integer() or not isinstance(key, str) or not key:
                        continue
                except (DataError, KeyError):
                    continue
                rows.append(
                    {
                        "expiry": exp.isoformat(),
                        "instrument_key": key,
                        "instrument_type": r["instrument_type"],
                        "strike_price": strike,
                        "lot_size": int(lot),
                    }
                )
        if not rows:
            raise ProviderError("No unexpired NIFTY option contracts")
        expiry = min((date.fromisoformat(r["expiry"]) for r in rows)).isoformat()
        return (expiry, [r for r in rows if r["expiry"] == expiry])

    def chain(self, expiry: str, contracts: list[dict]):
        data = self.get(
            "/v2/option/chain", {"instrument_key": INDEX, "expiry_date": expiry}
        )
        if not isinstance(data, list) or not data:
            raise ProviderError("Empty option chain")
        valid = {
            r["instrument_key"]: (float(r["strike_price"]), r["instrument_type"])
            for r in contracts
            if r.get("instrument_key") and r.get("strike_price") is not None
        }
        metadata = {
            r["instrument_key"]: r for r in contracts if r.get("instrument_key")
        }
        result = []
        seen = set()
        for row in data:
            if not isinstance(row, dict):
                raise ProviderError("Malformed chain record")
            if row.get("underlying_key") != INDEX or row.get("expiry") != expiry:
                raise ProviderError("Chain underlying or expiry mismatch")
            try:
                strike = float(row["strike_price"])
            except (TypeError, ValueError, KeyError):
                raise ProviderError("Invalid strike") from None
            for side, field in (("CE", "call_options"), ("PE", "put_options")):
                option = row.get(field) or {}
                key = option.get("instrument_key")
                if not key:
                    continue
                if valid.get(key) != (strike, side) or key in seen:
                    raise ProviderError("Contract identity mismatch")
                seen.add(key)
                market = option.get("market_data") or {}
                greeks = option.get("option_greeks") or {}
                try:
                    oi = float(market["oi"]) if market.get("oi") is not None else None
                    ltp = float(market.get("ltp") or 0)
                    volume = float(market.get("volume") or 0)
                    delta = (
                        float(greeks["delta"])
                        if greeks.get("delta") is not None
                        else None
                    )
                    gamma = (
                        float(greeks["gamma"])
                        if greeks.get("gamma") is not None
                        else None
                    )
                    theta = (
                        float(greeks["theta"])
                        if greeks.get("theta") is not None
                        else None
                    )
                    vega = (
                        float(greeks["vega"])
                        if greeks.get("vega") is not None
                        else None
                    )
                    iv = float(greeks["iv"]) if greeks.get("iv") is not None else None
                    prev_oi = (
                        float(market["prev_oi"])
                        if market.get("prev_oi") is not None
                        else None
                    )
                    chain_bid = float(market.get("bid_price") or 0)
                    chain_ask = float(market.get("ask_price") or 0)
                    chain_bid_qty = float(market.get("bid_qty") or 0)
                    chain_ask_qty = float(market.get("ask_qty") or 0)
                except (ValueError, TypeError):
                    raise ProviderError("Invalid OI/greek data") from None
                if not all(
                    (
                        math.isfinite(x) and x >= 0
                        for x in (
                            ltp,
                            volume,
                            chain_bid,
                            chain_ask,
                            chain_bid_qty,
                            chain_ask_qty,
                        )
                    )
                ):
                    raise ProviderError("Invalid option chain values")
                if oi is not None and (
                    not math.isfinite(oi) or oi < 0 or not oi.is_integer()
                ):
                    oi = None
                if any(
                    (
                        x is not None and (not math.isfinite(x))
                        for x in (delta, gamma, theta, vega, iv, prev_oi)
                    )
                ):
                    raise ProviderError("Invalid option greek data")
                lot = metadata[key].get("lot_size")
                if (
                    lot is None
                    or not math.isfinite(float(lot))
                    or float(lot) <= 0
                    or (not float(lot).is_integer())
                ):
                    raise ProviderError("Missing or invalid live lot size")
                result.append(
                    {
                        "instrument_key": key,
                        "expiry": expiry,
                        "strike": strike,
                        "side": side,
                        "oi": oi,
                        "ltp": ltp,
                        "volume": volume,
                        "delta": delta,
                        "gamma": gamma,
                        "theta": theta,
                        "vega": vega,
                        "iv": iv,
                        "prev_oi": prev_oi,
                        "lot_size": lot,
                        "chain_bid": chain_bid,
                        "chain_ask": chain_ask,
                        "chain_bid_qty": chain_bid_qty,
                        "chain_ask_qty": chain_ask_qty,
                    }
                )
        # Upstox's chain supplies a spot reference and a much larger distant
        # strike universe than this strategy needs. Keep the listed grid in
        # contracts and retain the local OI profile separately.
        snapshot_spots = [r.get("underlying_spot_price") for r in data]
        observed_spots = [
            float(v)
            for v in snapshot_spots
            if type(v) in (int, float) and math.isfinite(v) and v > 0
        ]
        if observed_spots:
            center = median(observed_spots)
            result = [r for r in result if abs(r["strike"] - center) <= 650]
        if len(result) < 4 or not {"CE", "PE"}.issubset({r["side"] for r in result}):
            raise ProviderError("Incomplete option chain")
        return result

    def quotes(self, keys: list[str]):
        if not keys:
            return {}
        data = self.get(
            "/v2/market-quote/quotes", {"instrument_key": ",".join(dict.fromkeys(keys))}
        )
        if not isinstance(data, dict):
            raise ProviderError("Invalid quote response")
        out = {}
        for q in data.values():
            if not isinstance(q, dict):
                continue
            key = q.get("instrument_token")
            stamp = q.get("timestamp")
            if key not in keys or not stamp:
                continue
            try:
                price = float(q.get("last_price") or 0)
                buys = (q.get("depth") or {}).get("buy") or []
                sells = (q.get("depth") or {}).get("sell") or []
                b = buys[0] if buys else {}
                a = sells[0] if sells else {}
                numeric = {
                    name: float(q[name]) if q.get(name) is not None else None
                    for name in ("oi", "average_price")
                }
                for name, value in numeric.items():
                    if value is not None and (not math.isfinite(value)):
                        numeric[name] = None
                quoted = {
                    "last_price": price,
                    "bid": float(b.get("price") or 0),
                    "bid_qty": float(b.get("quantity") or 0),
                    "ask": float(a.get("price") or 0),
                    "ask_qty": float(a.get("quantity") or 0),
                }
                if any((not math.isfinite(x) or x < 0 for x in quoted.values())):
                    continue
                out[key] = {**quoted, "timestamp": stamp, **numeric}
            except (TypeError, ValueError):
                continue
        return out


@contextmanager
def local_lock(state_path: Path):
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(state_path) + ".lock", "a+") as f:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def new_event(state: dict, kind: str, details: dict, now: datetime) -> str:
    if kind not in ALERT_KINDS:
        raise ScannerError("Non-actionable alert kind")
    details = copy.deepcopy(details)
    email_observation = details.pop("email_observation", None)
    identity = [kind, details["position_id"]]
    if kind == "ADJUST_SL":
        identity.extend(
            (details["observed_at"], details["new_stop"], details["new_t2"])
        )
    digest = hashlib.sha256(
        json.dumps(identity, separators=(",", ":")).encode()
    ).hexdigest()[:24]
    for event in state["outbox"]:
        previous = event.get("details", {})
        if event["id"] == digest:
            return digest
        if (
            kind != "ADJUST_SL"
            and event["kind"] == kind
            and previous.get("position_id") == details["position_id"]
        ):
            return event["id"]
    event = {
        "id": digest,
        "kind": kind,
        "details": details,
        "created_at": now.isoformat(),
        "status": "PENDING",
    }
    if email_observation is not None:
        event["email_observation"] = email_observation
    state["outbox"].append(event)
    return digest


def claim_outbox(state: dict, token: str, now: datetime):
    if not token:
        raise ScannerError("Notification claim token absent")
    for event in state["outbox"]:
        if event.get("kind") not in ALERT_KINDS:
            continue
        # Previous claims with no attempted_at cannot have reached SMTP via this
        # implementation: safe to reclaim when a workflow crashed pre-delivery.
        legacy_pending = event.get("status") == "PENDING" and not event.get(
            "attempted_at"
        )
        # Old versions could CLAIM without the v123 durable commit-before-SMTP
        # protocol. Their state CANNOT prove non-delivery; do not resend.
        fresh_reclaim = (
            event.get("status") == "CLAIMED"
            and event.get("claim_policy") == "V123_PHASED"
            and not event.get("attempted_at")
        )
        if (legacy_pending or fresh_reclaim) and event["kind"] == "ENTRY":
            details = event.get("details") or {}
            active_id = (state.get("position") or {}).get("id")
            created = timestamp(event.get("created_at"))
            if details.get("position_id") != active_id or now - created > 3 * MINUTE:
                event.update(status="EXPIRED", expired_at=now.isoformat(), claim=None)
                continue
        if legacy_pending or fresh_reclaim:
            event.update(
                status="CLAIMED",
                claim=token,
                claimed_at=now.isoformat(),
                claim_policy="V123_PHASED",
            )


def append_audit(path: Path, event: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(
            json.dumps(event, sort_keys=True, allow_nan=False, separators=(",", ":"))
            + "\n"
        )
        f.flush()
        os.fsync(f.fileno())


def checked_quote(
    q: dict | None, now: datetime, max_age: float, field="last_price"
) -> float:
    if not isinstance(q, dict):
        raise DataError("Missing live quote")
    price = read_number(q.get(field), field, positive=True)
    age = (now - timestamp(q.get("timestamp"))).total_seconds()
    if not -2 <= age <= max_age:
        raise DataError("STALE_OR_FUTURE_DATED_QUOTE")
    return price


MINUTE = timedelta(minutes=1)


def arm_delivery(state: dict, token: str, now: datetime) -> int:
    if not token:
        raise ScannerError("Notification claim token required")
    count = 0
    for e in state["outbox"]:
        if (
            e.get("kind") in ALERT_KINDS
            and e.get("status") == "CLAIMED"
            and e.get("claim") == token
        ):
            # MUST be COMMITTED and PUSHED before the first SMTP socket.
            e.update(
                status="DELIVERY_UNCERTAIN",
                attempted_at=now.isoformat(),
                smtp_stage="ARMED_NO_NETWORK",
            )
            count += 1
    return count
