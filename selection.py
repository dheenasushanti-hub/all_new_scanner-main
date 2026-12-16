"""Pure entry filters. All prices and risk distances are per unit, before tax."""

from math import isfinite, sqrt
from statistics import median

MIN_RR = 1.05
LEGS = ("CE", "PE")


def dominance(row):
    call, put = (row["oi"][leg] for leg in LEGS)
    return (put - call) / (put + call)


def floors(history, rows):
    """Require typical strength for this strike or the current expiry window.

    The local median caps the requirement when a strike was much farther
    from ATM earlier in the session. A missing baseline cannot qualify.
    """
    local = median(abs(dominance(r)) for r in rows)
    return {k: min(median(values), local) if values else 1.0 for k, values in history.items()}


def writing(rows):
    return {
        leg: [
            r["strike"]
            for r in rows
            if r["change_pct"][leg] > 0
            and r["indicative_premium_flow"].get(leg, {}).get("inference") == "WRITING_BUILDUP"
        ]
        for leg in LEGS
    }


def flow(row, side):
    """Strengthening defense or retreat of opposing OI, net of adverse changes."""
    own, defense = LEGS if side == 1 else LEGS[::-1]
    d = row["change_pct"]
    inferred = row["indicative_premium_flow"]
    # A rising option with rising OI can be buying alongside writing
    # on the other leg. Do not mislabel this as adverse writing.
    if (
        inferred.get(own, {}).get("inference") == "BUYING_BUILDUP"
        and inferred.get(defense, {}).get("inference") == "WRITING_BUILDUP"
        and d[defense] > 0
    ):
        return d[defense] + d[own]
    return d[defense] - d[own]


def assess_oi(rows, side, minimum):
    """Rows are sorted low to high with ATM in the middle. Never substitute ATM."""
    own, defense = LEGS if side == 1 else LEGS[::-1]
    writers = writing(rows)
    result = []
    for offset in (1, 2):
        i = 2 - offset * side
        r = rows[i]
        k = r["strike"]
        adjacent = [rows[j] for j in {2, i + side, i - side} if 0 <= j < 5]
        supporting = [a["strike"] for a in adjacent if side * dominance(a) > 0 and flow(a, side) > 0]
        # Neighbours corroborate direction. The purchased strike itself
        # must still pass both absolute and relative OI requirements.
        if not supporting and len(adjacent) >= 2:
            recent = [
                a["strike"]
                for a in adjacent
                if a["strike"] in writers[defense]
                and a["indicative_premium_flow"].get(own, {}).get("premium_change", 0) > 0
                and flow(a, side) > 0
            ]
            if len(recent) >= 2:
                supporting = recent
        threshold = minimum[k] if isinstance(minimum, dict) else minimum
        margin = side * dominance(r)
        gap = r["oi"][defense] - r["oi"][own]
        fresh = flow(r, side)
        change = r["indicative_premium_flow"].get(own, {}).get("premium_change", 0)
        failures = []
        if all(writers.values()):
            failures.append("TWO_SIDED_WRITING")
        if writers[own]:
            failures.append("OPPOSING_WRITING")
        if gap <= 0 or margin < threshold:
            failures.append("INSUFFICIENT_OI_DOMINANCE")
        if fresh <= 0:
            failures.append("OI_DOMINANCE_WEAKENING")
        if not supporting:
            failures.append("NO_NEIGHBOUR_CONFIRMATION")
        if change <= 0:
            failures.append("NO_PREMIUM_EXPANSION")
        result.append(
            dict(
                strike=k,
                offset=offset,
                gap=gap,
                dominance=margin,
                minimum=threshold,
                fresh=fresh,
                neighbours=sorted(supporting),
                premium_change=change,
                failures=failures,
            )
        )
    return result


def price_check(signal, context, minute, spot, expiry_day):
    side = signal["side"]
    if side * (minute.close - minute.open) <= 0:
        return "UNCONFIRMED_LAST_MINUTE"
    if any(side * (value - signal["level"]) <= 0 for value in (minute.close, spot)):
        return "LEVEL_RECLAIMED"
    if "confirmation_level" in signal and side * (spot - signal["confirmation_level"]) <= 0:
        return "REVERSAL_NOT_CONFIRMED"
    structure = context.get("recent_structure", {})
    if structure.get("breakout") == side:
        boundary = structure["high" if side == 1 else "low"]
        if side * (spot - boundary) <= 0:
            return "BREAKOUT_RECLAIMED"
    if side * (spot - signal["invalidation"]) <= 0:
        return "STRUCTURE_INVALID"
    if context["high"] <= context["low"]:
        return "FLAT_BAR"
    if side * (context["close"] - context["open"]) <= 0:
        return "DIRECTION_NOT_CONFIRMED"
    previous = context.get("previous_close")
    if previous is not None and side * (context["close"] - previous) <= 0:
        return "NO_CLOSE_FOLLOW_THROUGH"
    return None


def weakening_wall(row, side):
    """Only demote an OI-only barrier with two corroborated changes in positioning."""
    own, defense = LEGS if side == 1 else LEGS[::-1]
    # A relative shift can coexist with a growing absolute wall. Compare
    # the actual OI gap as well, using the chain before this scan.
    prior = row.get("prior_oi", {})
    if not prior.get(own) or not prior.get(defense):
        return False
    if row["oi"][own] - row["oi"][defense] >= prior[own] - prior[defense]:
        return False
    for deltas, movement in (
        (row["change_pct"], row["indicative_premium_flow"]),
        (row.get("prior_change_pct", {}), row.get("prior_flow", {})),
    ):
        if (
            movement.get(defense, {}).get("inference") != "WRITING_BUILDUP"
            or movement.get(own, {}).get("premium_change", 0) <= 0
            or deltas.get(defense, 0) <= 0
            or deltas.get(defense, 0) <= deltas.get(own, 0)
        ):
            return False
    return True


def levels(side, spot, context, rows, reference, step):
    """Nearest obstacles first. Never discard a close obstacle to improve RR."""
    role = "RESISTANCE" if side == 1 else "SUPPORT"
    pool = {p: name for p, name in reference}
    for row in rows:
        if side * dominance(row) < 0 and not weakening_wall(row, side):
            pool[row["strike"]] = "LIVE_OI"
    for test in context.get("defended_intraday", []):
        if test["role"] == role:
            pool[test["level"]] = "DEFENDED_INTRADAY"
    out = []
    for price in sorted(pool, reverse=side < 0):
        if side * (price - spot) <= 0:
            continue
        if out and abs(out[-1][0] - price) < 0.25 * step:
            continue
        out.append((price, pool[price]))
    return out


def screen_setup(signal, context, minute, spot, expiry_day, rows, minimum, references, step):
    """One set of gates for historical and current decisions, before quotes."""
    side = signal["side"]
    goals = levels(side, spot, context, rows, references, step)[:2]
    checks = assess_oi(rows, side, minimum)
    reason = price_check(signal, context, minute, spot, expiry_day)
    if reason is None:
        # For opening reversals the signal only becomes actionable beyond
        # the confirmation extreme. Never roll past the first target after that.
        anchor = context["close"]
        if side * (signal.get("confirmation_level", anchor) - anchor) > 0:
            anchor = signal["confirmation_level"]
        original = levels(side, anchor, context, rows, references, step)
        if original and side * (spot - original[0][0]) >= 0:
            goals = original[:2]
            reason = "FIRST_OBJECTIVE_ALREADY_REACHED"
        elif len(goals) < 2:
            reason = "TWO_OBJECTIVES_REQUIRED"
        elif side * (goals[0][0] - spot) < 12 * MIN_RR:
            reason = "OBSTACLE_INSIDE_MINIMUM_REWARD"
        elif all(r["failures"] for r in checks):
            reason = "NO_ELIGIBLE_STRIKE"
    return dict(decision=reason or "AWAITING_QUOTES", objectives=goals, strike_checks=checks)


def expected_move(spot, vix, minutes):
    return spot * vix / 100 * sqrt(max(0, minutes) / (252 * 375))


def risk(row, side, spot, targets, vix, minutes, expiry_day, bid, ask, greeks, lot, fee):
    """Conservative local Greek approximation, not a forecast or a fill."""
    if not all(
        type(greeks.get(k)) in (float, int) and isfinite(greeks[k])
        for k in ("iv", "delta", "theta", "gamma", "volume")
    ):
        return "MISSING_GREEKS_OR_VOLUME"
    iv = greeks["iv"]
    delta = side * greeks["delta"]
    theta = greeks["theta"]
    gamma = greeks["gamma"]
    volume = greeks["volume"]
    if not (0 < iv <= 500 and 0 < delta <= 1 and -100000 < theta <= 0 and 0 <= gamma <= 1):
        return "INVALID_GREEKS"
    spread = ask - bid
    if not 0 < bid <= ask or spread > min(1.5, ask * (0.01 if expiry_day else 0.015)) or volume < lot:
        return "ILLIQUID"
    if row["premium_change"] <= spread:
        return "MOMENTUM_BELOW_SPREAD"
    move = expected_move(spot, vix, minutes)
    d1, d2 = (side * (level - spot) for level in targets)
    if not 0 < d1 < d2 or d2 > move:
        return "INSUFFICIENT_REMAINING_MOVE"
    if expiry_day and gamma * d1 > 0.5:
        return "EXPIRY_GAMMA_RISK"
    # Charge time to T1 plus a spread and per-unit round trip cost allowance.
    # Apply the same time model to both objectives. The session deadline is
    # an upper bound, not the assumed time of every T2 touch.
    elapsed, elapsed2 = (min(minutes, max(3, minutes * (d / move) ** 2)) for d in (d1, d2))
    decay = abs(theta) * elapsed / 375
    decay2 = abs(theta) * elapsed2 / 375
    reward2 = delta * d2 - decay2 - spread - fee
    width = round(min(15.0, max(12.0, 12 + (iv - 12) * 0.12 + spread)), 2)
    reward = delta * d1 - decay - spread - fee
    rr = reward / (width + fee)
    row.update(
        iv=iv,
        delta=delta,
        volume=volume,
        bid=bid,
        ask=ask,
        spread=spread,
        remaining_move=move,
        theta_cost=decay,
        theta_cost_t2=decay2,
        minutes_t1=elapsed,
        minutes_t2=elapsed2,
        reward_t2=reward2,
        trail=width,
        reward=reward,
        rr=rr,
    )
    if ask <= width:
        return "PREMIUM_BELOW_RISK"
    if rr < MIN_RR or reward2 <= reward:
        return "NET_RR_OR_T2_DECAY"
    return None


def rank(rows):
    eligible = [r for r in rows if not r["failures"]]
    if not eligible:
        return None
    metrics = {
        "gap": 0.18,
        "dominance": 0.18,
        "fresh": 0.14,
        "momentum": 0.15,
        "volume": 0.05,
        "liquidity": 0.05,
        "delta": 0.05,
        "rr": 0.20,
    }
    for r in eligible:
        r["momentum"] = r["premium_change"] / r["ask"]
        r["liquidity"] = 1 / (1 + r["spread"])
    maxima = {k: max(r[k] for r in eligible) for k in metrics}
    for r in eligible:
        r["score"] = sum(w * r[k] / maxima[k] for k, w in metrics.items())
    return max(eligible, key=lambda r: (r["score"], r["gap"], -r["offset"]))


def protection(p, spot, premium):
    """Stop priority on simultaneous closes. Caller persists and emits alerts."""
    if premium is not None:
        p["peak"] = max(p["peak"], premium)
        p["premium_stop"] = max(p["premium_stop"], round(p["peak"] - p["trail"], 2))
        if premium <= p["premium_stop"]:
            return "PREMIUM_STOP"
    if spot is not None:
        side = p["side"]
        if side * (spot - p["stop"]) <= 0:
            return "STRUCTURAL_STOP"
        if side * (spot - p["target2"]) >= 0:
            return "T2_REACHED"
        if not p["target1_hit"] and side * (spot - p["target"]) >= 0:
            return "T1"
    return "HOLD" if spot is not None and premium is not None else "DATA_GAP"
