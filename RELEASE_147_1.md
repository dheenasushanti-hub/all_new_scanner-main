# NIFTY scanner 147.1.0

This release updates the entry logic in 147.0.0 (base f3c3779). It retains the existing live workflow, position format, alert delivery, deadlines and exit management. There is no order placement. No trading rule refers to a specific date, time of a past signal or strike number.

## What changed

- Compare the last three completed three-minute bars before the signal. This is the shortest sequence with two close-to-close changes. Two rises or two falls establish local direction. Otherwise an inside-range signal is blocked. A close beyond the range can establish a continuation without another pre-open level crossing. A first break against an established trend needs a rejection.
- Reversals require a double rejection or wick retest, a directional close and a break of the preceding bar's extreme. While the opening range is forming, a close beyond the preceding body can qualify if spot then clears the extreme. Check live confirmation again before entry.
- Removed the 55% and 65% candle body requirements, half-candle extension limit and fixed spot drift cap. Check three-minute direction and progress from the previous close, final one-minute direction, level retention, unchanged ATM, target integrity and net risk/reward at the refreshed quote. Passing the first objective after confirmation invalidates the setup.
- For each ITM candidate, require the correct absolute OI advantage and divide that gap by combined OI. Use the lower of the median absolute imbalance for that strike earlier in the session and the median across the five current strikes. The historical sample must match source and expiry. The local cap accounts for strikes moving toward ATM. VIX and expiry still affect the final risk checks.
- Any increase in OI with a falling premium is treated as possible writing. Opposing or two-sided writing anywhere in the five-strike window blocks the direction. The former 1.9% cutoff is gone. Small changes can reflect noise. These observations cannot identify trade initiators.
- Require fresh directional flow and premium expansion. A neighbour can confirm with aligned OI dominance and flow. Otherwise two neighbours must show supportive writing, rising purchased-side premiums and favourable flow. Neither route overrides the selected strike's own OI test.
- Discount an OI-only obstacle only if its absolute advantage has shrunk and two consecutive comparisons show supporting writing, faster growth on the supporting side and increasing purchased-side premiums. Mapped and defended levels remain in force. A weakening obstacle can still hold.
- Retain risk inputs for candidates reaching the final calculation, including bid, ask, Greeks, volume, time remaining and refreshed spot. The audit can reproduce the calculation even when RR fails.

The three-bar pattern, median comparison and corroboration rules are design choices. The tests check their behaviour. They do not establish optimal parameters. The prior ranking weights, liquidity and Greek checks, time model, cost allowance and dynamic 12–15 point trail remain as documented in RELEASE_147.md. Minimum net RR stays at 1.05. Spot drives targets. T1 books half and T2 exits the remainder. Closing stops can be exceeded between scans. No fresh entries from 15:00 IST and session exit on the 15:15 run.

## Recorded cases

| IST | Evidence available at that scan | New preliminary decision |
| --- | --- | --- |
| Dec 15 09:24 | Opening reversal confirmed below 25992.4 | 26050 PE and 26100 PE advance to quote checks |
| Dec 16 09:30 | Prior low broke. 25900 PE had an 11.17% call OI advantage, below the old 16.5% pooled floor and above its 7.13% local requirement. The 25800 OI obstacle weakened. | 25900 PE advances. 25850 PE fails absolute dominance |
| Dec 16 09:36 | Spot had already crossed the first objective after the close | Reject a late entry |
| Dec 16 11:24 | The earlier 25700 CE alert relied on a retest of 25770.8. The 25787.9 close remained below the 25792.2 range high amid mixed closes. | Reject as sideways |

These cases informed the design. The December 16 replay also allowed preliminary CE checks at 10:00 and 10:03 after upward breaks. It does not impose a full-day bearish label using later prices.

## Verification

Run from the repository root with full Git history and Python 3.11.

    python -m unittest
    python replay_checks.py
    python check_archives.py /path/to/snapshots

- 58 tests passed on Python 3.11 and 3.12. All six workflow shell blocks passed syntax checks. The release handoff was exercised in isolation.
- regression_147_1.json covers Dec 4–16, 2026. There were 476 OI checks on Dec 4 and 805 checks that later bars could not change earlier price decisions. Of 538 potentially comparable Dec 9–16 scans, one lacked sufficient history. Of 537 screened independently, 29 reached quote checks. The replay checks OI against the state saved with each scan. It excludes position sequencing and does not assume fills, final Greeks or a win rate.
- archive_checks_147_1.json uses separate NIFTY tick archives from [Vaibhav9401 on Kaggle](https://www.kaggle.com/datasets/vaibhav9401/nifty-raw-ticks-2026-12-14) for Dec 4, 7, 8, 9, 10, 11 and 14. Of 50,157 quotes, 48,957 matched a recorded expiry, strike, leg and exchange token. Dec 7 lacked archived identifiers for 1,200 quotes. Across 787 complete paired windows, 672 of 3,148 candidates passed OI checks alone. Of those, 662 had a bid above the previous last price.
- The optional archive check reads files named 04.csv through 14.csv for those seven sessions. Use the nearest listed NIFTY expiry and the latest tick received within five seconds before each three-minute boundary from 09:18 through 15:15 IST. Keep positive OI, positive last and non-crossed positive quotes. Columns are date, slot_ist (HH:MM:SS), expiry, exchange_token, strike, leg, received_utc (ISO with offset), last, oi, bid and ask. Archived spot closes locate ATM. These external snapshots differ from dispatch timestamps. Raw third-party files are excluded.
- No complete executable quote and Greek history was available for Dec 15–16. Live Upstox, the optional licensed NSE gateway, external scheduling and mail transport were not exercised. No production run was dispatched during validation.

If rollback is needed, reconcile open positions and pending alerts first. Revert the code and workflow together while preserving current state and audit files.
