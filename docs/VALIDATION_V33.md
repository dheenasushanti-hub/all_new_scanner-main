# NIFTY scanner 3.3.0-rc1 — consolidated release review

**Status: candidate for review, NOT a certified trading-performance release.** No live deployment or SMTP send. Exact baseline is 3.2.0-rc1, market_scanner.py Git blob dc5e29bc64f221b36fa6f1db5cd2806c836e3405. Dec 24 audit Git blob a642307387809422bc680b17c8ab26d265d1ffb9 (09:15 through 12:51 IST). The audited window is frozen, not the whole session.

## Design

- Keep prior-session OI concentrations, fresh paired OI, independent completed-candle price structure, and protected trend separate. The current OI observation corroborates the last closed-minute hypothesis only; it is not backdated into the candle walk.
- Structural eligibility precedes scoring: two consecutive closes for a break, checked against nearby OI walls; double defence tests must be separated by a real rebound; a continuation must match the latest protected direction; reject conflicting signals, invalidated trigger or insufficient distance to the next opposing OI zone.
- Local OI-backed reversals can qualify before the broad trend flips. Fresh paired cross-strike premium/OI observations are used to confirm directional participation; neither OI sign nor a minute candle alone proves who is buying. No fitted probability claims. The 15–20 point adaptive repeated-defence tolerance, rebound fractions, existing ATR-based trigger extension, and paired-flow median are heuristic design choices, not independently calibrated probabilities or guaranteed outcomes.
- Keep the approved ATM±1/±2 ITM strike candidates. Fresh bid/ask, liquidity, same-route comparable chain, positive premium response and paired OI participation must qualify before any rank. No new fixed minimum RR. Existing dynamic premium projections, 12-point entry premium stop, 50% T1, remaining stop at planned T1 premium, T2 extension/exit and durable outbox preserved.
- Re-entry at same zone requires fresh independent structure since exit, rather than merely another minute test or favorable excursion from the previous trade.
- Restore the original v148-style subject NIFTY {strike} {CE/PE} {ENTRY/T1/T2/SL/EXIT} and field ordering. Add concise premium T1/T2 and stop adjustment/exit fraction values to that layout because spot-only targets do not convey current approved premium management. Preserve forward_test state semantics independently of email formatting. No new credential or variable, workflow logic unchanged except version check. Existing live approvals/notification path remains intact.
- Existing Upstox retries and full-market quote fallback unchanged; no unverified new provider.

## Replay outcomes
All 18 December sessions from Dec 1 through Dec 24 (2,119 frames per engine). Dec 1–16: 1,452 spot-only frames with no executable chain; neither engine creates simulated option entries, so these cannot validate T1/T2. Dec 17,18,21: reconstructed archived chain receipts with sample quotes, not continuous executable bid tape. Dec 22: mixed archived receipts and exact records. Dec 23: archived frames, counterfactual contract bids sampled. Dec 24: exact deployed frames with the historical held contract tape when matching; for different contracts, only available same-contract chain bid observations are used. No invented quotes. All replay values are modeled reference results, not fills. Intrainterval stop/target ordering cannot be established where bid tape is missing.

| Date | Frames | Baseline entries / T1 / T2 / pre-T1 exits | Candidate entries / T1 / T2 / pre-T1 exits |
|---|---:|---:|---:|
| Dec 17 | 119 | 15 / 6 / 3 / 9 | 11 / 5 / 1 / 6 |
| Dec 18 | 119 | 12 / 4 / 2 / 8 | 8 / 6 / 4 / 2 |
| Dec 21 | 114 | 16 / 5 / 3 / 10 | 10 / 3 / 2 / 7 |
| Dec 22 | 121 | 13 / 7 / 2 / 6 | 11 / 6 / 4 / 5 |
| Dec 23 | 121 | 14 / 7 / 5 / 7 | 14 / 7 / 4 / 7 |
| Dec 24 (partial) | 73 | 10 / 3 / 2 / 7 | 5 / 3 / 2 / 2 |
| Total quote-bearing | 667 | 80 / 32 / 17 / 47 | 59 / 30 / 17 / 29 |

Overall T1/entry 40.0% → 50.8%; T2/entry 21.3% → 28.8%; pre-T1 exits 47 → 29. Absolute T1 count fell from 32 to 30, T2 count unchanged. On Dec 24, 10 → 5 entry alerts, 7 → 2 pre-T1 exits. Full candidate modeled entries Dec 24:
- 09:48 25500 PE, T1 10:15 and T2 10:18, exact recorded held bid.
- 10:30 25450 PE, T1 10:36, stop 10:39 (sampled bids).
- 10:45 25400 PE, T1 10:54 and T2 10:57 (sampled bids).
- 11:24 25250 CE, structural exit 11:39 (sampled path, exit executable bid unknown).
- 12:36 25200 CE, structural exit 12:42 (sampled path, exit executable bid unknown).

The actual rejected false entries on Dec 24 at 09:30, 09:36, 10:57, 11:18, 11:39, 12:33 and 12:42 are suppressed. This also suppresses the original 12:33 entry that later reached targets; avoiding contradictory contemporaneous evidence is intentional, not hindsight cherry-picking.

Dec 22: earlier 09:21 25600 PE, T1 09:33; 11:42 25500 PE reaches T1 and T2. At 13:15 the 25250 defence is recognized, but the observed paired relative premium is -6.25 and no confirming pairs; it is not a qualified CE. The exact requested 13:15 entry and 10:30 Dec23 bullish reversal remain missed. Dec 23: double rejection yields 09:54 25500 PE, T1 10:03/T2 10:09; not a retrospective 09:48/09:51 entry. 12:18 25250 CE reaches T1/T2 at 12:21. 13:39 25300 CE reaches T1 14:12 and T2 14:15. Dec23 T2 absolute count is worse, and false entries remain in several sessions. Neither this revision nor baseline is proven reliable in future sessions. Research sessions overlap development; not an independent holdout. Do not use this review as a performance guarantee.

## Software tests
14 offline tests passed, including actual Dec24 regression, chronological future-candle isolation, duplicate suppression, absent chain, mirrored structural acceptance, repeated defence, same-zone reentry, exact email subjects, T1 half-exit and premium floor, T2/SL, mocked durable SMTP, unchanged workflow/stop/schema. Test command: python tests/test_v33.py (requires retained Dec24 audit, through12:51). Python compile and CLI version passed. No actual live email/broker fill verified. Raw replay audit and observed event times remain distinct from broker fills.

The CSV alongside this document records every replayed entry, T1, T2 and exit for each version and per-event quote coverage.
