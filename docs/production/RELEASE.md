# NIFTY market scanner 5.3.0

This bundle contains the complete scanner at the repository root and the matching workflow at `.github/workflows/market-scanner.yml`. The workflow diff changes only the expected scanner version. See `sources.json` for the production file hashes and comparator commits.

## December 30 reversal

The 09:48 scan records the 25,500 OI resistance, a rejection high of 25,496.30 and a 25,450 opposing edge. The PE watch retains that wall, its anchor and both contracts through the rebound and the 10:00 CE exit. Confirmation requires a completed close through the opposing edge, a fresh spot quote beyond half the current noise band and aligned, sustained, advancing participation with forward migration or demand at the broken level. The confirmation is checked again on refresh. A gap, expiry change, lost defence, consumed route or ageing beyond the comparable OI window retires the watch. The live collector keeps its listed strikes in scope for both the OI and quote requests. Existing position occupancy, duplicate, premium and delivery checks apply.

The archived observations decode against their recorded hashes. The v5.2 replay reproduces the live December 30 event times by scan slot, contract, entry ask and observed bid. The final code processes the same frames in order. The v5.2 and previous v5.3 release candidate first select 25,500 PE at 10:33. The final version selects 25,550 PE at 10:03 at a reference ask of 169.60 after both strikes qualify. The 25,550 PE wins on current long buildup and higher projected reward relative to risk. Its initial stop is 157.60. Spot objectives are 25,400 and 25,350. Premium targets are 191.15 and 221.40. The first qualifying bids are 192.50 at 10:33 and 234.20 at 10:57. These are replay observations. The two chains can contain different available contract quotes after counterfactual positions diverge.

The 14:51 PE still finishes without a sampled premium T1. Its best sampled bid of 184.45 remains below its 185.00 premium threshold.

## Verification

Thirty automated tests passed under Python 3.11.18, including the restored reversal, refreshed quote invalidation and gap retirement. The test suite exercises state migration, the 12-point initial stop, the 50% T1 partial, the adaptive 15/20-point runner, premium-based exits, duplicate dispatch and durable SMTP delivery with mocked I/O. The workflow parsed successfully. The scanner compiled and returned version 5.3.0.

The first twelve sessions remain a controlled regression set. December 30 is reported separately. The scan and event CSVs include receipt times, spot and option thresholds, strikes and observed bids. December 3, 4, 11 and 15 have insufficient comparable option observations for a complete premium lifecycle. Unknown quote sequences and missing exits remain unresolved in the data. These selected historical sessions do not establish independent predictive performance or actual fills.

The files were delivered locally for owner review. GitHub and live workflows are subject to the owner's separate publication approval.

## Replay totals

All 70 previously recorded candidate trade events on the twelve agreed sessions matched the final replay in slot, strike, thresholds, timestamps and observed bids. The December 17 14:15 entry is now classified as a boundary defence. Its contract, plan and outcome match the prior candidate. Some events have no observed executable bid.

| Session scope | Version | Entries | T1 | T2 | Exits before T1 |
|---|---|---:|---:|---:|---:|
| Twelve sessions | v5.1 | 32 | 20 | 11 | 11 |
| Twelve sessions | v5.2 | 36 | 17 | 8 | 17 |
| Twelve sessions | v5.3.0 | 26 | 19 | 11 | 6 |
| December 23 | v5.3.0 | 7 | 7 | 4 | 0 |
| December 28–29 | v5.3.0 | 8 | 8 | 5 | 0 |
| December 30 | v5.2 recorded and reproduced | 7 | 4 | 2 | 3 |
| December 30 | v5.3.0 | 6 | 4 | 2 | 2 |

The twelve-session prior-writing count remains three for v5.3.0, compared with two for v5.2 and eight for v5.1. The December 23 14:15 CE retains its 28.125 sampled points. The December 29 10:15 PE retains its 52.20 sampled points and original runner.
