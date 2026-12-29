# NIFTY scanner 5.2.0-rc1 release review

**Release verdict — keep this candidate offline for review.** The scanner passed 19 offline tests, including the live CLI path with a mocked provider and SMTP. On Dec 28–29 it took fewer entries, reached more executable premium targets, and had fewer exits before T1. Across all twelve sessions, T1 and T2 conversion fell and exits before T1 increased. December 23 was the largest regression. The replay supports the engineering changes and shows mixed strategy results.

## Implementation

- The persistent price and OI ledger retains prior-session ranges, pre-open OI concentrations, repeated tests, defence, weakening, provisional breaks, accepted breaks, role transitions, retests, failed breaks and reclaims. A level must have traded near its band before price or current paired OI can change its role. A closed price sequence can establish a price-only break where the archive or live chain lacks comparable participation. The current OI receipt can corroborate the outstanding break at receipt time.
- The mirrored entry logic uses one model for both continuation directions, both reversals and sideways movement. It distinguishes the protected swing from the local move. A separate developing reversal watch records the boundary, trigger and strike family while an existing setup is still unresolved. Confirmed opportunities keep their anchored ATM-1/ATM-2 CE or ATM+1/ATM+2 PE family while refreshing price, contract identity and liquidity. A resolved leg requires new structural evidence, including a supported fresh reaction after an intervening opposite drive.
- The strike checks compare actual adjacent snapshots over 3, 6, 9 and 15 minutes where available. They use premium and OI magnitude, neighbouring strikes, paired opposite-leg OI, and evidence that a writing phase is resolving. The four OI labels describe price and OI patterns. Contract rankings balance that evidence with spread, projected reward-to-risk, available distance and expiry exposure.
- The Upstox chain and Greek documentation describe theta without specifying the normalization interval. The adapter converts only explicitly labelled units. For unlabelled values the model estimates favourable or flat-spot bid erosion and reserves remaining extrinsic value over the expiry clock. Adverse spot intervals are excluded from that estimate. Observed IV contraction informs the ranking when the bid evidence also shows erosion. A zero estimate can occur when the executable bid already contains no extrinsic value and the eligible samples show no measurable erosion, as with the Dec 29 14:18 entry. The rate is an exposure estimate. [Upstox option chain](https://upstox.com/developer/api-documentation/get-pc-option-chain/) · [Upstox option Greeks](https://upstox.com/developer/api-documentation/option-greek/)
- The 12-point initial premium stop is measured from the entry ask. A confirmed bid can realize T1 against the modeled premium threshold and reduce the position by half. The runner uses a 20-point distance for confirmed directional evidence and a 15-point distance when evidence weakens. It retains the highest confirmed post-T1 bid and any existing tighter stop. A pre-receipt bid can use a still-current prior decision. Where that evidence has lapsed, the stop remains binding and any new tightening applies from the decision receipt onward. T2 can extend only with continuing contract participation and evidence that intervening barriers have weakened. The extension path passed a controlled test. The candidate made no extensions on the selected archives.
- The workflow only advances the version guard. The candidate preserves the existing approval flag, cadence, provider fallback, manual fill and reconciliation, state format, alert subjects and SMTP outbox. The collector can use the existing Upstox chain route for a post-T1 runner between the 15:00 entry cutoff and the 15:15 management cutoff. No GitHub publication, workflow dispatch, broker activity or actual SMTP send was performed.

## Frozen inputs and replay method

The deployed v5.1.0-rc1 baseline was frozen at Git commit `1d613861927eae3ee83aed3fb16fc002e43944d5`, scanner blob `44dccee16c37bdf13d4440f7cd204a5c48c45b03` and source SHA-256 `c35e7cf9d2dae3217353f1d189072d7524075494d9ddd6c34b61d52bfd281abc`. The candidate digest is recorded in `summary.json`. The twelve paired sessions use identical frames sorted by slot and recorded decision clock. For older archives, the adapter retains the recorded decision and refresh times and labels any assumed regular session close. Modeled entries require the engine's contemporaneous quote checks. Positions start flat on each day. For a different counterfactual contract, the replay uses only recorded quotes with that contract identity. [Frozen repository](https://github.com/dheenasushanti-hub/all_new_scanner-main/tree/1d613861927eae3ee83aed3fb16fc002e43944d5)

The Dec 3 and 4 tests use the original compressed capture inputs from Git history and run the normal one-minute engine without a verified pre-open OI map. Recorded spot candles, spot quotes and prior ten-minute bars are available. The old call records do not consistently timestamp chain receipts to the modern comparability standard, so these tests assess spot fallback and do not infer option fills. Dec 11 and 15 each have 119 original completed three-minute OHLC rows in the v146 market audit. Both engines receive the original resolution, decline to trade on missing one-minute inputs and run their corridor component on the archived three-minute bars in a separate coarse diagnostic. Its longer windows therefore measure three-minute samples. No one-minute sequence or executable option tape is imputed. Dec 17–22 contain older receipt-based or partial data. These sessions particularly limit T1/T2 comparisons. [Prior validation](../VALIDATION_V33.md)

## Paired results

| Dec | Frames per engine | v5.1 entry / T1 / T2 / pre-T1 exit | v5.2 entry / T1 / T2 / pre-T1 exit |
|---|---:|---:|---:|
| 3 | 120 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| 4 | 120 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| 11 | 120 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| 15 | 120 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| 17 | 120 | 1 / 1 / 0 / 0 | 4 / 1 / 0 / 2 |
| 18 | 119 | 1 / 0 / 0 / 0 | 3 / 0 / 0 / 2 |
| 21 | 114 | 4 / 2 / 0 / 2 | 5 / 2 / 0 / 3 |
| 22 | 122 | 1 / 0 / 0 / 1 | 1 / 0 / 0 / 1 |
| 23 | 121 | 7 / 7 / 5 / 0 | 5 / 3 / 0 / 2 |
| 24 | 121 | 5 / 5 / 2 / 0 | 6 / 3 / 3 / 3 |
| 28 | 121 | 7 / 3 / 3 / 4 | 7 / 4 / 3 / 3 |
| 29 | 121 | 6 / 2 / 1 / 4 | 5 / 4 / 2 / 1 |
| **Total** | **1,439** | **32 / 20 / 11 / 11** | **36 / 17 / 8 / 17** |

| Metric | v5.1 | v5.2 |
|---|---:|---:|
| T1 per entry | 62.5% | 47.2% |
| T2 per entry | 34.4% | 22.2% |
| Entries classified sideways at the scan | 18 | 13 |
| Entries in a rotation phase | 5 | 4 |
| Entries with writing in at least half of the available preceding intervals, minimum two | 8 | 2 |
| Positive signed spot change at the close 15 minutes after dispatch | 21 / 31 | 24 / 36 |
| Observed entry/terminal premium reference pairs | 24 | 28 |
| Sum of observed premium reference points | 187.45 | 190.55 |
| Median sampled post-T1 peak-to-terminal bid giveback | 0.00 | 7.80 |
| T2 extensions | 1 | 0 |
| Open positions at end of last available frame | 3 | 2 |
| Duplicate entry events or overlapping positions | 0 | 0 |

The signed spot comparison is a fixed-horizon diagnostic measured from the executable entry spot. It includes trades that exited before 15 minutes. The premium reference sum uses the observed entry ask and terminal bid, with the observed half at T1 where applicable. It omits exits without a terminal bid, fees, fill slippage and unobserved excursions. The two reference sums use different subsets and do not establish a strategy-level performance improvement. Policy stop levels are triggers and can be passed between recorded samples. Archive trades and option candles do not establish a continuous executable path or stop/target sequencing between observations. All research sessions are development data. [Scan ledger](scans.csv) · [Event ledger](events.csv) · [Machine-readable summary](summary.json)

## Chronological review

| Dec | Observed result |
|---|---|
| 3 | The recovered one-minute tape moved from 25,811.70 at 09:18 to 25,526.35 at 12:15 and rebounded to 25,618.70 by 13:45. The candidate recorded three protected reversals against six in v5.1. It retained the bearish swing through the 11:03 counter-move and turned bullish at 13:09. Spot fallback made no option entry. |
| 4 | The archived price fell to a 25,581.35 close at 09:18 and recovered to 25,766.95 at 10:45. Both engines recognized the 10:39 protected reversal. Both still changed direction several times during the afternoon whipsaw. No verified opening OI map was used. |
| 11 | The first closed interval ended at 25,589.60 and the archived high reached 25,950.35 at 14:18. The coarse diagnostic saw a substantial bullish leg and a late-morning pullback. Its bearish and recovery transitions moved from 10:27 and 11:45 to 10:30 and 11:48. There is no minute-resolution early-entry claim. |
| 15 | Native three-minute highs showed early whipsaw up to 26,050.20, then a low of 25,815.25 by 09:57 and afternoon balance. The candidate flagged 85 of 119 diagnostic intervals as sideways. Legacy OI summaries are available and the missing comparable quote sequence limits any option-writing or target claim for this expiry session. |
| 17 | Morning recovery appeared in the structure before the 11:54 CE. Several earlier decisions lacked a usable refresh. The CE reached T1 on a sampled bid at 12:51. Two later entries exited before T1 and one remained open when the archive ended. |
| 18 | The early PE was a false start relative to the 25,550 defence. The candidate missed the earlier v5.1 CE at 09:45, entered CE at 10:09 and 10:45 and recorded no T1. The price series moved toward 25,700 and 25,800 with a midday pause. This session remains an entry-timing regression. |
| 21 | The candidate retained the 10:00 bearish defence trade from the rejection lane and its recorded T1. It processed the excursion to the 25,550 support lane and reversals in both directions. Five entries versus four yielded the same two T1 events. The 13:24 PE made T1, then stopped. |
| 22 | Both versions selected 25,600 PE at 09:21 for the opening breakdown. A sampled terminal option bid was unavailable. The candidate saw a defended boundary during the 13:15–13:18 recovery but judged the release unconfirmed, and neither version selected the owner’s requested CE. |
| 23 | The candidate took an unsuccessful 09:33 PE and then a 10:09 PE that made T1. It lost the baseline’s successful 09:54 PE timing and missed the 12:18 and 13:39 CE releases. The 14:15 CE made T1 and later stopped. This was the largest target-conversion regression. |
| 24 | The candidate withheld the first 09:21 release at opposing OI. It selected 25,500 PE at 09:48 and reached T1/T2. It recorded two further T2 events during the later downside path, alongside three exits before T1. |
| 28 | The 09:18 PE was blocked at opposing OI. The 09:57 PE was withheld in overlapping structure, but the 10:00 PE still failed before T1. The 11:30 CE was withheld in a contained pause. The 13:24 PE remained eligible and subsequently invalidated at 13:30. The 10:18 25,200 CE and 11:42 25,450 PE both made T1/T2. At 14:27 both CEs were eligible. The ranking chose 25,250 instead of the 25,200 historical anchor; its observed T1/T2 were 14:33 and 14:54. |
| 29 | Five entries and four T1 events. The 09:27 and 14:09 reactions were prepared first and entered only after the closed price structure and option response qualified. See the expiry-day chronology. |

[December 29 opportunity review](DECEMBER_29.md)

## Verification and reproduction

The 19 automated tests cover frozen-frame causality, duplicate dispatch, role transitions, map fallback, rolling identity and route invariants, writing and covering, theta and observed decay, stops, partial exits, timed trail evidence, T2 extension, legacy risk migration, the Upstox full-quote fallback and the live scan-to-durable-SMTP lifecycle with all external I/O patched. Compile, CLI version and workflow diff checks passed. The final test suite and paired replay ran on Python 3.11.18, matching the workflow’s Python minor version. The replay also verifies no duplicate event IDs or simultaneous model positions. Reproduction requires a checkout containing the referenced Git history and archived audits.

```sh
python tests/test_v52.py
python -m py_compile market_scanner.py tests/replay_v52.py tests/test_v52.py
python market_scanner.py --version
python tests/replay_v52.py --output /workspace/nifty-replay
```
