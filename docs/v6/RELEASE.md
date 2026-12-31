# NIFTY scanner v6.0.0

## Release verdict

**Complete production candidate. Hold live promotion.** The Python 3.11 scanner, workflow, and same-session migration passed the automated suite. The recorded December 31 failure is materially improved, and matched entries with complete observed exits gained more sampled premium points. Across all ten development sessions, v6 captured fewer successful opportunities, generated one additional entry with a prior persistent-writing pattern, and produced a smaller total over the recorded exit samples. This is insufficient evidence to replace v5.3.0 in live use. The candidate has not been published or dispatched.

## Decision-engine changes

| v5.3 failure mode | v6 implementation |
| --- | --- |
| A local break could overrule an established wall or a wick could be treated as a reversal. | A persistent level ledger combines the verified pre-open and prior-session map, S1/S2/R1/R2, previous high/low/close, current concentration, and completed price reactions. Approaches, tests, defences, weakening, provisional breaks, failures, acceptance, role changes, and held retests are tied to the level. Tolerances adapt to completed candle ranges and strike spacing. |
| Entry, local corridor, reversal handoff, and quote checks could each reach a different verdict. | A single market-state observation derives the protected side and the five regimes. The same state owns opportunities, trade evaluation, route objectives, and management. A sideways regime with a protected side can still have a valid boundary reaction, with causal price and OI evidence. |
| The previous setup could be discarded on mixed OI and reconstructed after the price had travelled. | A lifecycle carries a watched level, original anchor, trigger, strike family, barrier, and comparable participation history forward. A separately defended retest or accepted structure can update the trigger. A temporary mixed interval does not erase the watch. Gaps, expiry changes, structural breaks and a spent route can retire it. |
| An ATM move or completion alone could open multiple trades in the same corridor. | One position owns the active opportunity. The two bounded directional watches can coexist. A subsequent entry needs a distinct accepted level or newly evidenced defence. An accepted break of the previous destination with advancing migration can establish a new continuation. |
| Distant concentrations could dominate targets or local estimated premium changes could dominate selection. | Both anchored CE or PE contracts are evaluated using comparable 3/6/9/15-minute participation, deterioration and recovery, freshness, executable spread, expiry-sensitive premium response and route-based reward-to-risk. Targets use reachable levels and observed swing checkpoints. The first intact opposing barrier bounds the objective unless price and participation establish a viable path through it. |

The risk policy remains a 12-point initial premium stop, a 50% scale-out after an observed T1 bid, and a non-loosening 15- or 20-point trailing stop on the remaining half. Only confirmed executable bids update the premium high-water mark or achieve a premium target. A structural invalidation can exit independently. T2 extension requires new structure and premium evidence and can occur at most once per OI observation. An observed bid at the committed T2 takes precedence. The extension path passed automated tests. The candidate replay recorded zero extensions.

The workflow changes only the scanner version guard. The scanner keeps its Upstox and Full Market Quotes integration, Cloudflare/GitHub cadence, cutoff, reconciliation operations, email formats, notification IDs, and durable outbox. A same-session migration from schema 6 to schema 7 keeps the held contract, risk and delivery state, opening map, level ledger, and compatible captures. It clears derived v5.3 corridor and setup fields so v6 can rebuild them. Migration is automatic in the scanner. The package contains no live state, credentials or change to workflow settings. Held-contract monitoring can use available validated quotes through a chain gap.

## December 31 actual-audit regression

The v5.3 replay reproduces all 13 archived live event records in order using slot, event type, strike, leg, entry ask, and observed exit bid. The 09:15–12:24 tape has 189 completed one-minute candles. The low was 25,045.10 and the lowest close was 25,055.55. Zero candles closed below 25,050 in that interval.

| IST slot | Recorded failure or new observation | v6 decision |
| --- | --- | --- |
| 09:21 | v5.3 opened 25,000 CE from an opening impulse. | Opening range unresolved. No entry. |
| 10:33 | v5.3 opened 25,150 PE on an interior move. | Repeatedly defended 25,050 support was 18.80 spot points from the refreshed quote. No entry. |
| 12:24 | v5.3 opened another 25,150 PE just above the same support. | The PE lacked range-edge participation. The CE support reaction was watched. |
| 12:33 | Eight defences. Call OI decreased 158,015 and Put OI increased 120,835 across the CE path. | Prepared CE anchored at 25,050, trigger 25,070.70, candidates 25,000 and 24,950 CE. |
| 12:36 | Mixed immediate OI. The archived v5.3 PE stopped here. | Retained the same prepared CE, level, trigger and family. Closed price 25,069.55. |
| 12:39 | Initial spot quote 25,073.35. Call OI fell 92,170 and Put OI rose 217,555. | The completed candle closed 25,066.65. Waited for acceptance at the original trigger. |
| 12:42 | Completed close 25,073.85, refreshed spot 25,075.35 and sustained bullish participation. | First qualified scan. Selected 25,000 CE at 209.05 with a 197.05 initial stop. |
| 12:45 / 12:57 | Separate bid observations at each exit. | Spot objectives 25,100 / 25,150. Estimated premiums 222.80 / 253.60. Sampled bids 232.85 / 257.70. Weighted reference gain 36.225 points. |
| 13:03 | Newly accepted 25,150 resistance flip with advancing OI across 25,200–25,300. | Independent 25,100 CE continuation at 230.00. T1 bid 274.35, remaining-half stop bid 254.70, weighted reference gain 34.525 points. |
| 13:36 / 14:54 | v5.3 opened two unsuccessful 25,100 CE re-entries. | Neither slot produced a fresh, confirmed CE. |

The old `NO_LOCAL_TRIGGER` and `COUNTERMOVE_INSIDE_RETAINED_CORRIDOR` outcomes are replaced by an original trigger that can be prepared during rotation. The lifecycle evaluates remaining room and opposition before entry, replacing the interaction of `REACTION_TOO_LATE`, `INTACT_NEAR_WALL` and `CONTAINED_PAUSE`. A refreshed quote reclaiming the trigger still invalidates entry at that scan, and a quote beyond a repeatedly defended barrier cannot by itself establish acceptance. These safeguards replace `FAILED_BREAK_ON_QUOTE` within a single opportunity.

The v6 replay still opened a losing 25,150 PE at 12:09. Its 156.10 ask and later 142.45 exit bid imply −13.65 points. Overall, v5.3 had six entries, five pre-T1 exits and one T1/T2 trade. v6 had three entries, one pre-T1 exit, two T1 outcomes and one T2 outcome. The comparable archived inputs produced −23.70 points over five measured v5.3 exits and +57.10 over three v6 exits. The v5.3 13:00 CE at 236.55 captured +70.65 on its own. The earlier v6 CE took different targets, and its result should be assessed alongside its subsequent independent continuation.

## Other representative sessions

| Date | Verified comparison and remaining differences |
| --- | --- |
| Dec 11 | Native three-minute spot closes advanced from 25,589.60 to 25,905.95 through pullbacks. The candidate's structure-only reconstruction marked 27 bullish and 92 sideways observations. The 119 native observations lack comparable option-chain and refresh coverage. There are no executable CE results for either version. |
| Dec 18 | The 25,550 support watch was prepared by 09:42. At 09:48 the completed close was 25,598.75, below the repeatedly defended 25,600 barrier despite a refreshed quote above it. v6 entered 25,500 CE at 09:51, one scan after v5.3, with spot objectives 25,679.65 and 25,700. Spot later reached the 25,700 area and rotated. Executable held quotes were insufficient to validate exits or a premium continuation toward 25,800. Neither version opened a midday entry in this replay. |
| Dec 21 | v6 retained the 10:00 rejection PE near the 25,650 resistance region after the 09:57 comparable-chain gap, with the same observed +7.30 points. It removed v5.3's premature 09:27 PE. Later trades included a losing 10:57 CE and a PE with no closing observation. |
| Dec 22 | Both selected 25,600 PE at 09:21 after the opening breakdown. At 13:15 the v6 CE watch lacked comparable participation. The earlier held PE still occupied the 13:18 scan; there was no validated premium exit for it. Both recorded session closure with an unknown bid. The subsequent spot support recovery near 25,250 does not establish a CE premium path. |
| Dec 23 | v6 blocked the 09:33 premature PE and selected the 09:54 25,500 PE at 160.50, with observed T1/T2 bids 178.45/194.15. It recovered the 10:33 25,250 CE. At 11:45 the candle approached defended 25,400 and the refreshed quote retreated, blocking the CE. A later 11:51 CE in the same range still entered and contributed only +0.225 points. At 12:18 the 25,350 support watch had one bullish interval and its close was below the prepared 25,359.45 trigger. At 12:21 the route had just 16.15 spot points before three-time-defended 25,400 and no forward OI migration. At 12:30 the 25,400 release qualified structurally but the re-entry rule held it inside the preceding route given the lack of migration. These were missed premium opportunities against v5.3. The 13:39 25,300 CE improved its observed reference gain from +11.575 to +27.30 with the same entry. At 14:15 v6 was closing that trade; v5.3's separate 25,350 CE yielded +28.125 with its original 25500/25550 spot objectives and 254.35/290.90 estimated premiums. |
| Dec 24 | v6 waited until 09:48 for an accepted bearish release versus v5.3 at 09:45, a materially higher 172.00 entry versus 162.25. It reached both premium targets. The 11:15 CE captured T1 and then lost 1.875 weighted points; the 12:45 CE reached both targets. The 13:33 continuation below 25,300 was selected, but its runner never activated before the stop. |
| Dec 28 | The candidate suppressed 10:00 and 13:24 and opened no trade at 14:57. Repeated role changes delayed the opening CE from 10:15 to 10:18 and the PE from 11:42 to 11:45. The PE reached both objectives, with +50.975 sampled points. The earlier 12:54 CE was suppressed on unstable role structure. The afternoon CE was later and T1 is observed, with an unknown closing bid. |
| Dec 29 | v6 withheld the 09:18 early PE and preserved the 09:33 CE. The 10:15 25,400 PE exactly matched the prior 65.70 ask, 112.80 T1 bid, 123.00 trailing exit and +52.20 weighted points. The 12:09 PE remained valid but v6 projected a further route and ended at +21.525 versus +28.125 sampled points. The 13:03 move did not meet independence criteria. A 13:57 CE did qualify on bullish migration and failed at −14.70, so midday suppression remains incomplete. The later 14:18 25,300 PE selected at the same 115.95 ask gained +21.80 with the nearer 25,163.55 structural destination. The entry cutoff remains intact. |
| Dec 30 | 25,500 resistance rejection was prepared at 09:48. The 10:00 refresh temporarily reclaimed the trigger. At 10:03 it selected 25,550 PE at 169.60, as in v5.3, and observed T1/T2 bids of 192.50/234.20. The 12:12 continuation also reached both premium targets. v6 omitted the successful v5.3 11:03 continuation and produced losses in its early CE and later PE. |

## Aggregate and matched outcome comparison

| Observed diagnostic | v5.3.0 | v6.0.0 |
| --- | ---: | ---: |
| Chronological scan inputs per engine | 1,200 | 1,200 |
| Entries | 36 | 28 |
| First premium objective | 23 | 19 |
| Second premium objective | 14 | 10 |
| Exits before T1 | 12 | 7 |
| Entries without a recorded final exit event | 1 | 2 |
| Signed spot move positive 15 minutes after entry | 28 / 36 | 23 / 28 |
| Entries classified sideways by their own engine | 19 | 15 |
| Entries with a prior persistent-writing pattern | 3 | 4 |
| Complete observed entry/exit premium records | 31 | 24 |
| Total weighted reference points over those samples | +526.925 | +425.350 |
| Matched entry sample with complete reference results | 10 | 10 |
| Weighted points on that matched subset | +262.475 | +286.725 |

A matched record uses the same date, scan slot, expiry input, option strike, side and observed ask. Eleven entries match and ten have complete observed premium results under both engines. The paired gain is +24.250 points. Each engine managed its own routes and exits, so this subset measures their combined target and management choices. Aggregate points also reflect selection, opportunity count and quote coverage differences. The 15-minute signed move is an offline directional diagnostic. Sideways counters use each engine's own labels and are not independently adjudicated false-entry counts. Prior writing records the historical OI pattern before the latest interval, including cases where recovery qualified under the rolling policy.

Of 1,200 dispatch observations, 1,069 had at least three one-minute bars, 119 had native three-minute structure, 1,028 contained an option-chain payload, 966 had refresh payloads, and 247 included a recorded position tape. The payload counters establish presence only. A quote for an alternate candidate can be absent even when a replay scan recorded the original held strike. All replay entry decisions used only observations available by that scan. No return, actual fill, exact stop fill or intrainterval sequence can be established by these archived samples. Observed giveback is the sampled post-T1 executable peak less the observed final bid. A gap may produce giveback greater than the trailing distance. The development sessions provide regression evidence and do not independently establish predictive effectiveness.

## Alert latency

The December 31 audit has SMTP acceptance for all 13 recorded v5.3 alerts. At 13:06 and 13:09, the target observations reached detection in 0.743 s and 0.620 s respectively. Detection to SMTP acceptance took 5.095 s and 5.143 s. Each target-triggering bid was timestamped about 49 s after the nominal three-minute slot. The 15:00 structural exit was detected 51.200 s after its completed price observation and accepted by SMTP 5.586 s later. The archive cannot establish when an unseen bid first crossed a target, separate quote availability from cadence between scans, or establish delivery to the recipient's inbox. These timings describe the production audit of v5.3. The candidate's notification integration was exercised with a mocked provider and SMTP path.

## Reproduction and contents

Use a checkout containing the revisions in `sources.json`. The older archives are pinned by `tests/replay_v52.py`. December 30 and 31 use the live audit revision in `sources.json`. The ZIP includes the candidate, version-matched workflow, reproducible tests, and derived evidence. The existing repository supplies the raw archives.

```bash
python3.11 market_scanner.py --version
python3.11 -m unittest discover -s tests -v
python3.11 tests/replay_v6.py --output docs/v6
```

- `metrics.csv` reports coverage, outcomes, and diagnostics by session.
- `scans.csv` records the decision and market context for every slot in both engines.
- `events.csv` records every entry, objective or exit with strike, timestamps, executable reference prices where available, initial stop, spot and premium targets, sampled giveback, and observation ambiguity.
- `matched_entries.csv` records same-entry comparisons and the measurable reference result for each side.
- `decision_evidence.jsonl` records completed candles, OI flows, opportunity assessments, strike windows, candidate quotes and management at selected slots.
- `dec31_notification_latency.csv` connects observed timestamps to the archived durable SMTP acceptance records.
- `tests.txt` contains the 39 passing tests, including the five regimes, level lifecycle, December 23/30/31 and expiry cases, route/expiry identity, fallback and stale data, risk management, restart, duplicate suppression, and notification generation through the CLI.
