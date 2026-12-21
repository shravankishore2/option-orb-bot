# Alert gates: results

Protocol: `docs/GATES_PROTOCOL.md`, SHA-256 `d8add8414e176c91e083a16cb478d1751ad908be49a82d8d0c415cd93acacbe9`. Reproduce with `research/gates/` (see the top of `gates_research.py`).

Alerts: 105,447; minus 4,475 on days with mismatched price scales, minus 3,792 from 15:00 on. **History 93,086** (2021-06-01 to 2026-09-22, 1,307 sessions), **recent 4,094** (2026-09-23 to 2026-12-17, 53 sessions).

<!-- summary:start -->
## Summary

**None of the 11 tests passed, so no gate becomes a live shadow variant.** Run on 2026-12-19.

- **The gates don't separate good alerts from bad ones.** In history every effect lies between −0.034% and
  +0.024% per trade, and every interval includes zero. All gates together (H) keep 52% of alerts and earn
  +0.015% after 0.05% cost, against +0.013% for taking every alert.
- **No variant is profitable after 0.10% cost in history.** The best are −0.035%, against −0.037% for every alert.
- **Waiting costs money.** Over all 13,558 alerts where the MACDs disagreed, waiting earned 0.027% less per alert
  than entering at once (95% interval −0.047% to −0.008%). Confirmed holds average −0.017% after 0.05%: by the
  time the second MACD agrees, part of the move is gone.
- **Recent sessions look better, but that isn't evidence enough.** H beats the rejected alerts by +0.075% over 53
  sessions, with a plain 95% interval just above zero. The same effect is +0.004% over 1,307 sessions and
  positive in 3 of 6 years, and these intervals aren't adjusted for looking at 11 tests.
- **On the model's GO trades, the full set of gates did worse in history:** 468 kept trades averaged +0.070%
  after 0.05%, and the 757 rejected ones +0.252%. Not a verdict (small sample, 95% interval).

Checks: recomputed P&L equals the published label for all 101,231 historical alerts and 99.57% of the recent
ones; the four gates match an independent recomputation that sees only data up to the alert, on 500 of 500
sampled alerts; a planted edge of +0.05% per trade on H is detected, one of +0.03% isn't. So a real effect
smaller than about 0.04% could be missed, but it would be too small to cover a 0.10% cost.
<!-- summary:end -->

## The 11 tests

Effect = mean profit per trade, kept minus rejected (the hold: against zero). History uses the 99.55% interval.

| Test | Effect, history | 99.55% interval | Years positive | Effect, recent | 95% interval, recent | Works? |
|---|---|---|---|---|---|---|
| A: previous day only | −0.016% | [−0.063%, +0.036%] | 1 of 6 | +0.076% | [+0.002%, +0.154%] | no |
| B: EMA 21 only | +0.008% | [−0.034%, +0.051%] | 3 of 6 | +0.072% | [−0.021%, +0.159%] | no |
| C: previous day + EMA 21 | +0.005% | [−0.035%, +0.044%] | 3 of 6 | +0.092% | [+0.012%, +0.168%] | no |
| D: MACD 15-min only | +0.009% | [−0.053%, +0.073%] | 3 of 6 | +0.083% | [−0.053%, +0.209%] | no |
| E: MACD 5-min only | −0.034% | [−0.079%, +0.013%] | 2 of 6 | −0.023% | [−0.153%, +0.097%] | no |
| F: both MACDs, else drop | −0.010% | [−0.055%, +0.034%] | 2 of 6 | +0.018% | [−0.076%, +0.105%] | no |
| H: all gates, else drop | +0.004% | [−0.031%, +0.040%] | 3 of 6 | +0.075% | [+0.004%, +0.144%] | no |
| Previous day's place in H | +0.004% | [−0.052%, +0.059%] | 3 of 6 | +0.124% | [+0.013%, +0.240%] | no |
| EMA 21's place in H | +0.024% | [−0.023%, +0.073%] | 5 of 6 | +0.074% | [−0.035%, +0.182%] | no |
| MACD's place in H | −0.002% | [−0.055%, +0.055%] | 2 of 6 | +0.013% | [−0.097%, +0.113%] | no |
| The hold: confirmed holds after 0.05% | −0.017% | [−0.068%, +0.035%] | 1 of 6 | +0.042% | [−0.084%, +0.169%] | no |

### Effect by year

| Test | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|---|---|
| A: previous day only | −0.002% | −0.048% | −0.021% | −0.002% | +0.011% | −0.019% |
| B: EMA 21 only | +0.061% | −0.002% | −0.005% | +0.024% | −0.040% | +0.040% |
| C: previous day + EMA 21 | +0.052% | −0.007% | −0.004% | +0.019% | −0.021% | +0.018% |
| D: MACD 15-min only | −0.021% | −0.003% | +0.022% | +0.014% | +0.100% | −0.086% |
| E: MACD 5-min only | −0.082% | −0.060% | −0.050% | +0.039% | −0.084% | +0.019% |
| F: both MACDs, else drop | −0.047% | −0.032% | −0.016% | +0.033% | +0.005% | −0.024% |
| H: all gates, else drop | +0.032% | −0.025% | −0.010% | +0.042% | −0.014% | +0.013% |
| Previous day's place in H | +0.040% | −0.031% | −0.006% | +0.042% | +0.015% | −0.019% |
| EMA 21's place in H | +0.078% | +0.025% | +0.008% | +0.045% | −0.031% | +0.050% |
| MACD's place in H | −0.030% | −0.056% | −0.021% | +0.084% | +0.006% | −0.003% |
| The hold: confirmed holds after 0.05% | −0.042% | +0.032% | −0.019% | −0.031% | −0.050% | −0.008% |

## What each variant earns: history

| Variant | Trades | /day | Mean, no costs | after 0.05% | after 0.10% | Hit rate | vs random picks, same days | Alerts kept | Biggest winners kept |
|---|---|---|---|---|---|---|---|---|---|
| Every alert | 93,086 | 71.2 | +0.063% | +0.013% | −0.037% | 42.5% | +0.000% | 100% | 100% |
| A: previous day only | 76,769 | 58.7 | +0.060% | +0.010% | −0.040% | 42.3% | −0.006% | 82% | 81% |
| B: EMA 21 only | 66,987 | 51.3 | +0.065% | +0.015% | −0.035% | 42.5% | −0.002% | 72% | 76% |
| C: previous day + EMA 21 | 57,799 | 44.2 | +0.065% | +0.015% | −0.035% | 42.4% | −0.004% | 62% | 66% |
| D: MACD 15-min only | 86,144 | 65.9 | +0.064% | +0.014% | −0.036% | 42.5% | −0.000% | 93% | 90% |
| E: MACD 5-min only | 85,678 | 65.6 | +0.061% | +0.011% | −0.039% | 42.2% | −0.002% | 92% | 97% |
| F: both MACDs, else drop | 79,132 | 60.5 | +0.062% | +0.012% | −0.038% | 42.2% | −0.003% | 85% | 87% |
| G: both MACDs, with the hold | 85,718 | 65.6 | +0.059% | +0.009% | −0.041% | 42.2% | −0.005% | 92% | 92% |
| H: all gates, else drop | 48,236 | 36.9 | +0.065% | +0.015% | −0.035% | 42.0% | −0.007% | 52% | 57% |
| I: all gates, with the hold | 52,588 | 40.2 | +0.061% | +0.011% | −0.039% | 42.0% | −0.010% | 56% | 61% |

## What each variant earns: recent

| Variant | Trades | /day | Mean, no costs | after 0.05% | after 0.10% | Hit rate | vs random picks, same days | Alerts kept | Biggest winners kept |
|---|---|---|---|---|---|---|---|---|---|
| Every alert | 4,094 | 77.2 | +0.085% | +0.035% | −0.015% | 43.7% | +0.000% | 100% | 100% |
| A: previous day only | 3,367 | 63.5 | +0.099% | +0.049% | −0.001% | 44.4% | +0.007% | 82% | 95% |
| B: EMA 21 only | 2,978 | 56.2 | +0.105% | +0.055% | +0.005% | 44.4% | +0.005% | 73% | 76% |
| C: previous day + EMA 21 | 2,592 | 48.9 | +0.119% | +0.069% | +0.019% | 45.0% | +0.015% | 63% | 76% |
| D: MACD 15-min only | 3,814 | 72.0 | +0.091% | +0.041% | −0.009% | 43.9% | +0.004% | 93% | 98% |
| E: MACD 5-min only | 3,675 | 69.3 | +0.083% | +0.033% | −0.017% | 43.4% | +0.002% | 90% | 98% |
| F: both MACDs, else drop | 3,412 | 64.4 | +0.088% | +0.038% | −0.012% | 43.6% | +0.006% | 83% | 95% |
| G: both MACDs, with the hold | 3,720 | 70.2 | +0.088% | +0.038% | −0.012% | 43.7% | +0.004% | 91% | 98% |
| H: all gates, else drop | 2,117 | 39.9 | +0.121% | +0.071% | +0.021% | 44.9% | +0.018% | 52% | 73% |
| I: all gates, with the hold | 2,320 | 43.8 | +0.120% | +0.070% | +0.020% | 45.0% | +0.016% | 57% | 73% |

## When the MACDs disagree: wait, enter at once, or drop

Per disagreeing alert, after 0.05% on the trades actually made. A cancelled hold earns zero.

| Period | Alerts | n | Confirmed | Enter at once | Wait | Wait minus at once [95%] | Confirmed only: at the confirmation price | Confirmed only: had you entered at once |
|---|---|---|---|---|---|---|---|---|
| History | all disagreements | 13,558 | 6,586 (49%) | +0.019% | −0.008% | −0.027% [−0.047%, −0.008%] | −0.017% | +0.100% |
| History | 15-min for, 5-min against | 7,012 | 3,024 (43%) | +0.039% | +0.006% | −0.033% [−0.055%, −0.011%] | +0.014% | +0.174% |
| History | 5-min for, 15-min against | 6,546 | 3,562 (54%) | −0.003% | −0.023% | −0.020% [−0.051%, +0.010%] | −0.043% | +0.038% |
| Recent | all disagreements | 665 | 308 (46%) | +0.023% | +0.020% | −0.004% [−0.066%, +0.056%] | +0.042% | +0.129% |
| Recent | 15-min for, 5-min against | 402 | 165 (41%) | +0.063% | +0.031% | −0.032% [−0.113%, +0.047%] | +0.075% | +0.207% |
| Recent | 5-min for, 15-min against | 263 | 143 (54%) | −0.037% | +0.003% | +0.040% [−0.049%, +0.122%] | +0.005% | +0.038% |

## The same gates on the model's GO trades (before 15:00)

Kept minus rejected, 95% intervals. Not a verdict.

| Period | Gate | Kept | Rejected | Kept, after 0.05% | Rejected, after 0.05% | Difference [95%] |
|---|---|---|---|---|---|---|
| History | A: previous day only | 987 | 238 | +0.206% | +0.082% | +0.125% [−0.125%, +0.417%] |
| History | B: EMA 21 only | 869 | 356 | +0.108% | +0.363% | −0.255% [−0.605%, +0.032%] |
| History | C: previous day + EMA 21 | 754 | 471 | +0.121% | +0.281% | −0.160% [−0.417%, +0.075%] |
| History | D: MACD 15-min only | 997 | 228 | +0.170% | +0.236% | −0.067% [−0.373%, +0.285%] |
| History | E: MACD 5-min only | 1023 | 202 | +0.171% | +0.240% | −0.070% [−0.312%, +0.218%] |
| History | F: both MACDs, else drop | 829 | 396 | +0.154% | +0.241% | −0.086% [−0.379%, +0.260%] |
| History | H: all gates, else drop | 468 | 757 | +0.070% | +0.252% | −0.182% [−0.354%, −0.010%] |
| Recent | A: previous day only | 31 | 2 | — | — | too few |
| Recent | B: EMA 21 only | 26 | 7 | +0.342% | +0.466% | −0.124% [−1.345%, +0.815%] |
| Recent | C: previous day + EMA 21 | 25 | 8 | +0.381% | +0.328% | +0.052% [−1.050%, +0.929%] |
| Recent | D: MACD 15-min only | 29 | 4 | — | — | too few |
| Recent | E: MACD 5-min only | 31 | 2 | — | — | too few |
| Recent | F: both MACDs, else drop | 27 | 6 | +0.542% | −0.416% | +0.958% [+0.022%, +1.854%] |
| Recent | H: all gates, else drop | 20 | 13 | +0.606% | +0.002% | +0.604% [−0.543%, +1.614%] |
