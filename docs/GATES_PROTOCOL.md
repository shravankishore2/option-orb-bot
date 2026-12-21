# Alert gates: test protocol

Written on 2026-12-19, before any profit figure for these gates was computed. Only pass rates (how
often each gate fires) had been measured. The file's SHA-256 is printed at the top of
`docs/GATES_RESULTS.md`; it was not committed first, because nothing in this round is committed
until the owner asks. Changes made after the first results go under **Deviations**.

Source: the design document "ORBITAL: Alert Gates and Credibility Score" (18 December 2026).

## The question

Do the previous-day, EMA 21 and MACD gates pick better breakout alerts, and is it better to wait up
to 30 minutes when the two MACDs disagree, or to drop the alert?

## Alerts tested

- ORBITAL's normal alerts: the first BUY and the first SELL per stock per day.
- **All alerts, not only the model's GO picks.** GO alone gives about 0.4 gated trades a day.
- **Entries before 15:00 only**, on both sides of every comparison. The late cut has its own test
  (`docs/LATE_CUT_PROTOCOL.md`) and must not be mixed in here.
- **Not tested:** VWAP (it failed 5 of 97,186 alerts, so it can't change anything), the
  Credibility Score (its parts have no formulas), options.
- **Left out:** alerts on days when a stock's 5-minute prices are on a different scale from its
  daily prices (unadjusted splits, bonuses, demergers). A day counts if the last 5-minute close
  differs from the daily close by more than 2%, and the day before or after shows the same ratio
  within 1%. MACD is computed on rescaled candles, so a past split can't distort it.

| Period | Data | Role |
|---|---|---|
| History, 2021-06-01 to 2026-09-22 | `data/research/walkforward.csv` | Main test |
| Recent, 2026-09-23 to 2026-12-17 | the live bot's shadow log and candles | Check: same direction? |

The recent sessions had happened when the design was written, so they are unseen by this test but
not a true forward test.

## Gates, fixed now

Mirrored for SELL. A tie or missing data is a fail. Only completed candles are used.

- **PD:** alert price above the previous day's high.
- **EMA:** alert price above the 21-day EMA of daily closes, up to yesterday.
- **MACD15 / MACD5:** MACD(12, 26, 9) line above its signal line on the last completed 15-minute /
  5-minute candle, carried over from earlier days.
- **Hold:** when exactly one MACD agrees, recheck at each 5-minute close for 30 minutes. Confirm when
  both agree, every other gate in the variant still passes, the price is within half the opening
  range's width of the alert price, and it is before 15:00. Cancel if both turn against the trade or the price closes back inside the
  opening range. A confirmed hold enters at the **confirmation** price and time.

Profit is measured with the live exit rule (`exits.simulate`, exit_v1), from the entry price.

## Variants

| Variant | Takes the alert when |
|---|---|
| A | PD passes |
| B | EMA passes |
| C | PD and EMA pass |
| D | MACD15 agrees |
| E | MACD5 agrees |
| F | both MACDs agree, otherwise drop |
| G | F, plus confirmed holds |
| H | PD, EMA and both MACDs pass, otherwise drop |
| I | H, plus confirmed holds |

## Tests (11)

1. **Seven gate tests** (A, B, C, D, E, F, H): mean profit per trade of alerts that pass, minus alerts that fail.
2. **Three "does each gate earn its place in H" tests:** H's mean, minus the mean of alerts that fail
   only that gate (PD, EMA, or MACD).
3. **One hold test:** the mean of confirmed holds in G after 0.05% cost, against zero, which is what
   dropping them earns.

Intervals resample whole trading days (4,000 repetitions). With 11 tests, each uses a **99.55%**
interval (5% shared between 11), so one lucky result out of 11 doesn't count.

## Pass rule

A gate or the hold **works** only if all three are true:

1. the whole 99.55% interval in history is above zero;
2. the effect is positive in at least 4 of the 6 calendar years;
3. the effect is also positive in the recent period.

It is **worth trading** only if it works *and* the trades it keeps average more than zero after
**0.10%** round-trip cost, in both periods.

Anything that works becomes a candidate for a live shadow variant. Nothing here changes the live
model, its threshold or any running test.

## Also reported, never decisive

- Means after 0.05% and 0.10%, trades per day, hit rate.
- Passing trades against the same number of random picks from the same days.
- Share of the biggest winners (top 1% of all alerts) that each variant keeps, against the share of alerts it keeps.
- For alerts with a MACD disagreement: waiting against entering at once, with cancelled holds counted as zero.
- The same gates on the model's GO trades before 15:00, with 95% intervals. Too few trades for a verdict.

## Deviations

(none yet)
