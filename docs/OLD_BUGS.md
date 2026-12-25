# Old bugs

Every bug found in ORBITAL so far, in plain words. All of them are fixed unless it says otherwise.
The newest (59–65) were found on 25 Dec 2026 by checking the code against the server's own logs.

**The five worth telling someone about:**

1. **The bot shut down on a normal trading day** (18, 22). Asking Dhan for "today only" returned nothing for all
   200 stocks, and the bot took that to mean a holiday. Every offline test passed; only a run against the real
   Dhan service found it.
2. **The backtest was peeking at the future** (A1–A6, six times). The worst one (A2) made the first
   model look far better than it was: test AUC 0.92 instead of 0.66 (`docs/LOOKAHEAD_CHECK.md`).
3. **The live bot never used the model** (1). It sent all 60–70 signals a day; the filter only existed in research.
4. **A wrong morning range, all day** (2). The bot started at 09:30 but the range finishes at 09:35.
5. **One bad message turned off every trial model for a day** (41). A start-up message tried to print an empty
   number, and the error handling dropped all of them.

## How to check one again

The last column says where to look:

- **core 02** means test 02 in `tests/test_core.py`. It runs every time.
- **old: `name`** means a test that was removed on 21 Dec 2026 to keep only the 15 that matter. All 218 are still
  in git history, at commit `160d8f8`:

```bash
git grep -n "name" 160d8f8 -- tests                      # find an old test
mkdir old_tests                                          # copy them all into their own folder
git archive 160d8f8 tests | tar -x --strip-components=1 -C old_tests
python -m pytest -q old_tests                            # run them on today's code (-k name for just one)
rm -r old_tests                                          # and remove them again
```

This never touches `tests/`, so it can't lose anything you've changed there.

Some older documents name a test file, such as `tests/test_variant_status.py`; those are at the same commit.

If one of these bugs ever comes back, fix it. Extend one of the 15 core tests only if the bug is in something
they are about: when to trade, the model's inputs, exits, what the live bot sends, or safety.

## A. Peeking at the future (research)

| # | What went wrong | Fix | Check |
|---|---|---|---|
| A1 | A candle's closing price was used at the time the candle *started*, 5 minutes too early | A signal is stamped when its candle ends | core 03 |
| A2 | The model's inputs included the candle that was still running at entry | Only candles before the entry | core 04 |
| A3 | "How many stocks are up" used end-of-day prices | Uses the last finished candle | core 04 |
| A4 | "Top 1% of scores" was worked out over the whole test period, including days that hadn't happened yet | A fixed threshold, set from earlier data | read `walk_forward.py` |
| A5 | How a trade ended sat in the same file as the model's inputs and could have been used as one | A fixed list of allowed inputs | core 06 |
| A6 (7) | The volatility input (ATR) included today's own high and low | Only days before today | core 04 |

## B. Other research mistakes

| # | What went wrong | Fix | Check |
|---|---|---|---|
| B1 | The first model predicted "price hits the midpoint target". It looked great (AUC 0.81) but had almost nothing to do with making money | The model now predicts whether the trade makes a profit | — |
| B2 | When one candle hit both the stop and the target, it was counted as a win | It counts as a loss | core 07 |
| B3 | Only today's Nifty 200 stocks were tested, which leaves out the ones that did badly and were dropped (survivorship bias) | The list is rebuilt for each period (about 83% match with the real one) | — |

## C. Wrong decisions by the live bot

| # | What went wrong | What it caused | Fix | Check |
|---|---|---|---|---|
| 1 | The live bot never used the model | 60–70 alerts a day | Every signal is scored; only GO is sent | core 11 |
| 2 | It started at 09:30, but the morning range ends at 09:35 | A wrong range all day | All 3 candles are required; first decision at 09:40 | core 02 |
| 3 | It used the price at that second; the backtest used candle closes | Live and backtest weren't the same system | Both run the same code on finished candles | core 10 |
| 4 | A candle that was still running could be used | Acting on a price that wasn't final | Unfinished candles are dropped | core 10 |
| 5 | Saved prices up to 5 days old counted as fresh | "Yesterday's close" could be the day before's | The saved data must be exactly up to date | old: `cache_tail_is_exact_but_head_tolerant` |
| 6 | "Yesterday" was found by row number, but Dhan's table never has today in it | Wrong previous day, every day | Found by date | core 05 |
| 8 | Volatility and yesterday's high/low were read from today's row, which doesn't exist live | The model got blanks live but real numbers in training | Same lookup by date in both | core 10 |
| 13 | The Nifty 200 list was 329 days old | Watched 13 removed stocks, missed 12 new ones | Fresh list, and a warning when it gets old | old: `live_universe_is_dealiased_and_warns_when_stale` |
| 14 | LTIM was renamed LTM | One stock was silently never checked | A list of renamed stocks | same as 13 |
| 24 | Practice runs wrote to the real log | Could stop a later real alert | Practice runs have their own log | — |
| 61 | A signal's age was counted from the start of the check, not from when it was sent; and the morning's loading only began at 09:40 | A slow check could send an old signal as new, and the first alerts came about 4 minutes late | Uses the real time; loading starts at 09:20 | core 11 |

## D. Surprises from Dhan (the price service)

| # | What went wrong | What it caused | Fix | Check |
|---|---|---|---|---|
| 18 | Asking for "today to today" returns nothing for the newest day | Zero prices for all 200 stocks | Ask for one extra day, then trim | old: `intraday_request_asks_past_the_end_and_trims` |
| 19 | The daily price arrives late, sometimes the next day | Yesterday's close was really two days old | Save the official prices ourselves after the close | old: `missing_daily_bar_uses_official_snapshot` |
| 20 | The last 5-minute price isn't the official close (RELIANCE: 1244.50 vs 1240.40) | Enough to flip a borderline signal | Only a last resort, with a warning | old: `missing_daily_bar_without_snapshot_falls_back_to_candles` |
| 21 | "No data" comes back as an error (HTTP 400, DH-907) | Every stock failed to load | Treated as "empty" | old: `no_data_answer_is_an_empty_frame_not_an_error` |
| 22 | When every stock failed to load, it looked like a holiday | The bot stopped on a trading day | Failures are counted, reported and retried | old: `zero_prepared_symbols_is_not_a_holiday` |
| 23 | Two kinds of time zone were mixed in one table | A crash, only with real data | One time zone | same as 19 |
| 27 | Two programs logging in to one account cancel each other's login | Either could stop working | ORBITAL only reads the shared login file and waits for a new one | old: `401_waits_for_a_new_token_and_retries_once` |
| 28 | The 5-requests-a-second limit is shared by both programs | Refused requests | Slower rate, and quiet around each new minute | — |
| 36 | An expired login comes back as "bad request" (HTTP 400, DH-906) | The bot wouldn't wait for a new login or raise an alert | Treated as an expired login | old: `token_rejection_in_any_form_waits_for_the_refresher` |
| 40 | At 15:40, about half the closing prices were still yesterday's | Wrong inputs on 1 and 6 Oct | Taken again at 08:50, plus a warning (this caused 60) | old: `a_snapshot_with_stale_closes_warns_and_a_later_one_replaces_it` |
| 44 | Since 3 Aug 2026, F&O stocks have no candles after 15:15 (NSE's closing auction) | Most last exits use the 15:10 candle, not 15:15 | **Not changed**, only written down: `docs/EXIT_CANDLE.md` | core 09 for the rule itself |
| 58 | Research marked "offline" could still ask Dhan for NIFTY prices if the saved file was missing or too short | Could use up the shared request limit, or crash without a login | It stops with an error instead | — |
| 59 | Dhan leaves out the end date when you ask for daily prices. We asked "up to yesterday" and got the day before | Bug 19 was really this: yesterday's official close was never there, except after a day off | Ask for one extra day, then trim | core 05 |
| 60 | At 08:50 Dhan sent no usable prices, and the bot replaced the closes saved the evening before with nothing | With 59, about 95% of stocks had a slightly wrong "yesterday's close" on most days from 8 Oct to 24 Dec 2026. Replayed with the right ones, 15 of 60 GO alerts shouldn't have been sent and 11 were missed | An empty answer never replaces saved prices, and a saved close that isn't final is ignored | core 05 |
| 62 | If every price request failed at 09:50, it looked like a holiday (like 22, in a second place) | The bot would have stopped for the day without saying so. It never happened live | Failures are counted; it warns and keeps trying | — |

## E. Tracking and comparing models

| # | What went wrong | What it caused | Fix | Check |
|---|---|---|---|---|
| 30 | Only GO trades had results | No way to tell whether skipping was right | Every signal is followed to its end | old: `every_signal_records_versions_scores_and_features_at_signal_time` |
| 31 | A result could be saved before the trade had ended | The model would learn from wrong answers | Saved once, only after the last candle ends | core 13 |
| 32 | The 15:15 candle ends after the bot's last check | Trades left without a result | A closing check from 15:20 to 15:40 | old: `open_position_is_closed_at_its_last_candle_after_the_close` |
| 33 | Swapping in a new model would have ended v2's long test | No fair comparison | v2 is frozen and scores every signal forever | same as 30 |
| 34 | Saving the training data with fewer decimals changed the model | Couldn't rebuild the exact same v2 | Saved at full precision | old: `the_recipe_on_the_history_table_reproduces_v2` |
| 35 | The same training gives a slightly different model on another kind of processor | About 1% of decisions differ | Each model notes where it was trained | same as 34 |
| 37 | One month has too few GO trades to compare models | No decision was ever made | Adds months until both have 30 trades | old: `months_are_pooled_until_both_models_have_30_go_trades` |
| 38 | Adding months could reach days the model had trained on | An unfair advantage | Stops where its training ended | old: `pooling_never_reaches_into_the_champions_training` |
| 39 | The "inputs have changed" alarm fired for 20 of 28 inputs in one day | Useless alarms | Compared with how much a normal day varies | old: `a_day_level_feature_is_not_flagged_for_being_constant_within_days` |
| 41 | On 8 Oct a start-up message crashed on an empty number | No trial model was logged that day (the day is left out of the results) | One failure can't affect the others, and `integrity.py` checks every day at 15:55 | old: `the_session_loads_every_shadow_variant` |
| 42 | Trial models were compared with the live one on days they hadn't logged | An unfair comparison | Same days only | old: `the_champion_is_compared_only_on_sessions_the_variant_logged` |

## F. Telegram, website and setup

| # | What went wrong | What it caused | Fix | Check |
|---|---|---|---|---|
| 9 | On GitHub, each 5-minute run cancelled the one before | Runs were cut off | The bot moved to its own server | — |
| 10 | No Telegram details on GitHub | Alerts could never be sent | Can be read from settings | old: `telegram_credentials_from_environment` |
| 11 | Telegram refused any message with an `&`, such as M&M | Missing alerts | Plain text messages | old: `notifier_uses_ist_and_escapes_nothing` |
| 12 | "Today" came from the server's clock | The date changed at 05:30 Indian time | Indian time everywhere | same as 11 |
| 15 | Lot size was always blank | Incomplete alerts | Read from `Lot_size.csv` | — |
| 16 | The green "LIVE" light was always on | Looked fine when the bot was off | Shows the real state | — |
| 43 | The scorecard crashed when a trial model had signals but no results yet | Page wouldn't open | Fixed the page | — |
| 45 | Every restart logged you out of the website | Annoying | Logins last 30 days | old: `session_key_survives_a_restart_but_not_a_password_change` |
| 46 | On phones, every row's details showed at once | Messy page | Closed until tapped | — |
| 47 | "Bot hasn't logged a cycle" showed when the bot was fine | A false alarm on every day checked | Watches the file that changes every cycle | old: `a_quiet_spell_is_not_reported_as_a_dead_bot` |
| 48 | The 30-second refresh kicked you out of the search box, and the times at the top never changed | Hard to use | Only what changed is replaced | old: `refreshes_carry_the_top_bar` |
| 49 | The website kept describing v2 after a newer model took over | Wrong threshold shown (0.644, not 0.648) | Reads the model that is really deciding | old: `the_site_describes_the_deciding_model_not_always_v2` |

| 63 | If Telegram couldn't be reached, the bot crashed before saving the signal | The alert and its data would have been lost. It never happened live | The data is saved first, and a failed message is retried and then logged | core 12 |
| 64 | A trading day when the bot never ran was reported as fine, and a server restart in the middle of a day left it off | Nobody would have been told | The 15:55 check warns, and the bot starts again after a restart | — |
| 65 | Opening the scorecard loaded a whole model and re-read every log, each time | One visit took 16 seconds and all the website's memory | Worked out once and kept until the data changes; the bot goes first when the server is busy | — |

## G. Security

| # | What went wrong | Fix | Check |
|---|---|---|---|
| 17 | The website ran in debug mode, which can let a visitor run code | Off by default | — |
| 25 | A Telegram token was uploaded to this public repo in 2025 | Token replaced, history cleaned, and every push is scanned | — |
| 26 | "Signals only" was a promise, not a rule in the code | Only price addresses are allowed | core 14 |
| 29 | GitHub kept trade logs where anyone could download them | GitHub now only runs the tests | — |
| 50 | A stranger's wrong passwords could lock you out too | The lock is per visitor | — |
| 51 | Logging out didn't end a copied login | It's cancelled on the server as well | — |
| 52 | One huge upload could crash the website | Size limit | — |
| 53 | Strange characters in a login cookie caused an error page | Handled as a wrong login | — |
| 54 | A trick link could send you to another site after logging in | Stricter check | old: `form_fallback_and_no_open_redirect` |
| 55 | A disguised address (`/charts/%2e%2e/orders`) got past the no-orders check | Decoded before checking; redirects are never followed | core 14 |
| 56 | A Telegram error could write the bot's token into the log | Removed from the message | — |
| 57 | The test for forged logins never sent its forged cookie, so it couldn't fail (the login itself was fine) | It's sent now | core 15 |

What the bot does in unusual situations (holidays, restarts, halted stocks), and what it still can't do, is in
[`LIVE_EDGE_CASES.md`](LIVE_EDGE_CASES.md).
