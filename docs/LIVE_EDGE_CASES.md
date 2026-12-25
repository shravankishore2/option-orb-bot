# Live bot — unusual situations

What the bot does when something out of the ordinary happens. Bugs found and fixed are in
[`OLD_BUGS.md`](OLD_BUGS.md).

## Edge cases and how they're handled

| Situation | Handling |
|---|---|
| Weekend / outside 09:40–15:16 | Loop idles; `--once` exits immediately |
| Exchange holiday on a weekday | After 09:50, if every price request worked and no stock has printed a candle, the bot says so on Telegram and stops for the day |
| Every price request fails | One Telegram warning, then it keeps trying every 5 minutes. After 5 failures in a row it gives up on the rest until the next cycle |
| The bot never ran on a trading day | The 15:55 check (`integrity.py`) sends a warning |
| Server restarted in the middle of a session | The timer starts the bot again 3 minutes after boot |
| Bot restarted mid-day | Today's decisions are reloaded from `live_decisions.csv`; nothing is re-scored or re-sent |
| Bot started late (e.g. 11:30) | Morning signals are found, logged as **STALE**, never sent — a 10:20 breakout at 11:30 isn't the tested trade |
| Only the first signal per stock/direction/day is scored | Matches the population the model was trained on; a SKIP is final for the day |
| Stock halted / missing opening-range candle | No range → no signal for that stock today |
| Stock with no daily history (new listing) | Skipped until it has a previous session |
| Newly listed stock without 20 days of volume history | Volume features are NaN → 0, exactly as in training |
| Dhan publishes a candle a few seconds late | Cycles run 20 s after each 5-min boundary |
| Dhan's daily bar not published by the open | Official OHLC from last evening's snapshot (ignored for a stock whose close wasn't final yet); if that's missing too, candle-derived values with a warning |
| Pre-open auction candles, Muhurat sessions, stray index timestamps | Everything outside 09:15–15:30 is dropped at the data layer |
| Transient network / DNS failure | `dhan_client` retries with back-off; if a cycle still fails it is skipped and the next one retries |
| Rate limit (Dhan: 5 req/s per account) | Thread-safe limiter: 4 req/s alone; 3 req/s plus a quiet window when the account is shared (`rate_per_sec`, `quiet_seconds`) |
| Dhan token expires (daily) | Token-file mode: wait up to 15 min for the refresher, retry once after a 401; then a Telegram alert and exit code 2 (systemd does not restart on 2) |
| Order endpoint called by mistake | `OrderPathBlocked` before any request is sent |
| Telegram API hiccup | Three retries over about 20 s; failures are logged with status FAILED, and the signal is saved either way |
| Late entries | None after 15:10; everything flat at 15:15 |
| Index rebalance (end of Mar / Sep) | Warning after 200 days; replace `data/ind_nifty200list.csv` |

## Known limitations (not fixed)

- **Single-threaded fetch per cycle.** ~200 intraday requests at 4/s take ~50 s of each 5-minute cycle. Fine for 200 stocks; a larger universe would need Dhan's websocket feed.
- **The bot sends entries only.** Stops and trails are in the message, but it does not manage the position, and it cannot place orders.
- **Daily token.** Dhan access tokens last ~24 h. On the VM a separate token service renews it; a local static token must be renewed by hand.
