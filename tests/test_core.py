"""The 15 tests that matter most.

    python -m pytest

The bugs we have already had, and how to check for each one again, are in docs/OLD_BUGS.md.

Most tests use one made-up stock on one made-up day: it sits at 100, then climbs slowly to
about 117. Yesterday's close was 100, so the bot should say BUY at 10:20, at a price of 102.
Some also use the same day upside down, where it should say SELL at 10:20, at a price of 98.
"""

import datetime as dt
import functools
import json
import pickle
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import auth
import build_historical_signals as backtest
import dhan_client
import exits
import features
import live_engine
import main
import notifier
import shadow
import train_classifier
import webapp
from signal_generator import evaluate

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
TODAY = dt.date(2026, 9, 1)


# ---------------------------------------------------------------- made-up data
def candles(closes, day=TODAY):
    """One day of 5-minute candles from 09:15, one for each closing price given."""
    closes = np.array(closes, float)
    opens = np.concatenate([[closes[0]], closes[:-1]])
    times = pd.date_range(dt.datetime.combine(day, dt.time(9, 15)), periods=len(closes), freq="5min", tz=IST)
    return pd.DataFrame({"Open": opens, "High": np.maximum(opens, closes) + 0.2,
                         "Low": np.minimum(opens, closes) - 0.2, "Close": closes, "Volume": 1000.0}, index=times)


def past_days(include_today=False):
    """The daily price table. Yesterday: high 101, low 99, close 100. Every other day is different, so
    a test fails if the wrong day is used."""
    days = [TODAY - dt.timedelta(days=k) for k in range(20, -1, -1)]
    table = pd.DataFrame({"Open": 90.0, "High": 91.0, "Low": 88.0, "Close": 90.0, "Volume": 1e6},
                         index=pd.DatetimeIndex([pd.Timestamp(d, tz=IST) for d in days]))
    table.iloc[-2, :4] = [100.0, 101.0, 99.0, 100.0]              # yesterday
    table.iloc[-1, :4] = [100.0, 118.0, 98.0, 117.0]              # today, which the live bot never has
    return table if include_today else table.iloc[:-1]


def breakout():
    return candles([100.0] * 5 + [100.0 + 0.25 * i for i in range(1, 70)])


def breakdown():
    """The same day upside down."""
    return candles([100.0] * 5 + [100.0 - 0.25 * i for i in range(1, 70)])


def clock(hour, minute, second=20):
    return dt.datetime.combine(TODAY, dt.time(hour, minute, second), tzinfo=IST)


class FakeModel:
    """A model that gives every signal the same score."""

    def __init__(self, score):
        self.score = score

    def predict_proba(self, rows):
        return np.column_stack([np.full(len(rows), 1 - self.score), np.full(len(rows), self.score)])


class FakeMarket:
    """Stands in for Dhan: gives the bot only the candles that have finished by `now`."""

    def __init__(self, day, daily):
        self.day, self.table = day, daily

    def history(self, symbol, start, end):
        return pd.DataFrame()

    def daily(self, symbol, start, end):
        return self.table

    def today(self, symbol, day, now):
        return live_engine.completed(self.day, now)

    def nifty_today(self, day, now):
        return live_engine.completed(breakout(), now)


def live_bot(score=0.9, threshold=0.5, day=None, daily=None):
    market = FakeMarket(breakout() if day is None else day, past_days() if daily is None else daily)
    return live_engine.LiveEngine(market, FakeModel(score), features.FEATURES, threshold, ["X"], {})


# ---------------------------------------------------------------- 1-2: when to trade
def test_01_a_signal_needs_all_three_conditions():
    """BUY: break the morning range, be up 1.8% on the day, and clear the pivot level. SELL is the mirror."""
    def signal(price, high=100.2, low=99.8, r1=100.8, s1=99.2):
        return evaluate(price, high, low, 100.0, r1, s1)          # yesterday's close is 100
    assert signal(102.0) == "BUY" and signal(98.0) == "SELL"
    assert signal(101.7) is None and signal(98.3) is None         # moved only 1.7%
    assert signal(102.0, high=102.0) is None                      # still inside the morning range
    assert signal(102.0, r1=102.5) is None                        # below the pivot level


def test_02_a_missing_opening_candle_means_no_trade():
    """The morning range needs all 3 of its candles. The bot once traded a whole day on a half-built range."""
    day = breakout()
    assert backtest.replay_day("X", TODAY, day, 101, 99, 100) != []
    broken = day[day.index.time != dt.time(9, 30)]
    assert backtest.replay_day("X", TODAY, broken, 101, 99, 100) == []


# ---------------------------------------------------------------- 3-6: no peeking at the future
def test_03_future_prices_cannot_change_a_signal():
    """Change every price after the signal: the signal must stay exactly the same."""
    day = breakout()
    signal = backtest.replay_day("X", TODAY, day, 101, 99, 100)[0]
    assert signal["time"] == "10:20:00" and signal["entry_price"] == 102.0
    day.loc[day.index.time >= dt.time(10, 20), ["Open", "High", "Low", "Close"]] = 50.0
    assert backtest.replay_day("X", TODAY, day, 101, 99, 100)[0] == signal


def test_04_future_prices_cannot_change_what_the_model_sees():
    """The same check for the inputs worked out from prices, including today's own final high and low."""
    signal = {"date": TODAY.isoformat(), "time": "10:20:00", "symbol": "X", "direction": "BUY",
              "entry_price": 102.0, "ORH": 100.2, "ORL": 99.8}

    def inputs(day, daily):
        old = pd.concat([candles([100.0 + k % 3] * 75, TODAY - dt.timedelta(days=k)) for k in range(20, 0, -1)])
        history = features.build_symbol_history(pd.concat([old, day]), daily)
        everyone = features.MarketContext({"X": day, "Y": others}, {"X": "IT", "Y": "IT"}, nifty=nifty)
        return features.compute_features(signal, day, history, everyone, "IT")

    day, others, nifty, daily = breakout(), breakout(), breakout(), past_days(include_today=True)
    before = inputs(day, daily)
    later = day.index.time >= dt.time(10, 20)
    day.loc[later] = [700, 999, 1, 500, 9e9]
    others.loc[later, "Close"] = nifty.loc[later, "Close"] = 1.0         # the rest of the market crashes later
    daily.iloc[-1, :4] = [100, 999, 1, 500]
    after = inputs(day, daily)
    for name in features.FEATURES:
        assert before[name] == after[name], name                         # a blank input would fail here too


def test_05_yesterday_means_the_last_day_before_today(monkeypatch, tmp_path):
    """Found by date, so it is right in the backtest (today is in the table) and live (it isn't)."""
    for table in (past_days(include_today=True), past_days()):
        assert backtest.prev_session(table, TODAY) == (101.0, 99.0, 100.0)

    # Dhan leaves out the end date you ask for. The bot once got the day before yesterday for 11 weeks.
    yesterday, table = TODAY - dt.timedelta(days=1), past_days(include_today=True)

    def dhan(path, ask):
        days = [d for d in table.index if ask["fromDate"] <= d.date().isoformat() < ask["toDate"]]
        return {"timestamp": [d.timestamp() for d in days],
                **{c.lower(): list(table.loc[days, c]) for c in table.columns}}
    monkeypatch.setattr(dhan_client, "_post", dhan)
    monkeypatch.setattr(dhan_client, "get_security_id", lambda symbol: 1)
    answer = dhan_client.get_daily("X", TODAY - dt.timedelta(days=10), yesterday)
    assert answer.index[-1].date() == yesterday

    # the closes saved in the evening survive an empty answer from Dhan the next morning
    saved = tmp_path / "closes.csv"
    monkeypatch.setattr(dhan_client, "get_session_ohlc", lambda symbols: {"X": (100.0, 101.0, 99.0, 100.0)})
    live_engine.take_session_snapshot(["X"], yesterday, path=saved)
    monkeypatch.setattr(dhan_client, "get_session_ohlc", lambda symbols: {})
    with pytest.raises(dhan_client.DhanError):
        live_engine.take_session_snapshot(["X"], yesterday, path=saved)
    assert live_engine.load_snapshot(saved) == {(yesterday, "X"): (100.0, 101.0, 99.0, 100.0)}


def test_06_the_answers_are_never_given_to_the_model(monkeypatch, tmp_path):
    """How a trade ended sits in the same file as the inputs, so it must never be used as an input."""
    answers = set(features.LABELS) | {"pnl_%", "pnl_pct", "profit", "exit_reason", "exit_price", "exit_time"}
    used = {"live list": features.MODEL_FEATURES}
    for f in (ROOT / "models").rglob("*.json"):                   # every saved model: its notes and the model file
        if "features" in json.loads(f.read_text()):
            used[f.name] = json.loads(f.read_text())["features"]
            used[f.stem + ".pkl"] = pickle.loads(f.with_suffix(".pkl").read_bytes())["features"]
    assert "orbital_model.pkl" in used
    trade = {"date": TODAY.isoformat(), "symbol": "X", "direction": "BUY"}
    pd.DataFrame([{**trade, **dict.fromkeys([*features.FEATURES, *answers], 1)}]).to_csv(tmp_path / "f.csv", index=False)
    monkeypatch.setattr(train_classifier, "HIST_EXTRA_FILE", str(tmp_path / "f.csv"))
    used["trainer"] = train_classifier.attach_extra_features(pd.DataFrame([trade]))[1]
    assert set(used["trainer"]) == set(features.FEATURES)
    for where, names in used.items():
        assert not answers & set(names), where


# ---------------------------------------------------------------- 7-9: when to get out
def run_trade(highs, lows, closes, times, **rule):
    """A BUY at 100 with a stop 1 point below. Returns (profit %, why it closed, which candle).
    It also runs the same trade upside down as a SELL, which must end in exactly the same way."""
    def flip(prices):
        return [200.0 - p for p in prices]
    rule = {"stop_mult": 1.0, "target_mult": None, "trail_mult": None, **rule}
    buy = exits.simulate(highs, lows, closes, times, 100.0, 101.0, 100.0, "BUY", **rule)
    sell = exits.simulate(flip(lows), flip(highs), flip(closes), times, 100.0, 101.0, 100.0, "SELL", **rule)
    assert sell[0] == pytest.approx(buy[0]) and sell[1:] == buy[1:]
    return buy


def test_07_stop_comes_first_when_a_candle_hits_stop_and_target():
    """We can't tell which was hit first inside one candle, so count it as a loss."""
    assert run_trade([105.0], [98.0], [104.0], [dt.time(10, 0)], target_mult=2.0) == (-1.0, "STOP", 0)


def test_08_the_trailing_stop_moves_only_after_a_candle_ends():
    """The first candle runs to 105 and dips to 103.5: the new stop (104) must not count until the next one."""
    profit, why, candle = run_trade([105.0, 104.5], [103.5, 103.5], [104.9, 103.8],
                                    [dt.time(10, 0), dt.time(10, 5)], trail_mult=1.0)
    assert (why, candle) == ("TRAIL", 1) and profit == pytest.approx(4.0)


def test_09_every_trade_is_closed_by_1515():
    """Nothing is held overnight."""
    profit, why, candle = run_trade([100.5, 100.6, 109.0], [99.5, 99.6, 100.0], [100.2, 100.4, 109.0],
                                    [dt.time(15, 10), dt.time(15, 15), dt.time(15, 20)])
    assert (why, candle) == ("TIME", 1) and profit == pytest.approx(0.4)


# ---------------------------------------------------------------- 10-13: the live bot
def test_10_the_live_bot_matches_the_backtest():
    """Run the bot every 5 minutes through a rising and a falling day: same signal, and same model inputs,
    as testing the whole day at once."""
    for day, direction, price in ((breakout(), "BUY", 102.0), (breakdown(), "SELL", 98.0)):
        bot, live, now = live_bot(day=day), [], clock(9, 40)
        while now <= clock(15, 15):
            live += bot.cycle(now - dt.timedelta(seconds=30))     # just before the candle ends: too early
            found = bot.cycle(now)
            assert all(s["time"] == now.strftime("%H:%M:00") for s in found)
            live += found
            now += dt.timedelta(minutes=5)
        (sent,), (tested,) = live, backtest.replay_day("X", TODAY, day, *backtest.prev_session(past_days(True), TODAY))
        assert (tested["direction"], tested["entry_price"]) == (direction, price)
        assert {k: sent[k] for k in tested} == tested

        history = features.build_symbol_history(day, past_days(include_today=True))
        market = features.MarketContext({"X": day}, {}, nifty=breakout())
        inputs = features.compute_features(tested, day, history, market, "UNKNOWN")
        for name in features.FEATURES:
            assert sent["features"][name] == (None if np.isnan(inputs[name]) else inputs[name]), name
        assert inputs["move_from_open"] == pytest.approx(2.0)     # 2% in the trade's favour, up or down


def test_11_only_high_scores_are_sent():
    """At or above the threshold is GO, below it is SKIP, and a signal found hours late is never GO."""
    assert live_bot(score=0.9).cycle(clock(10, 20))[0]["decision"] == "GO"
    assert live_bot(score=0.5).cycle(clock(10, 20))[0]["decision"] == "GO"      # exactly at the threshold
    assert live_bot(score=0.1).cycle(clock(10, 20))[0]["decision"] == "SKIP"
    assert live_bot(score=0.9).cycle(clock(11, 30))[0]["decision"] == "STALE"
    slow = live_bot(score=0.9)
    slow.clock = lambda: clock(10, 35)                            # the cycle began at 10:20 but took 15 minutes
    assert slow.cycle(clock(10, 20))[0]["decision"] == "STALE"


def test_12_the_same_signal_is_never_sent_twice_or_lost(monkeypatch, tmp_path):
    """Not on the next cycle, and not after the bot restarts in the middle of the day. If Telegram is
    down, the bot keeps running and the signal is still saved."""
    bot = live_bot()
    assert len(bot.cycle(clock(10, 20))) == 1
    assert bot.cycle(clock(10, 25)) == []
    restarted = live_bot()
    restarted.prepare(TODAY)
    restarted.mark_seen({(TODAY.isoformat(), "X", "BUY")})        # what it reads back from its own log
    assert restarted.cycle(clock(10, 25)) == []

    def telegram_down(*args, **kwargs):
        raise requests.exceptions.ConnectionError("no internet")
    monkeypatch.setattr(notifier.requests, "post", telegram_down)
    monkeypatch.setattr(notifier.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(notifier, "load_telegram_config", lambda: ("token", "chat"))
    monkeypatch.setattr(notifier, "SENT_NOTIFICATIONS_FILE", str(tmp_path / "sent.csv"))
    for name in ("DECISIONS_FILE", "BACKTEST_FILE", "SENT_FILE"):
        monkeypatch.setattr(main, name, str(tmp_path / name))
    monkeypatch.setattr(main, "load_snapshot", dict)
    book = shadow.ShadowBook(tmp_path / "signals.csv", tmp_path / "results.csv", tmp_path / "tracker.json")
    main.run_cycle(live_bot(), {}, False, clock(10, 20), book)
    assert len(pd.read_csv(tmp_path / "signals.csv")) == 1
    assert list(pd.read_csv(tmp_path / "sent.csv")["status"]) == ["FAILED"]


def test_13_a_result_is_saved_only_after_the_trade_ends(tmp_path):
    """Once, and never early: the model learns from these results later."""
    day = candles([100.0] * 5 + [100.6, 101.2, 101.9, 101.9, 100.5] + [100.5] * 60)     # BUY 09:55, out by 10:05
    signal = {"date": TODAY.isoformat(), "time": "09:55:00", "symbol": "X", "direction": "BUY",
              "entry_price": 101.9, "ORH": 100.2, "ORL": 99.8, "prev_close": 100.0, "score": 0.9,
              "threshold": 0.5, "decision": "GO"}
    book = shadow.ShadowBook(tmp_path / "signals.csv", tmp_path / "results.csv", tmp_path / "tracker.json")
    book.record([signal], clock(9, 55))
    assert book.update({"X": day}, clock(10, 0)) == []            # the trade is still open
    assert book.update({"X": day}, clock(10, 4, 59)) == []        # the candle that ends it hasn't finished
    saved = book.update({"X": day}, clock(10, 5, 0))
    assert len(saved) == 1 and saved[0]["exit_time"] == "10:05:00" and saved[0]["pnl_pct"] < 0
    assert book.update({"X": day}, clock(10, 10)) == []           # and never again


# ---------------------------------------------------------------- 14-15: safety
def test_14_the_bot_cannot_place_orders(monkeypatch):
    """Signals only: order addresses are refused before anything is sent, and none appear in the code."""
    sent = []

    def internet(self, request, **kwargs):
        """Notes what was sent, and always answers "go to this other address instead"."""
        sent.append(request.url)
        answer = requests.Response()
        answer.status_code, answer.url, answer.request = 302, request.url, request
        answer.headers["Location"] = "https://elsewhere.example/"
        return answer
    monkeypatch.setattr("requests.adapters.HTTPAdapter.send", internet)
    for path in ("/orders", "/v2/orders", "/super/orders", "/positions", "/holdings", "/killswitch",
                 "/charts/../orders", "/charts/%2e%2e/orders", ""):
        with pytest.raises(dhan_client.OrderPathBlocked):
            dhan_client._post(path, {"transactionType": "BUY"})
        with pytest.raises(dhan_client.OrderPathBlocked):
            dhan_client._session.post("https://api.dhan.co" + path, json={})
    assert sent == []
    prices = "https://api.dhan.co/v2/charts/intraday"
    dhan_client._session.post(prices, json={})
    assert sent == [prices]                                       # prices are allowed; the other address isn't followed

    order_code = re.compile(r"""["'/](v2/)?(super/|forever/)?orders\b|(place|modify|cancel)_order"""
                            r"""|/positions\b|/killswitch|dhanhq\s*\(""")
    code = [*ROOT.glob("*.py"), *ROOT.glob("templates/*.html"), *ROOT.glob("static/*.js")]
    assert {"live_engine.py", "dashboard.html", "tracker.js"} <= {f.name for f in code}
    found = [f"{f.name}:{n}" for f in code for n, line in enumerate(f.read_text().splitlines(), 1)
             if order_code.search(line.split("#")[0] if f.suffix == ".py" else line)]        # skip Python comments
    assert found == []


def test_15_strangers_need_the_password_and_guests_see_no_prices(monkeypatch, tmp_path):
    """Checks every page the site has, so a new one can't be left open by accident. The public demo link
    may show % moves but never a price, because we aren't sure Dhan allows that."""
    monkeypatch.setattr(webapp, "CHECKER", auth.PasswordCheck("right password"))
    monkeypatch.setattr(webapp, "GUEST_KEY_FILE", tmp_path / "key")
    monkeypatch.setattr(webapp, "_guest_key_cache", {"stat": None, "key": None})
    visitor = webapp.app.test_client()
    visitor.open = functools.partial(visitor.open, base_url="https://orbital.example")

    # a stranger: only the login page and a few files with no data in them
    anyone = {"login_page", "login_form", "api_login", "logout", "api_logout", "healthz", "robots", "static"}
    assert webapp.OPEN_ENDPOINTS == anyone
    pages = [r for r in webapp.app.url_map.iter_rules() if r.endpoint not in anyone]
    assert {"/live", "/api/tracker", "/guest"} <= {r.rule for r in pages}
    for page in pages:
        for method in page.methods - {"HEAD", "OPTIONS"}:
            answer = visitor.open(re.sub("<.*?>", "1", page.rule), method=method)
            refused = 404 if page.endpoint in webapp.GUEST_ENDPOINTS else 401 if page.rule.startswith("/api/") else 302
            assert answer.status_code == refused, page.rule
    forged = "eyJleHAiOiA5OTk5OTk5OTk5fQ.forged"                  # a made-up "I'm logged in" cookie
    visitor.set_cookie(auth.COOKIE, forged, domain="orbital.example")
    assert visitor.get("/live").status_code == 302

    # a guest with the demo link, while a trade is open and after it closes (every price is about 3,800)
    (tmp_path / "key").write_text("demo")
    for name in ("DECISIONS_FILE", "SENT_FILE", "PAPER_FILE", "RESEARCH", "WALKFORWARD_FILE"):
        monkeypatch.setattr(webapp, name, str(tmp_path / name))
    for name in ("SIGNALS_FILE", "OUTCOMES_FILE", "TRACKER_FILE"):
        monkeypatch.setattr(shadow, name, tmp_path / name)
    monkeypatch.setattr(shadow, "LIVE_DIR", tmp_path)
    bot = live_bot(day=breakout() * 37.31, daily=past_days() * 37.31)
    trades = bot.cycle(clock(10, 20))
    pd.DataFrame(trades).to_csv(webapp.DECISIONS_FILE, index=False)
    pd.DataFrame(trades).assign(**{"pnl_%": 0.4, "exit_reason": "TRAIL"}).to_csv(webapp.PAPER_FILE, index=False)
    book = shadow.ShadowBook()
    book.record(trades, clock(10, 20))
    a_price = re.compile(r"₹|[34],?\d{3}\.\d")
    demo = [r.rule + "?k=demo" for r in pages if r.endpoint in webapp.GUEST_ENDPOINTS] + ["/guest?k=demo&fragment=1"]
    for now, status in ((clock(10, 26), "open"), (clock(10, 40), "trailed")):
        monkeypatch.setattr(webapp, "now_ist", lambda: now)
        book.update({"X": breakout() * 37.31}, now)
        assert [r["status"] for r in visitor.get("/guest/api/tracker?k=demo").json["rows"]] == [status]
        for page in demo:
            answer = visitor.get(page)
            assert answer.status_code == 200 and not a_price.search(answer.text), page

    # you, with the password: everything, prices included
    assert visitor.post("/api/login", json={"password": "wrong"}).status_code == 401
    assert visitor.post("/api/login", json={"password": "right password"}).status_code == 204
    for page in ("/live", "/tracker", "/api/tracker", "/performance"):
        assert a_price.search(visitor.get(page).text), page       # so the guest check above can really fail
