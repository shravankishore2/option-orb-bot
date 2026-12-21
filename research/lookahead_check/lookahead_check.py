"""
lookahead_check.py — how much did two old lookahead bugs flatter the September model?

The first model (4 Sep 2026, data/research/v1/) was scored while two of its inputs could see the future:
  candle   the inputs used the 5-minute candle that was still running at entry (bug A2)
  breadth  "share of stocks that are up" used closing prices, not prices at the time (bug A3)
Both were fixed that day, but the run that showed the difference wasn't kept. This puts each bug back
(in memory only), trains the same model on the first 80% of days and scores it on the last 20%.

    python research/lookahead_check/lookahead_check.py        # about 1 minute, offline, needs data/

Writes docs/LOOKAHEAD_CHECK.md.
"""

import sys as _sys
from pathlib import Path as _Path
ROOT = _Path(__file__).resolve().parents[2]
_sys.path.insert(0, str(ROOT))                                   # repo root: the shared modules live there

import contextlib
import datetime as dt
import inspect
import io
import os
from concurrent.futures import ProcessPoolExecutor

os.environ["ORBITAL_OFFLINE"] = "1"
os.chdir(ROOT)

import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score
from xgboost import XGBClassifier

import dhan_client as dhan
import features
import history_cache
import mine_features
import train_classifier as trainer

SIGNALS = "data/research/v1/historical_orb_signals.csv"
WORKERS = max(1, (os.cpu_count() or 2) - 2)
KEYS = ["date", "time", "symbol", "direction"]
VERSIONS = {"clean": "Both fixed", "breadth": "Breadth bug back", "candle": "Running-candle bug back",
            "both": "Both bugs back"}

# compute_features with bug A2 put back: "<=" lets the running candle in.
_source = inspect.getsource(features.compute_features)
_buggy = _source.replace("day_candles.index.time < entry_time", "day_candles.index.time <= entry_time")
assert _buggy != _source, "features.compute_features changed: update this script"
_space = dict(vars(features))
exec(_buggy, _space)
compute_with_running_candle = _space["compute_features"]


def candles_of(symbol, start, end):
    return history_cache.get_candles(symbol, start, end, interval=dhan.INTERVAL_5M)


def returns_of(job):
    candles = candles_of(*job)
    return job[0], None if candles.empty else features.returns_column(candles)


def rows_of(job):
    """Every signal of one stock, with right inputs and with the running candle let in."""
    symbol, signals, start, end = job
    candles = candles_of(symbol, start, end)
    if candles.empty:
        return []
    # legacy=True: the 4-Sep volatility input, which had its own small lookahead (A6), in every version
    history = features.build_symbol_history(candles, history_cache.get_daily_candles(symbol, start, end), legacy=True)
    days = dict(list(candles.groupby(candles.index.date)))
    sector, rows = SECTORS.get(symbol, "UNKNOWN"), []
    for signal in signals:
        day = days.get(signal["_day"])
        if day is None:
            continue
        for version, compute in (("clean", features.compute_features), ("candle", compute_with_running_candle)):
            inputs = compute(signal, day, history, CONTEXT, sector)
            if inputs is not None:
                rows.append({**{k: signal[k] for k in KEYS}, "version": version, **inputs})
    return rows


def share(context, sectors):
    global CONTEXT, SECTORS
    CONTEXT, SECTORS = context, sectors


def build():
    signals = pd.read_csv(SIGNALS)
    signals["_day"] = pd.to_datetime(signals["date"]).dt.date
    start, end = signals["_day"].min(), signals["_day"].max()
    symbols, sectors = sorted(signals["symbol"].unique()), mine_features.sector_map()
    with ProcessPoolExecutor(WORKERS) as pool:
        returns = {s: r for s, r in pool.map(returns_of, [(s, start, end) for s in symbols]) if r is not None}
    context = features.MarketContext(None, sectors, returns=returns,
                                     nifty=mine_features.load_nifty(start - dt.timedelta(days=5), end))
    jobs = [(s, g.to_dict("records"), start, end) for s, g in signals.groupby("symbol")]
    with ProcessPoolExecutor(WORKERS, initializer=share, initargs=(context, sectors)) as pool:
        frame = pd.DataFrame([row for rows in pool.map(rows_of, jobs) for row in rows])

    # Bug A3: breadth from each stock's last price of the day. Not breadth at the day's last candle: since
    # 3 Aug 2026 most stocks have no 15:25 candle, so that would count only a few of them.
    last = context.matrix.groupby(level="day").last()
    closing = (last > 0).sum(axis=1) / last.notna().sum(axis=1)
    out = {}
    for version, base, late in (("clean", "clean", False), ("breadth", "clean", True),
                                ("candle", "candle", False), ("both", "candle", True)):
        table = frame[frame["version"] == base].drop(columns="version").copy()
        if late:
            table["breadth"] = pd.to_datetime(table["date"]).dt.date.map(closing)
        out[version] = table
    return out


def score(inputs):
    """The 4-Sep recipe: train on the first 80% of days, then look at the last 20%."""
    with contextlib.redirect_stdout(io.StringIO()):
        table = trainer.prepare_dataset(*trainer.load_data("historical"))
        for frame in (table, inputs):
            frame["date"] = pd.to_datetime(frame["date"]).dt.strftime("%Y-%m-%d")
        keys = ["date", "symbol", "direction"]
        table = table.merge(inputs.drop(columns="time").drop_duplicates(keys), on=keys, how="left")
        table, names = trainer.engineer_features(trainer.apply_label(table, "profit"))
    names += [c for c in inputs.columns if c in features.FEATURES]       # same order as the 4-Sep run
    x, y = table[names].apply(pd.to_numeric, errors="coerce").fillna(0), table["label"]
    days = np.sort(table["date"].unique())
    first_test_day = days[int(len(days) * 0.8)]
    old = table["date"] < first_test_day
    model = XGBClassifier(n_estimators=200, max_depth=3, learning_rate=0.05, subsample=0.8, colsample_bytree=0.8,
                          scale_pos_weight=(y == 0).sum() / (y == 1).sum(), eval_metric="logloss", random_state=42)
    model.fit(x[old], y[old])
    scores, pnl = model.predict_proba(x[~old])[:, 1], table.loc[~old, "pnl_%"].to_numpy()
    top = {k: pnl[scores >= np.quantile(scores, 1 - k)].mean() for k in (0.3, 0.1)}
    return {"auc": roc_auc_score(y[~old], scores), "top30": top[0.3], "top10": top[0.1], "all": pnl.mean(),
            "trades": len(pnl), "from": first_test_day, "to": days[-1]}


def main():
    results = {version: score(inputs) for version, inputs in build().items()}
    base = results["clean"]
    lines = ["# What two lookahead bugs did to the September model", "",
             "Generated by `python research/lookahead_check/lookahead_check.py`.", "",
             f"Tested on {base['trades']:,} trades the model never trained on ({base['from']} to {base['to']}). "
             "Profit is per trade on the stock, before costs. AUC is how well the model ranks winners above losers "
             "(0.5 = guessing).", "",
             "| Version | AUC | Model's top 30% | Model's top 10% |", "|---|---|---|---|"]
    lines += [f"| {title} | {results[v]['auc']:.2f} | {results[v]['top30']:+.3f}% | {results[v]['top10']:+.3f}% |"
              for v, title in VERSIONS.items()]
    lines += ["", f"All {base['trades']:,} trades, no model: {base['all']:+.3f}%.", "",
              "- This is the **first** model (old label and old exit rule, today's stock list for all years). It is not "
              "the live one; v2's out-of-sample AUC is about 0.54 ([MODEL.md](MODEL.md)).",
              "- Older versions of the docs said fixing these two took the result from +0.303% to +0.109% per trade. "
              "That run wasn't kept and can't be reproduced exactly, so this table replaces it.",
              "- The ATR lookahead (A6), found later, is in all four rows. It barely matters here ([MODEL.md](MODEL.md))."]
    text = "\n".join(lines) + "\n"
    (ROOT / "docs" / "LOOKAHEAD_CHECK.md").write_text(text)
    print(text)


if __name__ == "__main__":
    main()
