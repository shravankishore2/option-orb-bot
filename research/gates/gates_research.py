"""
gates_research.py — the alert-gate tests of docs/GATES_PROTOCOL.md.

    python research/gates/gates_research.py build --vm <folder>      # one row per alert (~10 s)
    python research/gates/gates_research.py report                   # docs/GATES_RESULTS.md (~1 s)

Reads the local candle cache and walkforward.csv, plus a read-only copy of the VM's
shadow log and candle cache (<folder>/shadow_signals.csv, shadow_outcomes.csv, history/).
P&L comes from exits.simulate; nothing here is imported by the live bot.
"""

import sys
from multiprocessing import Pool
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import exits                                                                  # noqa: E402

OUT = Path(__file__).parent / "output"
LOCAL = ROOT / "data" / "history"
PROTOCOL = ROOT / "docs" / "GATES_PROTOCOL.md"
RESULTS = ROOT / "docs" / "GATES_RESULTS.md"
RECENT_START = "2026-09-23"
FIVE = np.timedelta64(5, "m")
LATE = 15 * 60                                    # minutes: entries from 15:00 are out
MIN15, MIN_DAYS = 35, 21                          # candles / days an indicator needs


# ---------------------------------------------------------------- build
def read(sym, tag, vm):
    """Local cache, continued by the VM's newer rows."""
    name = f"{sym.replace('&', '_AND_')}_{tag}.csv.gz"
    frames = [pd.read_csv(p) for p in (LOCAL / name, vm / "history" / name)
              if p.exists()]
    if not frames:
        return None
    d = pd.concat(frames)
    d["t"] = pd.to_datetime(d["Datetime"].astype(str).str[:19].str.replace("T", " "), format="%Y-%m-%d %H:%M:%S")
    return d.drop_duplicates("t", keep="last").sort_values("t").reset_index(drop=True)


def macd_sign(close):
    line = close.ewm(span=12, adjust=False).mean() - close.ewm(span=26, adjust=False).mean()
    return np.sign(line - line.ewm(span=9, adjust=False).mean()).to_numpy()


def mismatched(q):
    """Days whose 5-minute/daily ratio is off by > 2%, with a neighbouring day off by the same ratio."""
    near = ((q / q.shift(1) - 1).abs() < .01) | ((q / q.shift(-1) - 1).abs() < .01)
    return ((q - 1).abs() > .02) & near


def prepare(sym, vm):
    c, d = read(sym, "5m", vm), read(sym, "1d", vm)
    if c is None or d is None:
        return None
    mins = (c.t.dt.hour * 60 + c.t.dt.minute).to_numpy()
    c = c[(mins >= 555) & (mins < 930)].reset_index(drop=True)
    day = c.t.dt.normalize()
    d = d.assign(day=d.t.dt.normalize()).drop_duplicates("day", keep="last").set_index("day")
    q = (c.groupby(day)["Close"].last() / d["Close"]).dropna()
    bad = mismatched(q)
    factor = q.where(bad, 1.0)
    adj = c["Close"] / day.map(factor).fillna(1.0)
    k15 = c.t.dt.floor("15min")
    c15 = adj.groupby(k15).last()
    m15 = macd_sign(c15)
    m15[:MIN15 - 1] = 0
    m5 = macd_sign(adj)
    m5[:MIN15 - 1] = 0
    return {"t": c.t.to_numpy(), "day": day.to_numpy(), "min": (c.t.dt.hour * 60 + c.t.dt.minute).to_numpy(),
            "time": [x.time() for x in c.t], "h": c["High"].to_numpy(float), "l": c["Low"].to_numpy(float),
            "c": c["Close"].to_numpy(float), "m5": m5, "t15": c15.index.to_numpy() + np.timedelta64(15, "m"),
            "m15": m15, "bad": set(bad.index[bad]), "dday": d.index.to_numpy(),
            "dh": d["High"].to_numpy(float), "dl": d["Low"].to_numpy(float),
            "ema": d["Close"].ewm(span=21, adjust=False).mean().to_numpy()}


def pnl_from(x, i, entry, r):
    """exit_v1 from candle i (the first one after entry) to the end of its day."""
    j = np.searchsorted(x["day"], x["day"][i], side="right") if i < len(x["c"]) else i
    if i >= j:
        return np.nan
    out = exits.simulate(x["h"][i:j], x["l"][i:j], x["c"][i:j], x["time"][i:j], entry, r.orh, r.orl, r.direction)
    return np.nan if out is None else out[0]


def one_symbol(job):
    sym, g, vm = job
    x = prepare(sym, vm)
    if x is None:
        return []
    rows = []
    for r in g.itertuples():
        T = np.datetime64(f"{r.date}T{r.time}")
        day = np.datetime64(r.date)
        s = 1 if r.direction == "BUY" else -1
        i = int(np.searchsorted(x["t"], T))                      # first candle after entry
        b = int(np.searchsorted(x["t"], T - FIVE))               # the alert candle
        if b >= len(x["t"]) or x["t"][b] != T - FIVE:            # (some 2021 stamps are seconds off)
            continue
        k = int(np.searchsorted(x["dday"], day)) - 1             # last completed session
        level = ema = np.nan
        if k >= 0:
            level = x["dh"][k] if s > 0 else x["dl"][k]
        if k >= MIN_DAYS - 1:
            ema = x["ema"][k]

        def state(b, T):
            j = int(np.searchsorted(x["t15"], T, side="right")) - 1
            p = x["c"][b]
            return p, (p - level) * s > 0, (p - ema) * s > 0, j >= 0 and x["m15"][j] * s > 0, x["m5"][b] * s > 0

        p0, pd_ok, ema_ok, a15, a5 = state(b, T)

        def hold(full):
            """(minutes waited, P&L from the confirmation price), or (0, nan) if cancelled."""
            if a15 == a5 or (full and not (pd_ok and ema_ok)):
                return 0, np.nan
            for n in range(1, 7):
                U, c = T + n * FIVE, b + n
                if (c >= len(x["c"]) or abs(x["t"][c] - (U - FIVE)) > np.timedelta64(2, "m")
                        or x["min"][c] + 5 >= LATE):
                    return 0, np.nan
                p, g1, g2, n15, n5 = state(c, U)
                if (p - (r.orh if s > 0 else r.orl)) * s <= 0 or not (n15 or n5):
                    return 0, np.nan
                if n15 and n5 and (not full or (g1 and g2)) and abs(p - p0) <= .5 * (r.orh - r.orl):
                    return 5 * n, pnl_from(x, c + 1, p, r)
            return 0, np.nan

        wait, held = hold(False)
        wait_full, held_full = hold(True)
        rows.append((r.date, r.time, sym, r.direction, r.go, r.pnl, pd.Timestamp(day) in x["bad"],
                     pnl_from(x, i, r.entry_price, r), pd_ok, ema_ok, a15, a5, wait, held, wait_full, held_full,
                     r.entry_price / r.prev_close - 1))
    return rows


def build(vm):
    w = pd.read_csv(ROOT / "data/research/walkforward.csv", dtype={"date": str},
                    usecols=["date", "time", "symbol", "direction", "entry_price", "orh", "orl", "prev_close", "go", "pnl_%"])
    s = pd.read_csv(vm / "shadow_signals.csv", dtype={"date": str}).drop_duplicates("signal_id")
    o = pd.read_csv(vm / "shadow_outcomes.csv").drop_duplicates("signal_id").set_index("signal_id")["pnl_pct"]
    s = s[s["date"] >= RECENT_START].assign(**{"pnl_%": lambda f: f["signal_id"].map(o), "go": lambda f: f["model_go"]})
    s = s.rename(columns={"ORH": "orh", "ORL": "orl"})
    a = pd.concat([w[w["date"] < RECENT_START], s[w.columns]]).rename(columns={"pnl_%": "pnl"})
    a["go"] = a["go"].astype(str) == "True"
    with Pool() as pool:
        jobs = sorted(((k, g, vm) for k, g in a.groupby("symbol")), key=lambda j: -len(j[1]))
        rows = [x for part in pool.imap_unordered(one_symbol, jobs) for x in part]
    t = pd.DataFrame(rows, columns=["date", "time", "symbol", "direction", "go", "published", "bad", "pnl", "pd", "ema",
                                    "m15", "m5", "wait", "held", "wait_full", "held_full", "move"])
    t = t.sort_values(["date", "time", "symbol", "direction"]).reset_index(drop=True)
    OUT.mkdir(exist_ok=True)
    t.to_pickle(OUT / "alerts.pkl")
    for n, g in (("history", t[t.date < RECENT_START]), ("recent", t[t.date >= RECENT_START])):
        c = g[g.published.notna() & g.pnl.notna()]
        diff = (c.pnl - c.published).abs()
        print(f"{n}: {len(g):,} alerts, {g.date.min()} to {g.date.max()}; {int(g.bad.sum()):,} on mismatched days; "
              f"P&L equals the stored label for {(diff < .011).mean():.2%} of {len(c):,} (worst gap {diff.max():.3f}); "
              f"no P&L: {int(g.pnl.isna().sum())}")
    print(f"input alerts {len(a):,}")


if __name__ == "__main__":
    if sys.argv[1] == "build":
        build(Path(sys.argv[sys.argv.index("--vm") + 1]))
    else:
        from gates_report import report
        report()
