"""gates_report.py — the tests and tables of docs/GATES_PROTOCOL.md (run via gates_research.py report)."""

import hashlib

import numpy as np
import pandas as pd

from gates_research import OUT, PROTOCOL, RECENT_START, RESULTS

REPS, N_TESTS = 4000, 11
WIDE = 1 - .05 / N_TESTS


def boot(days, terms, level, seed=7):
    """Interval of sum(sign * mean(values[mask])) resampling days. terms: [(sign, values, mask)]."""
    code, uniq = pd.factorize(days)
    n = len(uniq)
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, n, size=(REPS, n))
    point, draws = 0.0, np.zeros(REPS)
    for sign, v, m in terms:
        tot = np.bincount(code[m], v[m], n)
        cnt = np.bincount(code[m], minlength=n)
        point += sign * v[m].mean()
        draws += sign * tot[idx].sum(1) / np.maximum(cnt[idx].sum(1), 1)
    a = (1 - level) / 2
    return point, np.quantile(draws, a), np.quantile(draws, 1 - a)


def variants(t):
    """name -> (takes the alert at once, P&L of confirmed holds it adds or None)."""
    p, e, a, b = (t[k].to_numpy(bool) for k in ("pd", "ema", "m15", "m5"))
    none = np.full(len(t), np.nan)
    return {"A": (p, none), "B": (e, none), "C": (p & e, none), "D": (a, none), "E": (b, none),
            "F": (a & b, none), "G": (a & b, t.held.to_numpy(float)),
            "H": (p & e & a & b, none), "I": (p & e & a & b, t.held_full.to_numpy(float))}


NAMES = {"A": "previous day only", "B": "EMA 21 only", "C": "previous day + EMA 21", "D": "MACD 15-min only",
         "E": "MACD 5-min only", "F": "both MACDs, else drop", "G": "both MACDs, with the hold",
         "H": "all gates, else drop", "I": "all gates, with the hold"}


def tests(t):
    """name -> list of (sign, values, mask) whose sum is the effect."""
    v = t.pnl.to_numpy(float)
    p, e, a, b = (t[k].to_numpy(bool) for k in ("pd", "ema", "m15", "m5"))
    m, V = a & b, variants(t)
    out = {f"{k}: {NAMES[k]}": [(1, v, V[k][0]), (-1, v, ~V[k][0])] for k in "ABCDEFH"}
    H = V["H"][0]
    out["Previous day's place in H"] = [(1, v, H), (-1, v, ~p & e & m)]
    out["EMA 21's place in H"] = [(1, v, H), (-1, v, p & ~e & m)]
    out["MACD's place in H"] = [(1, v, H), (-1, v, p & e & ~m)]
    held = t.held.to_numpy(float)
    out["The hold: confirmed holds after 0.05%"] = [(1, np.nan_to_num(held) - .05, ~np.isnan(held))]
    return out


def effect(terms, rows=None):
    tot = 0.0
    for s, v, m in terms:
        m = m if rows is None else m & rows
        tot += s * v[m].mean() if m.any() else np.nan
    return tot


def pct(x, d=3):
    return "—" if x is None or x != x else f"{x:+.{d}f}%".replace("-", "−")


def verdicts(h, r):
    th, tr = tests(h), tests(r)
    year = h.date.str[:4].to_numpy()
    days = h.date.to_numpy()
    rows = []
    for k, terms in th.items():
        pt, lo, hi = boot(days, terms, WIDE)
        yrs = [effect(terms, year == y) for y in sorted(set(year))]
        rp, rlo, rhi = boot(r.date.to_numpy(), tr[k], .95)
        rows.append({"test": k, "effect": pt, "lo": lo, "hi": hi, "years": sum(y > 0 for y in yrs), "n_years": len(yrs),
                     "by_year": yrs, "recent": rp, "rlo": rlo, "rhi": rhi,
                     "works": lo > 0 and sum(y > 0 for y in yrs) >= 4 and rp > 0})
    return rows


def variant_rows(t, pool_top):
    v, days = t.pnl.to_numpy(float), t.date
    n_days = days.nunique()
    day_mean = t.groupby("date").pnl.transform("mean").to_numpy(float)
    out = [{"name": "Every alert", "n": len(t), "per_day": len(t) / n_days, "gross": v.mean(), "hit": (v > 0).mean(),
            "edge": 0.0, "kept": 1.0, "top": 1.0}]
    for k, (now, held) in variants(t).items():
        add = ~np.isnan(held) & ~now
        x = np.concatenate([v[now], held[add]])
        base = np.concatenate([day_mean[now], day_mean[add]])
        top = np.concatenate([np.flatnonzero(now & pool_top)])
        hb = (held[add & pool_top] >= v[pool_top].min()).sum() if add.any() else 0
        out.append({"name": f"{k}: {NAMES[k]}", "n": len(x), "per_day": len(x) / n_days, "gross": x.mean(),
                    "hit": (x > 0).mean(), "edge": x.mean() - base.mean(), "kept": len(x) / len(t),
                    "top": (len(top) + hb) / pool_top.sum()})
    return out


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
                     + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows])


def summary():
    """The hand-written summary in the results file survives a re-run."""
    old = RESULTS.read_text() if RESULTS.exists() else ""
    a, b = "<!-- summary:start -->", "<!-- summary:end -->"
    return old[old.index(a):old.index(b) + len(b)] if a in old and b in old else f"{a}\n{b}"


def report():
    t = pd.read_pickle(OUT / "alerts.pkl")
    n0 = len(t)
    t = t[~t.bad]
    n1 = len(t)
    t = t[t.time < "15:00"].reset_index(drop=True)
    h, r = (g.reset_index(drop=True) for g in (t[t.date < RECENT_START], t[t.date >= RECENT_START]))
    ver = verdicts(h, r)
    works = [x["test"] for x in ver if x["works"]]
    L = ["# Alert gates: results", "",
         f"Protocol: `docs/GATES_PROTOCOL.md`, SHA-256 `{hashlib.sha256(PROTOCOL.read_bytes()).hexdigest()}`. "
         "Reproduce with `research/gates/` (see the top of `gates_research.py`).", "",
         f"Alerts: {n0:,}; minus {n0 - n1:,} on days with mismatched price scales, minus {n1 - len(t):,} from 15:00 on. "
         f"**History {len(h):,}** ({h.date.min()} to {h.date.max()}, {h.date.nunique():,} sessions), "
         f"**recent {len(r):,}** ({r.date.min()} to {r.date.max()}, {r.date.nunique()} sessions).", "",
         summary(), "", "## The 11 tests", "",
         "Effect = mean profit per trade, kept minus rejected (the hold: against zero). History uses the 99.55% interval.", "",
         table(["Test", "Effect, history", "99.55% interval", "Years positive", "Effect, recent", "95% interval, recent", "Works?"],
               [[x["test"], pct(x["effect"]), f"[{pct(x['lo'])}, {pct(x['hi'])}]", f"{x['years']} of {x['n_years']}",
                 pct(x["recent"]), f"[{pct(x['rlo'])}, {pct(x['rhi'])}]", "**yes**" if x["works"] else "no"] for x in ver]), "",
         "### Effect by year", "",
         table(["Test"] + sorted(h.date.str[:4].unique()), [[x["test"]] + [pct(y) for y in x["by_year"]] for x in ver]), ""]
    for name, g in (("History", h), ("Recent", r)):
        cut = np.quantile(g.pnl, .99)
        rows = variant_rows(g, (g.pnl >= cut).to_numpy())
        L += [f"## What each variant earns: {name.lower()}", "",
              table(["Variant", "Trades", "/day", "Mean, no costs", "after 0.05%", "after 0.10%", "Hit rate", "vs random picks, same days",
                     "Alerts kept", "Biggest winners kept"],
                    [[x["name"], f"{x['n']:,}", f"{x['per_day']:.1f}", pct(x["gross"]), pct(x["gross"] - .05), pct(x["gross"] - .10),
                      f"{x['hit']:.1%}", pct(x["edge"]), f"{x['kept']:.0%}", f"{x['top']:.0%}"] for x in rows]), ""]
    L += ["## When the MACDs disagree: wait, enter at once, or drop", "",
          "Per disagreeing alert, after 0.05% on the trades actually made. A cancelled hold earns zero.", ""]
    rows = []
    for name, g in (("History", h), ("Recent", r)):
        for lab, m in (("all disagreements", g.m15 != g.m5), ("15-min for, 5-min against", g.m15 & ~g.m5),
                       ("5-min for, 15-min against", ~g.m15 & g.m5)):
            x = g[m]
            wait = np.where(x.held.notna(), x.held - .05, 0.0)
            now = x.pnl.to_numpy(float) - .05
            one = np.ones(len(x), bool)
            d, lo, hi = boot(x.date.to_numpy(), [(1, wait, one), (-1, now, one)], .95)
            c = x[x.held.notna()]
            rows.append([name, lab, f"{len(x):,}", f"{len(c):,} ({len(c) / len(x):.0%})", pct(now.mean()), pct(wait.mean()),
                         f"{pct(d)} [{pct(lo)}, {pct(hi)}]", pct((c.held - .05).mean()), pct((c.pnl - .05).mean())])
    L += [table(["Period", "Alerts", "n", "Confirmed", "Enter at once", "Wait", "Wait minus at once [95%]",
                 "Confirmed only: at the confirmation price", "Confirmed only: had you entered at once"], rows), ""]
    L += ["## The same gates on the model's GO trades (before 15:00)", "", "Kept minus rejected, 95% intervals. Not a verdict.", ""]
    rows = []
    for name, g in (("History", h), ("Recent", r)):
        g = g[g.go].reset_index(drop=True)
        v = g.pnl.to_numpy(float)
        for k in "ABCDEFH":
            m = variants(g)[k][0]
            if m.sum() < 5 or (~m).sum() < 5:
                rows.append([name, f"{k}: {NAMES[k]}", int(m.sum()), int((~m).sum()), "—", "—", "too few"])
                continue
            d, lo, hi = boot(g.date.to_numpy(), [(1, v, m), (-1, v, ~m)], .95)
            rows.append([name, f"{k}: {NAMES[k]}", int(m.sum()), int((~m).sum()), pct(v[m].mean() - .05), pct(v[~m].mean() - .05),
                         f"{pct(d)} [{pct(lo)}, {pct(hi)}]"])
    L += [table(["Period", "Gate", "Kept", "Rejected", "Kept, after 0.05%", "Rejected, after 0.05%", "Difference [95%]"], rows), ""]
    RESULTS.write_text("\n".join(L))
    print("\n".join(L))
    print("WORKS:", works)
