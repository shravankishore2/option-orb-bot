The alert gates of the 18 Dec 2026 design (previous day's high/low, EMA 21, MACD on 15 and 5 minutes, a 30-minute hold), tested on every alert before 15:00: 0 of 11 tests passed. Rules fixed first in `docs/GATES_PROTOCOL.md`; results in `docs/GATES_RESULTS.md`.

`build` needs a read-only copy of the VM's `data/live/shadow_signals.csv`, `data/live/shadow_outcomes.csv` and `data/history/` in one folder:

    python research/gates/gates_research.py build --vm <folder>
    python research/gates/gates_research.py report
