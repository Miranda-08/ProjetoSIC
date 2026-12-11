#!/usr/bin/env python3
"""Run your engine on seeds and crash points that are NOT the public ones (no Docker needed).

  macOS / Linux:        python3 tests/check_other_seeds.py            (from the scoring_engine folder)
  Windows PowerShell:   py tests/check_other_seeds.py
  Other seeds:          py tests/check_other_seeds.py --seeds 3,18,1234,555

For every seed it runs the heat through your Engine four times, with the same in-memory Kafka stand-in as the
public tests: uninterrupted, and with a crash early, in the middle and late in the heat (the engine is restarted
from its last committed offsets). After each run it compares your leaderboard, your window counts, your late
readings and the conservation law (counted + late = readings sent) with the reference results that the scenario
computes from the seed alone. The defence uses seeds that are not in the default list: a solution that passes
only the public seed 2026 will fail here.

The crash followed by a replay in which the partitions drift far apart (the last case of
`test_crash_and_replay` in the public tests) is not repeated here: run the public tests for it.

Exit code 0 when every run passes.
"""
import argparse
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, os.environ.get("ENGINE_DIR", str(HERE.parent)))

import harness as H            # noqa: E402
from engine import Engine      # noqa: E402

# (label, crash after this many consumed records, interleaving seed, jitter while replaying the backlog)
VARIANTS = [
    ("clean", None, 0, None),
    ("crash-early", 250, 1, None),
    ("crash-mid", 4000, 2, None),
    ("crash-late", 5500, 4, None),
]


def one_heat(seed: int, minutes: int, interleave: int, crash, replay_jitter):
    sc = H.sc_mod.build_scenario(seed, minutes)
    lb, win, late, _ = H.run(lambda: Engine(H.OUT), sc, interleave_seed=interleave, crash_after=crash,
                             replay_jitter_ms=replay_jitter, max_batch=40 if replay_jitter is None else 500)
    exp_w, exp_late = sc.expected_windows()
    got_w = {(v["athlete_id"], v["window_start"] - H.T0): v["count"] for v in win.data.values() if v["count"]}
    got_late = {(v["athlete_id"], v["ts"] - H.T0) for v in late.data.values()}
    board = [(r["athlete_id"], r["rank"], r["total_x10"], r["best_x10"])
             for r in sorted(lb.data.values(), key=lambda r: r["rank"])]
    exp = [(r["athlete_id"], r["rank"], r["total_x10"], r["best_x10"]) for r in sc.expected_final()]
    empty = {v["athlete_id"] for v in win.data.values() if v["count"] == 0}
    return {
        "leaderboard": board == exp,
        "window counts": got_w == exp_w,
        "late readings": got_late == exp_late,
        "conservation": sum(got_w.values()) + len(got_late) == sc.counts()["telemetry_total"],
        "silent athlete": empty == {sc.gap[0]},
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seeds", default="3,18,1234", help="comma-separated seeds (default: 3,18,1234)")
    a = ap.parse_args()
    failed = 0
    for seed in [int(x) for x in a.seeds.split(",")]:
        minutes = 7 if seed % 2 else 10
        for label, crash, interleave, jitter in VARIANTS:
            try:
                res = one_heat(seed, minutes, interleave, crash, jitter)
            except Exception as exc:                       # noqa: BLE001 - a crashing engine is a failed run
                res = {f"exception {exc.__class__.__name__}: {exc}": False}
            bad = [k for k, ok in res.items() if not ok]
            failed += bool(bad)
            print(f"[{'PASS' if not bad else 'FAIL'}] seed {seed:<5} {minutes:>2} min  {label:<12}" + ("" if not bad else "  wrong: " + ", ".join(bad)))
    print("\nall runs passed" if not failed else f"\n{failed} run(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
