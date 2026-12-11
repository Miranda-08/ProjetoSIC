"""Public tests. Native Python: run from the scoring_engine folder:

  macOS / Linux:        python3 -m unittest discover -s tests -v
  Windows PowerShell:   py -m unittest discover -s tests -v
  Without a local Python, from the folder that contains compose.yaml (PowerShell form; use "$PWD:/work" on macOS/Linux):
      docker run --rm -v "${PWD}:/work" -w /work/scoring_engine python:3.11-slim python -m unittest discover -s tests -v

At the defence the same checks run with a seed you have not seen.
"""
import itertools
import os
import random
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, os.environ.get("ENGINE_DIR", str(HERE.parent)))

import harness as H            # noqa: E402
from core import Leaderboard, WindowAggregator   # noqa: E402
from engine import Engine      # noqa: E402

PUBLIC_SEED = 2026


class LeaderboardTests(unittest.TestCase):
    def test_best_two_of_n(self):
        lb = Leaderboard(best_n=2)
        for i, s in enumerate((70, 85, 60)):
            lb.apply_score(f"r{i}", "a01", 1, s, 1000 + i)
        row = lb.standings()[0]
        self.assertEqual((row["total_x10"], row["best_x10"], row["rides_counted"]), (155, 85, 2))

    def test_higher_revision_wins_in_any_order(self):
        for order in itertools.permutations([(1, 70, True), (2, 90, True), (3, 0, False)]):
            lb = Leaderboard()
            for rev, score, valid in order:
                lb.apply_score("r1", "a01", rev, score, 1, valid)
            self.assertEqual(lb.standings()[0]["total_x10"], 0, order)   # revision 3 voids the ride

    def test_duplicate_and_stale_messages_change_nothing(self):
        lb = Leaderboard()
        self.assertTrue(lb.apply_score("r1", "a01", 2, 80, 1))
        self.assertFalse(lb.apply_score("r1", "a01", 2, 80, 1))
        self.assertFalse(lb.apply_score("r1", "a01", 1, 99, 1))
        self.assertEqual(lb.standings()[0]["total_x10"], 80)

    def test_tie_break_best_ride_then_id(self):
        lb = Leaderboard()
        lb.apply_score("x1", "a02", 1, 80, 1)
        lb.apply_score("x2", "a02", 1, 70, 2)
        lb.apply_score("y1", "a05", 1, 75, 1)
        lb.apply_score("y2", "a05", 1, 75, 2)
        self.assertEqual([r["athlete_id"] for r in lb.standings()], ["a02", "a05"])

    def test_registered_athlete_without_rides_is_listed(self):
        lb = Leaderboard()
        lb.register(["a01", "a02"])
        self.assertEqual([r["rank"] for r in lb.standings()], [1, 2])

    def test_diff_returns_only_changed_rows(self):
        lb = Leaderboard()
        lb.register(["a01", "a02"])
        before = lb.standings()
        lb.apply_score("r1", "a02", 1, 50, 1)
        changed = Leaderboard.diff(lb.standings(), before)
        self.assertEqual({r["athlete_id"] for r in changed}, {"a01", "a02"})   # a01 dropped to rank 2
        self.assertEqual(Leaderboard.diff(lb.standings(), lb.standings()), [])

    def test_merge_is_order_insensitive(self):
        # One revision of one ride always has the same content, so the content is a function of (ride, rev).
        rng = random.Random(1)
        msgs = []
        for i in range(30):
            ride, rev = f"r{rng.randint(0, 6)}", rng.randint(1, 4)
            score = (sum(map(ord, ride)) * 7 + rev * 13) % 80 + 15
            msgs.append((ride, f"a0{int(ride[1:]) % 3 + 1}", rev, score, rev != 4))
        ref = None
        for _ in range(10):
            rng.shuffle(msgs)
            lb = Leaderboard()
            for rid, a, rev, s, v in msgs:
                lb.apply_score(rid, a, rev, s, 1, v)
            st = lb.standings()
            ref = ref or st
            self.assertEqual(st, ref)


class WindowTests(unittest.TestCase):
    def add(self, w, a, ts, **kw):
        return w.add(a, ts, kw.get("speed", 40.0), kw.get("hr", 120.0), kw.get("acc", 1.0))

    def test_counts_and_stats_are_exact(self):
        w = WindowAggregator(30_000, 20_000)
        for k, (sp, hr) in enumerate([(10.0, 100.0), (20.0, 110.5), (30.5, 120.0)]):
            self.assertEqual(w.add("a01", 1_800_000_000_000 + k * 500, sp, hr, 1.5), "ok")
        w.advance_watermark(1_800_000_000_000 + 30_000 + 20_000)
        (row,) = w.pop_closed()
        self.assertEqual(row["count"], 3)
        self.assertAlmostEqual(row["speed_mean"], 20.1667, places=3)
        self.assertEqual((row["speed_max"], row["hr_max"]), (30.5, 120.0))

    def test_window_stays_open_during_allowed_lateness(self):
        w = WindowAggregator(30_000, 20_000)
        self.add(w, "a01", 1_800_000_000_000)
        w.advance_watermark(1_800_000_000_000 + 49_999)
        self.assertEqual(w.pop_closed(), [])
        self.assertEqual(self.add(w, "a01", 1_800_000_000_500), "ok")
        w.advance_watermark(1_800_000_000_000 + 50_000)
        self.assertEqual(len(w.pop_closed()), 1)

    def test_late_and_duplicate_verdicts(self):
        w = WindowAggregator(30_000, 20_000)
        t = 1_800_000_000_000
        self.add(w, "a01", t)
        self.assertEqual(self.add(w, "a01", t), "dup")
        w.advance_watermark(t + 60_000)
        self.assertEqual(self.add(w, "a01", t + 500), "late")
        w.pop_closed()
        self.assertEqual(self.add(w, "a01", t), "dup")        # counted before the window closed
        self.assertEqual(self.add(w, "a01", t + 1000), "late")  # never counted

    def test_low_water_holds_back_open_windows(self):
        w = WindowAggregator(30_000, 20_000)
        t = 1_800_000_000_000
        w.add("a01", t, 1, 1, 1, src=(0, 100))
        w.add("a02", t, 1, 1, 1, src=(1, 50))
        self.assertEqual(w.low_water({0: 130, 1: 90, 2: 7}), {0: 100, 1: 50, 2: 7})
        w.advance_watermark(t + 50_000)
        w.pop_closed()
        self.assertEqual(w.low_water({0: 130, 1: 90}), {0: 130, 1: 90})


class EndToEndTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sc = H.sc_mod.build_scenario(PUBLIC_SEED, 10)
        cls.oracle_w, cls.oracle_late = cls.sc.expected_windows()

    def run_heat(self, **kw):
        return H.run(lambda: Engine(H.OUT), self.sc, **kw)

    def check(self, lb, win, late):
        got = [(r["athlete_id"], r["rank"], r["total_x10"], r["best_x10"])
               for r in sorted(lb.data.values(), key=lambda r: r["rank"])]
        exp = [(r["athlete_id"], r["rank"], r["total_x10"], r["best_x10"]) for r in self.sc.expected_final()]
        self.assertEqual(got, exp, "final leaderboard")
        counted = {(v["athlete_id"], v["window_start"] - H.T0): v["count"] for v in win.data.values() if v["count"]}
        self.assertEqual(counted, self.oracle_w, "window counts")
        late_keys = {(v["athlete_id"], v["ts"] - H.T0) for v in late.data.values()}
        self.assertEqual(late_keys, self.oracle_late, "late side output")
        self.assertEqual(sum(counted.values()) + len(late_keys), self.sc.counts()["telemetry_total"],
                         "conservation: counted + late must equal the readings sent")
        empty = [v for v in win.data.values() if v["count"] == 0]
        self.assertTrue(empty and all(v["athlete_id"] == self.sc.gap[0] for v in empty), "silent athlete -> empty row")

    def test_whole_heat_any_interleaving(self):
        for seed in (0, 1, 2):
            lb, win, late, _ = self.run_heat(interleave_seed=seed)
            self.check(lb, win, late)

    def test_crash_and_replay(self):
        """Crash at three moments; the second run reads the backlog in large batches (partitions drift apart)."""
        for crash_after in (400, 3000, 7000):
            lb, win, late, _ = self.run_heat(interleave_seed=3, crash_after=crash_after)
            self.check(lb, win, late)
            lb, win, late, _ = self.run_heat(interleave_seed=6, crash_after=crash_after, replay_jitter_ms=60_000, max_batch=500)
            self.check(lb, win, late)


if __name__ == "__main__":
    unittest.main()
