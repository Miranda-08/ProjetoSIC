"""Offline test harness (provided to students, not to be modified).

A tiny in-memory stand-in for Kafka. It reproduces the three properties the assignment depends on:
  * records are routed to partitions by murmur2(key) mod N, like Kafka's default partitioner;
  * order is guaranteed inside a partition but NOT across partitions: the consumer reads the partitions in
    random batches, and one partition may run up to `jitter_ms` ahead of another (controlled by a seed);
  * a consumer restarts from its last committed offsets, and anything it produced after the last
    flush is lost when it crashes.
It lets you run a whole heat through your Engine in a few seconds, without Docker.
"""
from __future__ import annotations

import random
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
for cand in (HERE.parent.parent / "simulator", HERE.parent.parent.parent / "student" / "simulator"):
    if (cand / "scenario.py").exists():
        sys.path.insert(0, str(cand))
        break
import scenario as sc_mod  # noqa: E402

T0 = 1_800_000_000_000          # a multiple of 30 000 ms: windows are aligned to the epoch
IDLE_MS = 2000                  # a partition with no record to read for this long is considered idle
PARTITIONS = {"telemetry": 4, "buoy": 1, "ride": 2, "control": 1}
OUT = {"leaderboard": "nazare.leaderboard", "windows": "nazare.metrics.window", "late": "nazare.telemetry.late"}


def murmur2(data: bytes) -> int:
    """Kafka's murmur2 (seed 0x9747b28c); validated against Kafka's own test vectors."""
    length, seed, m, r = len(data), 0x9747B28C, 0x5BD1E995, 24
    h = (seed ^ length) & 0xFFFFFFFF
    n4 = length // 4
    for i in range(n4):
        k = int.from_bytes(data[4 * i:4 * i + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    tail = length & ~3
    rem = length % 4
    if rem == 3:
        h ^= data[tail + 2] << 16
    if rem >= 2:
        h ^= data[tail + 1] << 8
    if rem >= 1:
        h ^= data[tail]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h


def partition_for(key: str, n: int) -> int:
    return (murmur2(key.encode()) & 0x7FFFFFFF) % n


class Sink:
    """Compacted-topic semantics: the last value per key wins."""
    def __init__(self):
        self.data: dict = {}
        self.history: list = []

    def put(self, key, value):
        self.data[key] = value
        self.history.append((key, value))


def build_logs(scenario, t0=T0):
    """Distribute the simulator's messages over partitions, in delivery order."""
    logs: dict = {}
    for m in scenario.messages(t0):
        kind = next(k for k, v in sc_mod.DEFAULT_TOPICS.items() if v == m["topic"])
        p = partition_for(m["key"], PARTITIONS[kind]) if PARTITIONS[kind] > 1 else 0
        logs.setdefault((kind, p), []).append((m["key"], m["value"], m["deliver_ms"]))
    return logs


def run(make_engine, scenario, *, interleave_seed=0, crash_after=None, t0=T0, max_batch=40, jitter_ms=3000, replay_jitter_ms=None, drain=False):
    """Run one heat through an engine. Returns (leaderboard_sink, window_sink, late_sink, engine_stats).

    make_engine(): returns a fresh Engine (called again after a simulated crash).
    crash_after:   number of consumed records after which the process dies in the middle of a batch.
    jitter_ms:     how far one partition may run ahead of another while the engine keeps up with the live stream.
    replay_jitter_ms: the same while it works through the backlog after a restart (default: jitter_ms). A backlog is
                   where partitions drift far apart, because each is read in large batches.
    drain:         close all remaining windows at the end. Off by default: a real engine has no "end of input",
                   so the watermark alone must close the last windows.
    """
    logs = build_logs(scenario, t0)
    lb, win, late = Sink(), Sink(), Sink()
    committed = {("telemetry", p): 0 for p in range(PARTITIONS["telemetry"])}
    committed[("buoy", 0)] = 0
    rng = random.Random(interleave_seed)
    crashed = False
    consumed_total = 0
    backlog_until = -1                             # records delivered before this time are backlog after a restart
    replay_jitter = jitter_ms if replay_jitter_ms is None else replay_jitter_ms

    def start():
        eng = make_engine()
        for q in range(PARTITIONS["telemetry"]):
            eng.add_source("telemetry", q)
        eng.add_source("buoy", 0)
        for v in win.data.values():                 # rebuild the closed-window registry
            eng.restore_window(v)
        pos = {}
        for (kind, p), log in logs.items():
            pos[(kind, p)] = committed.get((kind, p), 0) if kind in ("telemetry", "buoy") else 0
        return eng, pos

    eng, pos = start()
    pending: list = []                             # produced but not flushed
    while True:
        clock_srcs = [q for q in pos if q[0] in ("telemetry", "buoy") and pos[q] < len(logs[q])]
        frontier = min((logs[q][pos[q]][2] for q in clock_srcs), default=None)
        for q in pos:
            if q[0] in ("telemetry", "buoy"):
                # idle = caught up and silent: nothing to read now, and nothing within the next IDLE_MS
                # a partition with backlog is never idle; a live one is idle when it has nothing to read for IDLE_MS
                idle = pos[q] >= len(logs[q]) or (logs[q][pos[q]][2] > backlog_until
                                                  and logs[q][pos[q]][2] > frontier + IDLE_MS)
                pending += eng.set_idle(q[0], q[1], idle)
        live = [kp for kp in pos if pos[kp] < len(logs[kp])]
        if not live:
            break
        horizon = min(logs[q][pos[q]][2] for q in live) + (replay_jitter if min(logs[q][pos[q]][2] for q in live) <= backlog_until else jitter_ms)
        eligible = [q for q in live if logs[q][pos[q]][2] <= horizon]
        kp = rng.choice(eligible)
        kind, p = kp
        batch = logs[kp][pos[kp]: pos[kp] + rng.randint(1, max_batch)]
        batch = [b for b in batch if b[2] <= horizon]
        for i, (key, value, value_deliver) in enumerate(batch):
            out = eng.handle(kind, p, pos[kp] + i, key, value)
            pending += out
            consumed_total += 1
            if crash_after is not None and not crashed and consumed_total >= crash_after:
                crashed = True
                backlog_until = value_deliver
                pending = []                         # unflushed output is lost
                eng, pos = start()                   # restart from the committed offsets
                break
        else:
            pos[kp] += len(batch)
            # flush, then commit (at-least-once: commit only after the output is durable)
            for topic, key, value in pending:
                {OUT["leaderboard"]: lb, OUT["windows"]: win, OUT["late"]: late}[topic].put(key, value)
            pending = []
            nxt = {q: pos[("telemetry", q)] for q in range(PARTITIONS["telemetry"])}
            for q, off in eng.commit_offsets(nxt).items():
                committed[("telemetry", q)] = off
            committed[("buoy", 0)] = pos[("buoy", 0)]
    for topic, key, value in pending + (eng.drain() if drain else []):
        {OUT["leaderboard"]: lb, OUT["windows"]: win, OUT["late"]: late}[topic].put(key, value)
    return lb, win, late, eng.stats
