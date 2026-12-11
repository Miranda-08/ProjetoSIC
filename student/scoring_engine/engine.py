"""Scoring engine - the processing logic, independent of Kafka.

main.py moves bytes between Kafka and Engine.handle(); tests/harness.py feeds the same class from an
in-memory broker. Do not import Kafka here.
"""
from __future__ import annotations

from core import Leaderboard, WindowAggregator

T_TELEMETRY, T_BUOY, T_RIDE, T_CONTROL = "telemetry", "buoy", "ride", "control"


class Engine:
    def __init__(self, out_topics: dict, best_n: int = 2, window_ms: int = 30_000, lateness_ms: int = 20_000):
        """out_topics has the keys 'leaderboard', 'windows' and 'late' (topic names)."""
        self.out = out_topics
        self.stats = {"ok": 0, "late": 0, "dup": 0, "ride_applied": 0, "ride_ignored": 0}
        self.lb = Leaderboard(best_n=best_n)
        self.win = WindowAggregator(size_ms=window_ms, allowed_lateness_ms=lateness_ms)
        self.prev_standings: list[dict] = []
        self.heat_id: str | None = None

        # Estado do relogio por particao de entrada (telemetry + buoy): (kind, partition) -> max_ts / idle
        self._max_ts: dict[tuple[str, int], int | None] = {}
        self._idle: dict[tuple[str, int], bool] = {}

    # ---- event-time clock ---------------------------------------------------------------------
    def add_source(self, kind: str, partition: int) -> None:
        """Register an input partition that contributes to the watermark."""
        src = (kind, partition)
        self._max_ts.setdefault(src, None)
        self._idle.setdefault(src, False)

    def _advance_source(self, kind: str, partition: int, ts_ms: int) -> None:
        src = (kind, partition)
        self._idle[src] = False
        cur = self._max_ts.get(src)
        if cur is None or ts_ms > cur:
            self._max_ts[src] = ts_ms
        self._update_watermark()

    def _update_watermark(self) -> None:
        active_ts: list[int] = []
        for src, is_idle in self._idle.items():
            if is_idle:
                continue
            ts = self._max_ts.get(src)
            if ts is None:
                return  # particao ativa ainda sem dados: nao deixar o watermark fugir (D4)
            active_ts.append(ts)
        if active_ts:
            self.win.advance_watermark(min(active_ts))

    def _emit_closed(self, flush: bool = False) -> list[tuple]:
        out: list[tuple] = []
        for row in self.win.pop_closed(flush=flush):
            key = f"{row['athlete_id']}|{row['window_start']}"
            out.append((self.out["windows"], key, {"heat_id": self.heat_id, **row}))
        return out

    def set_idle(self, kind: str, partition: int, idle: bool) -> list[tuple]:
        """Mark a partition idle (caught up with the log and silent) or active again."""
        src = (kind, partition)
        if src not in self._idle:
            self.add_source(kind, partition)
        self._idle[src] = bool(idle)
        self._update_watermark()
        return self._emit_closed()

    def restore_window(self, value: dict) -> None:
        """Called at start-up once per record found on the windows topic."""
        if self.heat_id is None and value.get("heat_id") is not None:
            self.heat_id = value["heat_id"]
        self.win.restore_closed(value["athlete_id"], int(value["window_start"]), str(value.get("mask", "0")))

    def handle(self, kind: str, partition: int, offset: int, key, v: dict) -> list[tuple]:
        """Process one input record and return the records to publish as (topic, key, value) tuples."""
        out: list[tuple] = []

        if v.get("heat_id") is not None and self.heat_id is None:
            self.heat_id = v["heat_id"]

        if kind == T_CONTROL:
            if v.get("event") == "heat_start":
                self.heat_id = v["heat_id"]
                athletes = v.get("athletes", [])
                self.lb.register(athletes)
                self.win.configure_heat(athletes, int(v["ts"]), int(v["heat_end_ts"]))

        elif kind == T_TELEMETRY:
            ts = int(v["ts"])
            athlete_id = v["athlete_id"]
            self._advance_source(T_TELEMETRY, partition, ts)
            verdict = self.win.add(
                athlete_id,
                ts,
                v["speed_kmh"],
                v["hr_bpm"],
                v["accel_g"],
                src=(partition, offset),
                partition_wm=self._max_ts[(T_TELEMETRY, partition)],
            )
            self.stats[verdict] += 1
            if verdict == "late":
                out.append((
                    self.out["late"],
                    f"{athlete_id}|{ts}",
                    {"heat_id": v.get("heat_id", self.heat_id), "athlete_id": athlete_id, "ts": ts, "reason": "late"},
                ))

        elif kind == T_BUOY:
            self._advance_source(T_BUOY, partition, int(v["ts"]))

        elif kind == T_RIDE:
            changed = self.lb.apply_score(
                ride_id=v["ride_id"],
                athlete_id=v["athlete_id"],
                rev=int(v["rev"]),
                score_x10=int(v["score_x10"]),
                event_ts_ms=int(v["ts"]),
                valid=(v.get("status") == "valid"),
            )
            if changed:
                self.stats["ride_applied"] += 1
                cur = self.lb.standings()
                for row in Leaderboard.diff(cur, self.prev_standings):
                    out.append((
                        self.out["leaderboard"],
                        row["athlete_id"],
                        {"heat_id": v.get("heat_id", self.heat_id), **row},
                    ))
                self.prev_standings = cur
            else:
                self.stats["ride_ignored"] += 1

        out.extend(self._emit_closed())
        return out

    def drain(self) -> list[tuple]:
        """Close everything. Only used by offline runs that reach the end of the input."""
        return self._emit_closed(flush=True)

    def commit_offsets(self, next_offsets: dict) -> dict:
        return self.win.low_water(next_offsets)