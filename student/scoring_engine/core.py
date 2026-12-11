"""Scoring engine - stream-processing building blocks.

Two classes, no Kafka and no I/O. Everything here is testable with `python -m unittest`.
"""
from __future__ import annotations

SLOT_MS = 500          # telemetry period; one bit of the window mask per slot
SPEED_SCALE = 100      # speed_kmh has 2 decimals  -> integer arithmetic only (D12)
HR_SCALE = 10          # hr_bpm has 1 decimal
ACC_SCALE = 100        # accel_g has 2 decimals


class Leaderboard:
    """Standing of each athlete = sum of the `best_n` highest VALID final ride scores.

    Order-insensitive, idempotent merge keyed by ride_id (highest rev wins, D5).
    Scores are integers in tenths of a point (score_x10 = 84 means 8.4).
    """

    def __init__(self, best_n: int = 2, athletes=()):
        self.best_n = best_n
        self.athletes: set[str] = set(athletes)
        self.rides: dict[str, dict] = {}

    def register(self, athletes) -> None:
        """Make athletes appear in the standings even before their first scored ride."""
        self.athletes.update(athletes)

    def apply_score(self, ride_id: str, athlete_id: str, rev: int, score_x10: int, event_ts_ms: int,
                    valid: bool = True) -> bool:
        """Merge one message. Return True only if the state changed. A void ride (valid=False) counts as 0 and
        is excluded from `rides_counted`."""
        self.athletes.add(athlete_id)
        cur = self.rides.get(ride_id)
        if cur is not None and cur["rev"] >= rev:
            return False
        self.rides[ride_id] = {
            "rev": int(rev),
            "athlete_id": athlete_id,
            "score_x10": int(score_x10),
            "event_ts_ms": int(event_ts_ms),
            "valid": bool(valid),
        }
        return True

    def standings(self) -> list[dict]:
        """Rows sorted by (-total_x10, -best_x10, athlete_id). Each row:
        {"athlete_id", "total_x10", "best_x10", "rides_counted", "rank"}  (rank starts at 1, unique)."""
        per_athlete: dict[str, list[int]] = {a: [] for a in self.athletes}
        for r in self.rides.values():
            if r["valid"]:
                per_athlete.setdefault(r["athlete_id"], []).append(r["score_x10"])

        rows = []
        for athlete_id, scores in per_athlete.items():
            top = sorted(scores, reverse=True)[:self.best_n]
            rows.append({
                "athlete_id": athlete_id,
                "total_x10": sum(top),
                "best_x10": top[0] if top else 0,
                "rides_counted": len(top),
            })

        rows.sort(key=lambda r: (-r["total_x10"], -r["best_x10"], r["athlete_id"]))
        for rank, row in enumerate(rows, 1):
            row["rank"] = rank
        return rows

    @staticmethod
    def diff(current: list[dict], previous: list[dict]) -> list[dict]:
        """Rows of `current` that are new or different from `previous` (matched by athlete_id)."""
        prev_by_id = {r["athlete_id"]: r for r in previous}
        return [r for r in current if prev_by_id.get(r["athlete_id"]) != r]


class WindowAggregator:
    """Tumbling event-time windows per athlete, driven by a watermark.

    Note: `main.py` reads `self.watermark` and `self.open` for periodic logging.
    """

    def __init__(self, size_ms: int = 30_000, allowed_lateness_ms: int = 20_000, expected=(), empty_until=None):
        self.size_ms = size_ms
        self.allowed_lateness_ms = allowed_lateness_ms
        self.expected: set[str] = set(expected)
        self.empty_from: int | None = None
        self.empty_until: int | None = empty_until
        self._next_empty_ws: int | None = None

        self.watermark: int | None = None
        self.open: dict[tuple[str, int], dict] = {}
        self.closed: dict[tuple[str, int], int] = {}

    def configure_heat(self, athletes, start_ts_ms: int, end_ts_ms: int) -> None:
        """Set expected athletes and heat boundaries without clearing restored closed windows."""
        self.expected.update(athletes)
        self.empty_from = int(start_ts_ms)
        self.empty_until = int(end_ts_ms)
        if self._next_empty_ws is None:
            self._next_empty_ws = int(start_ts_ms)

    def add(self, athlete_id, ts_ms, speed_kmh, hr_bpm, accel_g, src=None, partition_wm=None) -> str:
        """src = (partition, offset) of the Kafka record; used by low_water(). Return 'ok' | 'late' | 'dup'."""
        
        ts_ms = int(ts_ms)
        ws = ts_ms - (ts_ms % self.size_ms)
        we = ws + self.size_ms
        slot = (ts_ms - ws) // SLOT_MS
        bit = 1 << slot
        key = (athlete_id, ws)

        # 1. Janela ja fechada (inclui janelas restauradas apos crash)
        if key in self.closed:
            return "dup" if (self.closed[key] & bit) else "late"

        # 2. Leitura ja contada numa janela ainda aberta
        win = self.open.get(key)
        if win is not None and (win["mask"] & bit):
            return "dup"

        # 3. Janela ja ultrapassada pelo watermark global ou pelo relogio da propria particao -> atrasada
        eff_wm = self.watermark
        if partition_wm is not None and (eff_wm is None or partition_wm > eff_wm):
            eff_wm = partition_wm
        if eff_wm is not None and eff_wm >= we + self.allowed_lateness_ms:
            return "late"

        # 4. Contabilizar com aritmetica inteira (deterministica, D12)
        sp_i = round(float(speed_kmh) * SPEED_SCALE)
        hr_i = round(float(hr_bpm) * HR_SCALE)
        ac_i = round(float(accel_g) * ACC_SCALE)

        if win is None:
            win = {
                "mask": 0,
                "count": 0,
                "speed_sum": 0,
                "speed_max": sp_i,
                "hr_sum": 0,
                "hr_max": hr_i,
                "accel_max": ac_i,
                "min_offsets": {},
            }
            self.open[key] = win

        win["mask"] |= bit
        win["count"] += 1
        win["speed_sum"] += sp_i
        if sp_i > win["speed_max"]:
            win["speed_max"] = sp_i
        win["hr_sum"] += hr_i
        if hr_i > win["hr_max"]:
            win["hr_max"] = hr_i
        if ac_i > win["accel_max"]:
            win["accel_max"] = ac_i

        if src is not None:
            part, off = src
            prev = win["min_offsets"].get(part)
            if prev is None or off < prev:
                win["min_offsets"][part] = off

        return "ok"

    def advance_watermark(self, ts_ms: int) -> None:
        ts_ms = int(ts_ms)
        if self.watermark is None or ts_ms > self.watermark:
            self.watermark = ts_ms

    def pop_closed(self, flush: bool = False) -> list[dict]:
        """Close every window the watermark has passed (all windows if flush=True)."""
        rows: list[dict] = []
        closed_ws: set[int] = set()

        ready = [
            key for key in self.open
            if flush or (
                self.watermark is not None
                and self.watermark >= key[1] + self.size_ms + self.allowed_lateness_ms
            )
        ]

        for key in ready:
            athlete_id, ws = key
            win = self.open.pop(key)
            self.closed[key] = win["mask"]
            closed_ws.add(ws)
            cnt = win["count"]
            rows.append({
                "athlete_id": athlete_id,
                "window_start": ws,
                "window_end": ws + self.size_ms,
                "count": cnt,
                "speed_mean": round(win["speed_sum"] / (cnt * SPEED_SCALE), 4),
                "speed_max": win["speed_max"] / SPEED_SCALE,
                "hr_mean": round(win["hr_sum"] / (cnt * HR_SCALE), 4),
                "hr_max": win["hr_max"] / HR_SCALE,
                "accel_max": win["accel_max"] / ACC_SCALE,
                "mask": format(win["mask"], "x"),
            })

        # Emitir janelas vazias (count = 0) para atletas silenciosos dentro do heat (D11)
        if self.expected:
            if self.empty_from is not None and self.empty_until is not None:
                ws = self._next_empty_ws if self._next_empty_ws is not None else self.empty_from
                while ws < self.empty_until:
                    if not flush and (
                        self.watermark is None
                        or self.watermark < ws + self.size_ms + self.allowed_lateness_ms
                    ):
                        break
                    for athlete_id in self.expected:
                        if (athlete_id, ws) not in self.closed:
                            self.closed[(athlete_id, ws)] = 0
                            rows.append(self._empty_row(athlete_id, ws))
                    ws += self.size_ms
                self._next_empty_ws = ws
            else:
                for ws in sorted(closed_ws):
                    if self.empty_until is not None and ws >= self.empty_until:
                        continue
                    for athlete_id in self.expected:
                        if (athlete_id, ws) not in self.closed:
                            self.closed[(athlete_id, ws)] = 0
                            rows.append(self._empty_row(athlete_id, ws))

        rows.sort(key=lambda r: (r["window_start"], r["athlete_id"]))
        return rows

    def _empty_row(self, athlete_id: str, ws: int) -> dict:
        return {
            "athlete_id": athlete_id,
            "window_start": ws,
            "window_end": ws + self.size_ms,
            "count": 0,
            "speed_mean": 0.0,
            "speed_max": 0.0,
            "hr_mean": 0.0,
            "hr_max": 0.0,
            "accel_max": 0.0,
            "mask": "0",
        }

    def restore_closed(self, athlete_id: str, window_start: int, mask_hex: str) -> None:
        """Re-register a window that was emitted before a restart."""
        self.closed[(athlete_id, int(window_start))] = int(mask_hex, 16)

    def low_water(self, next_offsets: dict) -> dict:
        """For each partition in next_offsets, the offset that may be committed without losing records that
        still belong to an open window."""
        res = dict(next_offsets)
        for win in self.open.values():
            for part, off in win["min_offsets"].items():
                if part in res and off < res[part]:
                    res[part] = off
        return res