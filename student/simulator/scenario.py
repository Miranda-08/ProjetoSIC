#!/usr/bin/env python3
"""Deterministic scenario for the Nazare big-wave assignment (SIC 2026/27).

Everything here is synthetic. The numbers are plausible, not measured, and they carry no
empirical claim about real athletes, boards or sea states. Standard library only.

A scenario is a pure function of (seed, heat_minutes, heat_id). All times are offsets in
milliseconds from the heat start T0; the simulator adds the wall-clock T0 when it publishes.
Because the same inputs always give the same scenario, the expected final leaderboard can be
computed independently of the pipeline and used as a reference answer.

Message kinds
  telemetry  one reading per athlete every 500 ms (2 Hz); one athlete loses signal for 45 s
  ride       a score for one ride (revision 1), plus later revisions, duplicates and late arrivals
  buoy       sea state every 5 s; it keeps reporting after the heat so the event-time clock advances
  control    heat_start / heat_end

Built-in situations (assigned to different athletes by the seed, so they cannot be hard-coded):
  tie        two athletes finish on the same total; the tie-break rule decides
  void       one ride is declared void at revision 1
  revision   one ride is raised, another is voided by a later revision
  disorder   a revision is delivered BEFORE the revision it replaces
  severe     one athlete has a long wipeout with heart rate above 185 bpm
  gap        one athlete sends nothing for 45 s
  excursion  the buoy reports a short period of very high significant wave height
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

ATHLETE_IDS = [f"a{i:02d}" for i in range(1, 9)]

SOLO_PARTITION_ATHLETES = {"a08"}   # alone in its partition when telemetry has 4 partitions (see build_scenario)
TELEMETRY_PERIOD_MS = 500
BUOY_PERIOD_MS = 5_000
GRACE_MS = 60_000          # scores may arrive up to this long after the heat ends
BUOY_TAIL_MS = 100_000     # the buoy keeps reporting this long after the heat ends
TOW_MS = 20_000
COOL_DOWN_MS = 8_000
WIPEOUT_RECOVERY_MS = 10_000
GAP_MS = 45_000
MIN_HEAT_MINUTES = 5.0

LAT0, LON0 = 39.606, -9.085   # approximate position near Praia do Norte; used only for plausible-looking values

DEFAULT_TOPICS = {
    "telemetry": "nazare.athlete.telemetry",
    "ride": "nazare.ride.events",
    "buoy": "nazare.buoy.conditions",
    "control": "nazare.heat.control",
}


@dataclass
class Ride:
    ride_id: str
    athlete_id: str
    idx: int
    start_ms: int
    end_ms: int
    wave_height_m: float
    max_speed_kmh: float
    wipeout: bool
    wipeout_ms: int
    severe: bool
    score_x10: int            # revision-1 score
    status: str = "valid"     # revision-1 status


@dataclass
class ScoreEvent:
    ride_id: str
    athlete_id: str
    rev: int
    score_x10: int
    status: str
    ts_ms: int                # event time = end of the ride
    deliver_ms: int           # when the message reaches Kafka
    duplicate: bool = False


@dataclass
class Scenario:
    seed: int
    heat_id: str
    heat_ms: int
    athletes: list[str]
    rides: list[Ride] = field(default_factory=list)
    score_events: list[ScoreEvent] = field(default_factory=list)
    roles: dict = field(default_factory=dict)
    gap: tuple = (None, 0, 0)            # (athlete_id, start_ms, end_ms)
    telemetry: dict = field(default_factory=dict)   # athlete -> list of (ts_ms, deliver_ms, record), duplicates included
    telemetry_dups: dict = field(default_factory=dict)
    buoy: list = field(default_factory=list)        # list of (ts_ms, record)

    # ------------------------------------------------------------------ reference answers
    def final_rides(self) -> dict:
        """ride_id -> (athlete_id, score_x10, status) using the highest revision of each ride."""
        best: dict = {}
        for ev in self.score_events:
            cur = best.get(ev.ride_id)
            if cur is None or ev.rev > cur[0]:
                best[ev.ride_id] = (ev.rev, ev.athlete_id, ev.score_x10, ev.status)
        return {rid: (a, s, st) for rid, (_, a, s, st) in best.items()}

    def expected_final(self, best_n: int = 2) -> list[dict]:
        per: dict = {a: [] for a in self.athletes}
        for _, (a, score, status) in self.final_rides().items():
            if status == "valid":
                per[a].append(score)
        rows = []
        for a, scores in per.items():
            top = sorted(scores, reverse=True)[:best_n]
            rows.append({"athlete_id": a, "total_x10": sum(top), "best_x10": top[0] if top else 0,
                         "rides_counted": len(top)})
        rows.sort(key=lambda r: (-r["total_x10"], -r["best_x10"], r["athlete_id"]))
        for i, r in enumerate(rows, 1):
            r["rank"] = i
        return rows

    def expected_alerts(self) -> dict:
        severe = self.roles.get("severe")
        gap = self.gap[0]
        return {"signal_lost": [gap] if gap else [], "hr_sustained": [severe] if severe else [],
                "buoy_excursion": 1}

    def expected_windows(self, size_ms: int = 30_000, lateness_ms: int = 20_000):
        """Independent oracle for the window stage.

        Returns (windows, late): windows maps (athlete, window_start_offset_ms) -> number of readings that
        must be counted, late is the set of (athlete, ts_offset_ms) that must go to the late side output.
        The rule uses the ideal clock (watermark = delivery time). The real watermark trails it by at most
        a few seconds, and the delay classes of the simulator keep every record at least 5 s away from the
        decision boundary, so the oracle and a correct engine agree.
        """
        wins: dict = {}
        late = set()
        for a, rows in self.telemetry.items():
            seen = set()
            for ts, deliver, _ in rows:
                if ts in seen:
                    continue
                seen.add(ts)
                ws = ts - ts % size_ms
                if deliver >= ws + size_ms + lateness_ms:
                    late.add((a, ts))
                else:
                    wins[(a, ws)] = wins.get((a, ws), 0) + 1
        return wins, late

    def counts(self) -> dict:
        tele = {a: len(v) - self.telemetry_dups[a] for a, v in self.telemetry.items()}
        unique_events = [e for e in self.score_events if not e.duplicate]
        return {
            "telemetry_per_athlete": tele,
            "telemetry_total": sum(tele.values()),
            "telemetry_duplicates": sum(self.telemetry_dups.values()),
            "buoy": len(self.buoy),
            "rides": len(self.rides),
            "ride_messages_unique": len(unique_events),
            "ride_messages_duplicates": sum(1 for e in self.score_events if e.duplicate),
            "ride_messages_total": len(self.score_events),
        }

    # ------------------------------------------------------------------ message stream
    def messages(self, t0_ms: int, topics: dict | None = None) -> list[dict]:
        """All messages of the run, sorted by delivery time. Keys and values as sent to Kafka."""
        tp = {**DEFAULT_TOPICS, **(topics or {})}
        out: list[dict] = []
        seq = 0

        def add(deliver_ms, topic, key, value):
            nonlocal seq
            out.append({"deliver_ms": deliver_ms, "seq": seq, "topic": topic, "key": key, "value": value})
            seq += 1

        add(0, tp["control"], self.heat_id, {
            "event": "heat_start", "ts": t0_ms, "heat_id": self.heat_id,
            "heat_end_ts": t0_ms + self.heat_ms, "athletes": self.athletes})
        add(self.heat_ms, tp["control"], self.heat_id, {
            "event": "heat_end", "ts": t0_ms + self.heat_ms, "heat_id": self.heat_id,
            "heat_end_ts": t0_ms + self.heat_ms})
        for a, rows in self.telemetry.items():
            for ts_ms, deliver_ms, rec in rows:
                add(deliver_ms, tp["telemetry"], a, {**rec, "ts": t0_ms + ts_ms})
        for ts_ms, rec in self.buoy:
            add(ts_ms, tp["buoy"], rec["buoy_id"], {**rec, "ts": t0_ms + ts_ms})
        by_ride = {r.ride_id: r for r in self.rides}
        for ev in self.score_events:
            ride = by_ride[ev.ride_id]
            add(ev.deliver_ms, tp["ride"], ev.athlete_id, {
                "event": "ride_scored", "ts": t0_ms + ev.ts_ms, "heat_id": self.heat_id,
                "athlete_id": ev.athlete_id, "ride_id": ev.ride_id, "rev": ev.rev,
                "status": ev.status, "score_x10": ev.score_x10, "wave_height_m": ride.wave_height_m})
        out.sort(key=lambda m: (m["deliver_ms"], m["seq"]))
        return out


# ---------------------------------------------------------------------------------------------
def _smoothstep(x: float) -> float:
    x = max(0.0, min(1.0, x))
    return x * x * (3 - 2 * x)


def _clamp(x, lo, hi):
    return max(lo, min(hi, x))


def _build_rides(seed: int, aid: str, heat_ms: int) -> list[Ride]:
    rng = random.Random(f"{seed}:{aid}:rides")
    n = int(_clamp(round(heat_ms / 60000 / 4) + rng.randint(-1, 1), 3, 7))
    lo, hi = 0.06 * heat_ms, 0.94 * heat_ms
    width = (hi - lo) / n
    rides = []
    for i in range(n):
        length = int(rng.uniform(25, 40) * 1000)
        wipeout = rng.random() < 0.30
        wipeout_ms = int(rng.uniform(8, 14) * 1000) if wipeout else 0
        tail = wipeout_ms + (WIPEOUT_RECOVERY_MS if wipeout else COOL_DOWN_MS)
        slack = max(0.0, width - (length + tail + TOW_MS))
        start = int(lo + i * width + TOW_MS + rng.uniform(0, slack))
        height = round(rng.uniform(10.0, 26.0), 1)
        speed = round(_clamp(45 + 1.2 * (height - 10) + rng.gauss(0, 3), 30, 80), 1)
        base = 3.0 + 0.30 * (height - 10) + 0.04 * (speed - 45) + rng.gauss(0, 0.7) - (1.2 if wipeout else 0.0)
        score = int(round(_clamp(base, 1.0, 9.8) * 10))
        rides.append(Ride(f"{aid}-R{i + 1}", aid, i, start, start + length, height, speed, wipeout,
                          wipeout_ms, False, score))
    return rides


def _delay_ms(rng: random.Random) -> int:
    u = rng.random()
    if u < 0.80:
        return int(rng.uniform(1, 6) * 1000)
    if u < 0.97:
        return int(rng.uniform(8, 25) * 1000)
    return int(rng.uniform(40, 55) * 1000)


def _phase_at(rides: list[Ride], t: int):
    """Return (phase, ride, ms since the phase started)."""
    for r in rides:
        if r.start_ms - TOW_MS <= t < r.start_ms:
            return "tow", r, t - (r.start_ms - TOW_MS)
        if r.start_ms <= t < r.end_ms:
            return "ride", r, t - r.start_ms
        if r.wipeout:
            if r.end_ms <= t < r.end_ms + r.wipeout_ms:
                return "wipeout", r, t - r.end_ms
            if r.end_ms + r.wipeout_ms <= t < r.end_ms + r.wipeout_ms + WIPEOUT_RECOVERY_MS:
                return "recovery", r, t - (r.end_ms + r.wipeout_ms)
        elif r.end_ms <= t < r.end_ms + COOL_DOWN_MS:
            return "recovery", r, t - r.end_ms
    return "waiting", None, 0


def _reading(rng, phase, ride, tau, t, ai):
    if phase == "waiting":
        speed = 1.5 + abs(rng.gauss(0, 1.0))
        hr = 96 + 6 * math.sin(t / 20000 + ai) + rng.gauss(0, 1.5)
        acc = 1.0 + abs(rng.gauss(0, 0.05))
    elif phase == "tow":
        speed = 32 + 6 * math.sin(t / 3000) + rng.gauss(0, 1.0)
        hr = 118 + 14 * tau / TOW_MS + rng.gauss(0, 1.5)
        acc = 1.05 + abs(rng.gauss(0, 0.08))
    elif phase == "ride":
        frac = tau / max(1, ride.end_ms - ride.start_ms)
        speed = ride.max_speed_kmh * _smoothstep(frac / 0.25) * (1 - 0.15 * frac) + rng.gauss(0, 1.2)
        hr = 140 + 22 * frac + rng.gauss(0, 2.0)
        acc = 1.4 + 0.8 * math.sin(tau / 700) + rng.gauss(0, 0.1)
    elif phase == "wipeout":
        speed = ride.max_speed_kmh * 0.85 * math.exp(-tau / 2000) + abs(rng.gauss(0, 0.3))
        if ride.severe:
            hr = max(187.0, 192 + rng.gauss(0, 1.5))
            acc = 1 + 9.0 * math.exp(-tau / 1200) + rng.gauss(0, 0.2)
        else:
            hr = min(182.0, 168 + 10 * (1 - math.exp(-tau / 3000)) + rng.gauss(0, 1.5))
            acc = 1 + 6.5 * math.exp(-tau / 1200) + rng.gauss(0, 0.2)
    else:  # recovery
        hr0 = 192.0 if ride.severe else 176.0
        k = math.exp(-tau / 6000)
        hr = hr0 * k + 112 * (1 - k) + rng.gauss(0, 1.5)
        speed = 1.0 + abs(rng.gauss(0, 0.5))
        acc = 1.0 + abs(rng.gauss(0, 0.05))
    lat = LAT0 + 0.0006 * math.sin(t / 60000 + ai) + rng.gauss(0, 0.00001)
    lon = LON0 + 0.0008 * math.cos(t / 45000 + ai) + rng.gauss(0, 0.00001)
    return {"speed_kmh": round(max(0.0, speed), 2), "hr_bpm": round(hr, 1), "accel_g": round(max(0.0, acc), 2),
            "lat": round(lat, 6), "lon": round(lon, 6)}


def build_scenario(seed: int = 2026, heat_minutes: float = 10.0, heat_id: str = "H1") -> Scenario:
    if heat_minutes < MIN_HEAT_MINUTES:
        raise ValueError(f"heat_minutes must be at least {MIN_HEAT_MINUTES}")
    heat_ms = int(heat_minutes * 60_000)
    athletes = list(ATHLETE_IDS)
    sc = Scenario(seed=seed, heat_id=heat_id, heat_ms=heat_ms, athletes=athletes)

    rides_by_a = {a: _build_rides(seed, a, heat_ms) for a in athletes}

    # ---- roles: eight athletes, eight situations, assigned by the seed
    picks = random.Random(f"{seed}:roles").sample(athletes, 8)
    roles = dict(zip(["tie_hi", "tie_lo", "void", "raise", "void_rev", "disorder", "severe", "gap"], picks))
    # With 4 telemetry partitions, a08 is alone in its partition (murmur2 key hash). If it fell silent, its partition
    # would produce no event time for 45 s and hold the watermark back. The scenario therefore never silences it.
    if roles["gap"] in SOLO_PARTITION_ATHLETES:
        other = next(r for r, a in roles.items() if a not in SOLO_PARTITION_ATHLETES and r != "gap")
        roles["gap"], roles[other] = roles[other], roles["gap"]
    sc.roles = roles

    # tie: same total (150), different best ride, so the tie-break decides (hi has the higher best ride)
    for aid, pair in ((roles["tie_hi"], (80, 70)), (roles["tie_lo"], (75, 75))):
        rs = rides_by_a[aid]
        rs[0].score_x10, rs[1].score_x10 = pair
        for r in rs[2:]:
            r.score_x10 = min(r.score_x10, 60)
    rides_by_a[roles["void"]][0].status = "void"
    rides_by_a[roles["void"]][0].score_x10 = 0
    sev = rides_by_a[roles["severe"]][1]
    sev.wipeout, sev.severe, sev.wipeout_ms = True, True, 12_000

    # ---- score events (revision 1, revisions, disorder, duplicates)
    rng_ev = random.Random(f"{seed}:events")
    events: list[ScoreEvent] = []

    def ev(ride, rev, score, status, deliver):
        events.append(ScoreEvent(ride.ride_id, ride.athlete_id, rev, score, status, ride.end_ms, deliver))

    for a in athletes:
        for r in rides_by_a[a]:
            sc.rides.append(r)
            rng_d = random.Random(f"{seed}:{r.ride_id}:delay")
            special = a in (roles["raise"], roles["void_rev"], roles["disorder"])
            d1 = int(rng_d.uniform(1, 6) * 1000) if special else _delay_ms(rng_d)
            if a == roles["disorder"] and r.idx == 1:
                d1 = 48_000                                  # revision 1 arrives late ...
            ev(r, 1, r.score_x10, r.status, r.end_ms + d1)
            if a == roles["raise"] and r.idx == len(rides_by_a[a]) - 1:
                ev(r, 2, min(98, r.score_x10 + 15), "valid", r.end_ms + rng_ev.randint(25_000, 45_000))
            if a == roles["void_rev"] and r.idx == 0:
                ev(r, 2, 0, "void", r.end_ms + rng_ev.randint(25_000, 45_000))
            if a == roles["disorder"] and r.idx == 1:
                ev(r, 2, max(10, r.score_x10 - 12), "valid", r.end_ms + 20_000)   # ... after revision 2
    for e in list(events):
        if rng_ev.random() < 0.06:
            events.append(ScoreEvent(e.ride_id, e.athlete_id, e.rev, e.score_x10, e.status, e.ts_ms,
                                     e.deliver_ms + rng_ev.randint(1_000, 3_000), duplicate=True))
    events.sort(key=lambda e: (e.deliver_ms, e.ride_id, e.rev))
    sc.score_events = events

    # ---- telemetry
    gap_a = roles["gap"]
    gap_start = int(0.48 * heat_ms) // 30_000 * 30_000     # aligned to the 30 s window grid, so one window is empty
    sc.gap = (gap_a, gap_start, gap_start + GAP_MS)
    n_ticks = heat_ms // TELEMETRY_PERIOD_MS
    for ai, a in enumerate(athletes):
        rng = random.Random(f"{seed}:{a}:telemetry")
        rng_late = random.Random(f"{seed}:{a}:late")
        rng_dup = random.Random(f"{seed}:{a}:dup")
        rows, dups = [], []
        for k in range(n_ticks):
            t = k * TELEMETRY_PERIOD_MS
            phase, ride, tau = _phase_at(rides_by_a[a], t)
            rec = _reading(rng, phase, ride, tau, t, ai)       # always draw, so the gap does not shift the stream
            u = rng_late.random()
            delay = rng_late.randint(60_000, 75_000) if u < 0.004 else rng_late.randint(2_000, 12_000) if u < 0.034 else 0
            if a == gap_a and gap_start <= t < gap_start + GAP_MS:
                continue
            rec.update({"heat_id": heat_id, "athlete_id": a, "phase": phase})
            rows.append((t, t + delay, rec))
            if rng_dup.random() < 0.003:                      # producer retry: the same reading delivered twice
                dups.append((t, t + delay + rng_dup.randint(1_000, 2_000), dict(rec)))
        sc.telemetry[a] = sorted(rows + dups, key=lambda r: (r[1], r[0]))
        sc.telemetry_dups[a] = len(dups)

    # ---- buoy
    rng_b = random.Random(f"{seed}:buoy")
    ex0 = int(0.62 * heat_ms) // BUOY_PERIOD_MS * BUOY_PERIOD_MS
    for k in range((heat_ms + BUOY_TAIL_MS) // BUOY_PERIOD_MS + 1):
        t = k * BUOY_PERIOD_MS
        bump = 0.0
        if ex0 <= t < ex0 + 40_000:
            x = t - ex0
            bump = 5.0 * (x / 5_000 if x < 5_000 else 1.0 if x < 35_000 else (40_000 - x) / 5_000)
        hs = 5.6 + 0.6 * math.sin(2 * math.pi * t / 240_000) + rng_b.gauss(0, 0.08) + bump
        sc.buoy.append((t, {"buoy_id": "b01", "hs_m": round(hs, 2), "tp_s": round(17 + rng_b.gauss(0, 0.4), 1),
                            "wind_kn": round(12 + rng_b.gauss(0, 1.5), 1),
                            "water_temp_c": round(15.2 + rng_b.gauss(0, 0.05), 2)}))
    return sc


if __name__ == "__main__":
    import json
    import sys

    s = build_scenario(int(sys.argv[1]) if len(sys.argv) > 1 else 2026,
                       float(sys.argv[2]) if len(sys.argv) > 2 else 10.0)
    print(json.dumps({"roles": s.roles, "gap": s.gap, "counts": s.counts(), "expected_final": s.expected_final()},
                     indent=2))
