#!/usr/bin/env python3
"""Pipeline verification: compares what Kafka, InfluxDB and the webhook hold with the reference results.

  docker compose --profile tools run --rm verify --seed 2026

The reference results are computed from the seed alone (scenario.py), never from your pipeline, so a pipeline
that is correct passes and one that is wrong cannot "agree with itself".  Exit code 0 = every HARD check passed.

Checks
  K1 leaderboard topic (last value per key)    == expected final standings
  K2 window topic, counted readings per window == expected
  K3 late topic                                == expected set of late readings
  K4 conservation in Kafka:  sum(window count) + late == unique readings sent
  I1 InfluxDB athlete_telemetry rows           == unique readings sent
  I2 conservation in InfluxDB: sum(count) + late rows == unique readings sent
  I3 InfluxDB leaderboard (latest row per athlete) == expected final standings
  A1 webhook received an alert mentioning the silent athlete        (soft: payload format not yet confirmed)
  A2 webhook received an alert mentioning the athlete with high HR  (soft)
  A3 webhook received a sea-state alert                             (soft)
  G1 Grafana has the provisioned dashboard "nazare-heat" with at least 4 panels that carry a query  (soft)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    import scenario as sc_mod
except ImportError:                     # running from the repository layout
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "simulator"))
    import scenario as sc_mod

TOPICS = {"leaderboard": "nazare.leaderboard", "windows": "nazare.metrics.window", "late": "nazare.telemetry.late",
          "control": "nazare.heat.control"}


# ------------------------------------------------------------------------------------------ pure logic
def last_per_key(records):
    out = {}
    for key, value in records:
        out[key] = value
    return out


def collapse(name, records):
    """Reduce the (key, value) records of one topic to what the checks need.
    Compacted topics: the last value per key. The control topic is NOT compacted and carries heat_start and
    heat_end under the same key (the heat id), so every record is kept, in order."""
    if name == "control":
        return {i: value for i, (_, value) in enumerate(records)}
    return last_per_key(records)


def standings_view(rows):
    return [(r["athlete_id"], int(r["rank"]), int(r["total_x10"]), int(r["best_x10"]))
            for r in sorted(rows, key=lambda r: int(r["rank"]))]


def evaluate(scenario, t0, kafka, influx, alerts_text, dashboard=None):
    """kafka: {'leaderboard','windows','late'} -> dict key->value (last per key).
    influx: {'telemetry_rows','window_sum','late_rows','leaderboard'} or None.  Returns a list of check dicts."""
    unique = scenario.counts()["telemetry_total"]
    exp_final = [(r["athlete_id"], r["rank"], r["total_x10"], r["best_x10"]) for r in scenario.expected_final()]
    exp_w, exp_late = scenario.expected_windows()
    checks = []

    def add(cid, ok, detail, soft=False):
        checks.append({"id": cid, "ok": bool(ok), "detail": detail, "soft": soft})

    add("K1", standings_view(kafka["leaderboard"].values()) == exp_final,
        f"{len(kafka['leaderboard'])} rows on the leaderboard topic, expected {len(exp_final)}")
    got_w = {(v["athlete_id"], int(v["window_start"]) - t0): int(v["count"]) for v in kafka["windows"].values()
             if int(v["count"]) > 0}
    wrong = [k for k in set(got_w) | set(exp_w) if got_w.get(k) != exp_w.get(k)]
    add("K2", not wrong, f"{len(got_w)} counted windows, {len(wrong)} differ from the reference")
    got_late = {(v["athlete_id"], int(v["ts"]) - t0) for v in kafka["late"].values()}
    add("K3", got_late == exp_late,
        f"{len(got_late)} late readings, reference {len(exp_late)}, symmetric difference {len(got_late ^ exp_late)}")
    total = sum(got_w.values()) + len(got_late)
    add("K4", total == unique, f"counted {sum(got_w.values())} + late {len(got_late)} = {total}, sent {unique}")
    if influx is not None:
        add("I1", influx["telemetry_rows"] == unique, f"{influx['telemetry_rows']} rows, expected {unique}")
        t2 = influx["window_sum"] + influx["late_rows"]
        add("I2", t2 == unique, f"window sum {influx['window_sum']} + late {influx['late_rows']} = {t2}, sent {unique}")
        add("I3", standings_view(influx["leaderboard"]) == exp_final, "latest leaderboard row per athlete")
    if alerts_text is not None:
        a = scenario.expected_alerts()
        low = alerts_text.lower()
        add("A1", bool(a["signal_lost"]) and a["signal_lost"][0] in alerts_text, "alert for " + str(a["signal_lost"]), True)
        add("A2", bool(a["hr_sustained"]) and a["hr_sustained"][0] in alerts_text, "alert for " + str(a["hr_sustained"]), True)
        add("A3", "hs_m" in low or "buoy" in low, "sea-state alert", True)
    if dashboard is not None:
        add("G1", dashboard["found"] and dashboard["panels_with_query"] >= 4,
            f"dashboard found: {dashboard['found']}, {dashboard['panels']} panels, {dashboard['panels_with_query']} with a query", True)
    return checks


# ------------------------------------------------------------------------------------------ I/O
def read_topics(bootstrap):
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                      value_deserializer=lambda b: json.loads(b), key_deserializer=lambda b: b.decode() if b else None)
    out = {}
    for name, topic in TOPICS.items():
        tps = [TopicPartition(topic, p) for p in sorted(c.partitions_for_topic(topic) or [])]
        c.assign(tps)
        c.seek_to_beginning(*tps)
        end = c.end_offsets(tps)
        recs = []
        while any(c.position(tp) < end[tp] for tp in tps):
            for _, batch in c.poll(timeout_ms=500).items():
                recs += [(r.key, r.value) for r in batch]
        out[name] = collapse(name, recs)
    c.close()
    return out


def influx_sql(url, token, db, sql):
    req = urllib.request.Request(url.rstrip("/") + "/api/v3/query_sql", method="POST",
                                 data=json.dumps({"db": db, "q": sql, "format": "json"}).encode(),
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        body = r.read().decode()
    return json.loads(body) if body.strip() else []


def read_influx(url, token, db):
    scalar = lambda sql, col="n": int((influx_sql(url, token, db, sql) or [{col: 0}])[0][col] or 0)
    lb_rows = influx_sql(url, token, db, "SELECT athlete_id, pos AS \"rank\", total_x10, best_x10, time FROM leaderboard ORDER BY time")
    latest = {}
    for r in lb_rows:
        latest[r["athlete_id"]] = r
    return {"telemetry_rows": scalar("SELECT COUNT(*) AS n FROM athlete_telemetry"),
            "window_sum": scalar('SELECT SUM("count") AS n FROM athlete_window'),
            "late_rows": scalar("SELECT COUNT(*) AS n FROM late_event"),
            "leaderboard": list(latest.values())}


def read_grafana(url, uid="nazare-heat"):
    """Ask Grafana (anonymous read-only access) whether the provisioned dashboard exists. None = Grafana unreachable."""
    try:
        with urllib.request.urlopen(url.rstrip("/") + "/api/dashboards/uid/" + uid, timeout=10) as r:
            dash = json.loads(r.read().decode()).get("dashboard", {})
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return {"found": False, "panels": 0, "panels_with_query": 0}
        return None
    except Exception:
        return None
    panels = dash.get("panels", [])
    with_query = [p for p in panels if any(t.get("query") or t.get("rawSql") or t.get("expr") for t in p.get("targets", []))]
    return {"found": True, "panels": len(panels), "panels_with_query": len(with_query)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=2026)
    ap.add_argument("--heat-minutes", type=float, default=10)
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--influx-url", default=os.environ.get("INFLUX_URL", "http://influxdb3-core:8181"))
    ap.add_argument("--database", default=os.environ.get("INFLUX_DATABASE", "nazare"))
    ap.add_argument("--webhook", default=os.environ.get("WEBHOOK_URL", "http://webhook:8080/alerts"))
    ap.add_argument("--grafana", default=os.environ.get("GRAFANA_URL", "http://grafana:3000"))
    ap.add_argument("--skip-influx", action="store_true")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    scenario = sc_mod.build_scenario(args.seed, args.heat_minutes)
    kafka = read_topics(args.bootstrap)
    ctl = [v for v in kafka["control"].values() if v.get("event") == "heat_start"]
    if not ctl:
        sys.exit("No heat_start message found: has the simulator run?")
    t0 = int(ctl[0]["ts"])
    influx = None
    if not args.skip_influx:
        token = os.environ.get("INFLUX3_TOKEN") or sys.exit("INFLUX3_TOKEN is not set")
        influx = read_influx(args.influx_url, token, args.database)
    try:
        with urllib.request.urlopen(args.webhook, timeout=10) as r:
            alerts = r.read().decode()
    except Exception:
        alerts = None
    checks = evaluate(scenario, t0, kafka, influx, alerts, read_grafana(args.grafana))
    if args.json:
        print(json.dumps(checks, indent=2))
    else:
        for c in checks:
            mark = "PASS" if c["ok"] else ("warn" if c["soft"] else "FAIL")
            print(f"[{mark}] {c['id']:<3} {c['detail']}")
    return 0 if all(c["ok"] for c in checks if not c["soft"]) else 1


if __name__ == "__main__":
    sys.exit(main())
