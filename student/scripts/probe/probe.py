#!/usr/bin/env python3
"""Isolation probe. Runs inside the FIELD zone and tries to open a TCP connection to every service.

The design intends that a producer in the field zone can reach the broker and nothing else.
Exit code 0 when every observation matches the intent, 1 otherwise. Writes a JSON report to stdout.
"""
import json
import socket
import sys

# (name, host, port, must_be_reachable)
TARGETS = [
    ("kafka (CLIENT listener)", "kafka", 9092, True),
    ("scoring-engine", "scoring-engine", 9999, False),
    ("influxdb3-core", "influxdb3-core", 8181, False),
    ("influxdb3-explorer", "influxdb3-explorer", 8080, False),
    ("grafana", "grafana", 3000, False),
    ("webhook", "webhook", 8080, False),
    ("telegraf-ingest", "telegraf-ingest", 8080, False),
]


def try_connect(host, port, timeout=3.0):
    try:
        socket.create_connection((host, port), timeout=timeout).close()
        return "connected"
    except socket.gaierror:
        return "name-not-resolved"
    except socket.timeout:
        return "timeout"
    except OSError as exc:
        return f"refused-or-unreachable ({exc.__class__.__name__})"


def main():
    rows, ok = [], True
    for name, host, port, expect in TARGETS:
        res = try_connect(host, port)
        reached = res == "connected"
        match = reached == expect
        ok &= match
        rows.append({"target": name, "address": f"{host}:{port}", "result": res,
                     "intended": "reachable" if expect else "blocked", "as_designed": match})
    print(json.dumps({"zone": "field", "ok": ok, "checks": rows}, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
