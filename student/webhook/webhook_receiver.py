#!/usr/bin/env python3
"""Webhook receiver: logs every POST and appends it to /data/alerts.jsonl.

Stands in for Slack/Teams/PagerDuty so the assignment needs no external account.
  docker compose logs -f webhook
  curl http://localhost:8080/alerts   (from inside the storage zone), or: docker compose exec -T webhook cat /data/alerts.jsonl
"""
import json
import os
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(os.environ.get("PORT", "8080"))
LOG = os.environ.get("ALERT_LOG", "/data/alerts.jsonl")


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except ValueError:
            body = {"raw": raw}
        stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
        print(f"[{stamp}] ALERT on {self.path}\n{json.dumps(body, indent=2, ensure_ascii=False)}\n", flush=True)
        try:
            with open(LOG, "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"received": stamp, "path": self.path, "body": body}) + "\n")
        except OSError as exc:
            print(f"could not write {LOG}: {exc}", flush=True)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"received"}')

    def do_GET(self):
        if self.path == "/alerts":                 # used by scripts/verify.py
            try:
                with open(LOG, "rb") as fh:
                    data = fh.read()
            except OSError:
                data = b""
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            self.wfile.write(data)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"webhook receiver up\n")

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    print(f"Webhook receiver listening on :{PORT}", flush=True)
    HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
