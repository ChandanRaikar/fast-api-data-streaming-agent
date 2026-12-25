"""End-to-end test against a running default Compose stack, no extra dependencies."""
import argparse
import json
import time
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from uuid import uuid4


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--api-key", default="", help="Development shared key")
    p.add_argument("--read-key", default="")
    p.add_argument("--ingest-key", default="")
    args = p.parse_args()

    def http(path, body=None):
        hdr = {"Content-Type": "application/json"}
        key = (args.ingest_key if body is not None else args.read_key) or args.api_key
        if key:
            hdr["X-API-Key"] = key
        data = json.dumps(body).encode() if body is not None else None
        with urlopen(Request(args.url.rstrip("/") + path, data=data, headers=hdr), timeout=25) as response:
            return json.load(response)

    assert http("/health")["status"] == "ok"
    source = "smoke-" + uuid4().hex[:12]
    events = []
    for i in range(26):
        payload = {"event_id": str(uuid4()), "timestamp": datetime.now(timezone.utc).isoformat(),
                   "source": source, "metric": "latency_ms", "value": 100 + (i % 3 - 1)}
        if i == 25:
            payload["value"] = 160
        http("/api/events", payload)
        events.append(payload)
    http("/api/events", events[-1])  # Kafka duplicate must not double-count Redis state.
    anomaly_id = events[-1]["event_id"]
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        rows = http("/api/activity?limit=200")
        decisions = [r["data"] for r in rows if r["type"] == "decision" and r["data"]["event"]["source"] == source]
        insights = [r["data"] for r in rows if r["type"] == "insight" and r["data"]["event_id"] == anomaly_id]
        if len(decisions) >= 26 and insights:
            assert len(decisions) == 26, "Duplicate decision detected"
            alert = [d for d in decisions if d["event"]["event_id"] == anomaly_id]
            assert len(alert) == 1 and alert[0]["status"] == "anomaly", alert
            assert len(insights) == 1
            print("PASS: Kafka ingestion, baseline, anomaly routing, deduplication, insight and Redis activity")
            return
        time.sleep(1)
    raise SystemExit("Timed out: inspect docker compose logs detector analyst api; smoke test assumes default thresholds and low other traffic.")


if __name__ == "__main__":
    main()
