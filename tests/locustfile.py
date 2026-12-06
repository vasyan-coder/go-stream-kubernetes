"""One completed ingest per task; fixed-duration statistics after warmup."""
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

import gevent
import requests
from locust import FastHttpUser, constant_throughput, events, task

TARGET = float(os.getenv("TARGET_RPS", "500"))
USERS = int(os.getenv("LOAD_USERS", "100"))
DURATION = int(os.getenv("MEASURE_SECONDS", "300"))
WARMUP = int(os.getenv("WARMUP_SECONDS", "10"))
RESULT = Path(os.getenv("RESULT_JSON", "load-result.json"))
PREFIX = os.getenv("DEVICE_PREFIX", "load")


class Device(FastHttpUser):
    wait_time = constant_throughput(TARGET / USERS)
    connection_timeout = 5
    network_timeout = 5
    sequence = 0

    def on_start(self):
        Device.sequence += 1
        self.device = f"{PREFIX}-{Device.sequence % 20}"
        self.rng = random.Random(42 + Device.sequence)
        self.count = 0
        gevent.sleep(self.rng.random() * USERS / TARGET)

    @task
    def ingest(self):
        self.count += 1
        noise = self.rng.gauss(0, 1)
        spike = self.count % 100 == 0
        payload = {
            "device_id": self.device,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "cpu": 90 if spike else 40 + noise,
            "rps": 900 if spike else 400 + 10 * noise,
        }
        with self.client.post("/metrics", json=payload, name="POST /metrics",
                              catch_response=True) as response:
            if response.status_code not in (200, 201):
                response.failure(f"HTTP {response.status_code}")
                return
            try:
                data = response.json()
                if not isinstance(data, dict) or "assessment" not in data:
                    response.failure("Missing completed assessment")
            except ValueError:
                response.failure("Invalid JSON")


def run_measurement(environment):
    gevent.sleep(WARMUP)
    environment.stats.reset_all()
    start = time.monotonic()
    start_utc = datetime.now(timezone.utc).isoformat()
    probes = []
    session = requests.Session()
    for second in range(DURATION):
        gevent.sleep(max(0, start + second - time.monotonic()))
        probe_start = time.monotonic()
        record = {"second": second, "ok": False}
        try:
            response = session.get(environment.host + f"/analyze?device_id={PREFIX}-1", timeout=1)
            data = response.json()
            record.update(status=response.status_code,
                          ok=response.status_code == 200 and isinstance(data, dict))
        except (requests.RequestException, ValueError) as exc:
            record["error"] = str(exc)
        record["latency_ms"] = (time.monotonic() - probe_start) * 1000
        record["ok"] = record["ok"] and record["latency_ms"] <= 1000
        probes.append(record)
    gevent.sleep(max(0, start + DURATION - time.monotonic()))
    elapsed = time.monotonic() - start
    total = environment.stats.total
    result = {
        "start_utc": start_utc, "end_utc": datetime.now(timezone.utc).isoformat(),
        "target_rps": TARGET, "users": USERS, "duration_seconds": elapsed,
        "warmup_seconds": WARMUP, "requests": total.num_requests,
        "failures": total.num_failures,
        "rps": total.num_requests / elapsed,
        "successful_rps": (total.num_requests-total.num_failures) / elapsed,
        "success_percent": 100 * (total.num_requests-total.num_failures) / max(1,total.num_requests),
        "avg_ms": total.avg_response_time,
        "p50_ms": total.get_response_time_percentile(.50),
        "p95_ms": total.get_response_time_percentile(.95),
        "p99_ms": total.get_response_time_percentile(.99),
        "max_ms": total.max_response_time,
        "probe_success_percent": 100 * sum(p["ok"] for p in probes) / DURATION,
        "probes": probes,
    }
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("\nMEASURED RESULT\n" + json.dumps({k:v for k,v in result.items() if k != "probes"}, indent=2), flush=True)
    environment.runner.quit()


@events.spawning_complete.add_listener
def after_spawn(user_count, **kwargs):
    gevent.spawn(run_measurement, active_environment)


@events.init.add_listener
def init(environment, **kwargs):
    global active_environment
    active_environment = environment
