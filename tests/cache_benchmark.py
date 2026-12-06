#!/usr/bin/env python3
"""Repeat identical read-only wrk workloads in ABBA order."""
import argparse
import datetime
import json
from pathlib import Path
import re
import statistics
import subprocess
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("--host", default="http://127.0.0.1:18081")
p.add_argument("--device", default="demo")
p.add_argument("--output", required=True)
p.add_argument("--duration", default="10s")
p.add_argument("--docker-image", default="")
p.add_argument("--load-host", default="")
a = p.parse_args()
directory = Path(a.output)
directory.mkdir(parents=True, exist_ok=True)
paths = {mode: f"{a.host}/analyze?device_id={a.device}&cache={mode}" for mode in (0,1)}
with urllib.request.urlopen(paths[0]) as r:
    expected = json.load(r)
with urllib.request.urlopen(paths[1]) as r:
    assert json.load(r) == expected, "Cache must preserve the result"
with urllib.request.urlopen(paths[1]) as r:
    assert r.headers.get("X-Cache", "").lower() == "hit", dict(r.headers)
    assert json.load(r) == expected

rows = []
for i, mode in enumerate([0,1,1,0]*3, 1):
    command = ["wrk", "-t4", "-c50", "-d"+a.duration, "--latency", paths[mode]]
    if a.load_host:
        command[-1] = paths[mode].replace(a.host, a.load_host, 1)
    if a.docker_image:
        command = ["docker", "run", "--rm", "--network", "kind", a.docker_image] + command[1:]
    print("$ " + " ".join(command), flush=True)
    result = subprocess.run(command, capture_output=True, text=True, check=True)
    raw = result.stdout + result.stderr
    print(raw, flush=True)
    (directory / f"cache-{i:02d}-mode{mode}.log").write_text("$ " + " ".join(command)+"\n"+raw)
    number, unit = re.search(r"Latency\s+([0-9.]+)(us|ms|s)", raw).groups()
    latency = float(number) * {"us":.001,"ms":1,"s":1000}[unit]
    assert "Non-2xx or 3xx responses:" not in raw, raw
    assert "Socket errors:" not in raw, raw
    p99_number, p99_unit = re.search(r"99%\s+([0-9.]+)(us|ms|s)", raw).groups()
    rows.append({"run":i,"cache":bool(mode),"avg_ms":latency,
                 "p99_ms":float(p99_number)*{"us":.001,"ms":1,"s":1000}[p99_unit],
                 "requests":int(re.search(r"(\d+) requests in",raw)[1]),"errors":0,
                 "rps":float(re.search(r"Requests/sec:\s+([0-9.]+)",raw)[1])})
    with urllib.request.urlopen(paths[mode]) as r:
        assert json.load(r) == expected, "Dataset changed during comparison"
off = statistics.median(r["avg_ms"] for r in rows if not r["cache"])
on = statistics.median(r["avg_ms"] for r in rows if r["cache"])
summary = {"utc":datetime.datetime.now(datetime.timezone.utc).isoformat(),
           "device":a.device,"revision":expected["revision"],"concurrency":50,"threads":4,
           "duration_per_run":a.duration,"sequence":"ABBA ABBA ABBA","rows":rows,
           "median_cache_off_ms":off,"median_cache_on_ms":on,
           "latency_reduction_percent":100*(off-on)/off}
(directory/"cache-summary.json").write_text(json.dumps(summary,indent=2))
print("CACHE SUMMARY\n"+json.dumps(summary,indent=2),flush=True)
