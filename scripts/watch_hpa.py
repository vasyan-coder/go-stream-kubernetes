#!/usr/bin/env python3
"""Sample real HPA/deployment/resource state during a load test."""
import argparse
import datetime
import json
import os
import subprocess
import time

p = argparse.ArgumentParser()
p.add_argument("--kubeconfig", required=True)
p.add_argument("--duration", type=int, default=330)
p.add_argument("--namespace", default="stream-lab")
p.add_argument("--output", required=True)
a = p.parse_args()
command = [os.getenv("KUBECTL", "kubectl"), "--kubeconfig", a.kubeconfig, "-n", a.namespace]
start = time.monotonic()
with open(a.output, "w", encoding="utf-8") as output:
    while time.monotonic()-start < a.duration:
        row = {"utc":datetime.datetime.now(datetime.timezone.utc).isoformat()}
        for resource in ("hpa", "deployment", "pods"):
            result = subprocess.run(command+["get", resource, "-o", "json"], capture_output=True, text=True, timeout=15)
            row[resource] = json.loads(result.stdout) if result.returncode == 0 else result.stderr
        top = subprocess.run(command+["top", "pods"], capture_output=True, text=True, timeout=15)
        row["top"] = top.stdout or top.stderr
        output.write(json.dumps(row)+"\n")
        output.flush()
        print(row["utc"], row["top"].strip(), flush=True)
        time.sleep(5)
