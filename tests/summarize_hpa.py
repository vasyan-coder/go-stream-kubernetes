#!/usr/bin/env python3
import json
import sys
from pathlib import Path

print("UTC                         Ready  Current  Desired  CPU utilization")
previous = None
for line in Path(sys.argv[1]).read_text().splitlines():
    row = json.loads(line)
    h = row['hpa']['items'][0]['status']
    deployment = next(d for d in row['deployment']['items'] if d['metadata']['name']=='go-stream-service')
    ready = deployment['status'].get('readyReplicas',0)
    key = (ready,h.get('currentReplicas',0),h.get('desiredReplicas',0))
    if key == previous:
        continue
    previous = key
    metrics = h.get('currentMetrics',[{}])[0]
    cpu = metrics.get('resource',{}).get('current',{}).get('averageUtilization','n/a')
    print(f"{row['utc'][:19]}Z  {ready:>5}  {key[1]:>7}  {key[2]:>7}  {cpu}%")
