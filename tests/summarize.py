#!/usr/bin/env python3
"""Print concise tables from benchmark JSON files."""
import json
import sys
from pathlib import Path

r = json.loads(Path(sys.argv[1]).read_text())
if "prediction_joint_accuracy_percent_all" in r:
    print(f"Events: {r['events']}; seed: {r['seed']}; window: {r['window_size']}; threshold: > {r['threshold_sigma']} sigma")
    print(f"Evaluated: {r['evaluated']}; warmup excluded: {r['warmup_excluded']}")
    print(f"Forecast accuracy (all evaluated events): {r['prediction_joint_accuracy_percent_all']:.4f}%")
    print(f"False positive rate: {r['false_positive_rate_percent']:.4f}%")
    print(f"Precision: {r['precision_percent']:.4f}%; recall: {r['recall_percent']:.4f}%")
    print("Confusion matrix: " + json.dumps(r['confusion_matrix']))
    print("Forecast MAE: " + json.dumps(r['prediction_mae_all']))
elif "target_rps" in r:
    print(f"Target: {r['target_rps']:g} RPS; users: {r['users']}; duration: {r['duration_seconds']:.3f} s")
    print(f"Requests: {r['requests']}; failures: {r['failures']}")
    print(f"Successful throughput: {r['successful_rps']:.3f} RPS")
    print(f"Latency, ms: avg={r['avg_ms']:.3f}, p50={r['p50_ms']}, p95={r['p95_ms']}, p99={r['p99_ms']}")
    print(f"Successful requests: {r['success_percent']:.3f}%")
    print(f"1 Hz probes: {sum(x['ok'] for x in r['probes'])}/{len(r['probes'])}; availability: {r['probe_success_percent']:.3f}%")
    print(f"UTC start: {r['start_utc']}")
    print(f"UTC end:   {r['end_utc']}")
elif "latency_reduction_percent" in r:
    print(f"ABBA x 3; wrk -t4 -c50 -d{r['duration_per_run']}; device={r['device']}; revision={r['revision']}")
    if "--compact" not in sys.argv:
        print("Run  Cache  Requests  Avg, ms  p99, ms  Errors")
        for row in r['rows']:
            print(f"{row['run']:>3}  {('on' if row['cache'] else 'off'):<5}  {row['requests']:>7}  {row['avg_ms']:>7.2f}  {row['p99_ms']:>7.2f}  {row['errors']:>6}")
    print(f"Median average latency, cache off: {r['median_cache_off_ms']:.2f} ms")
    print(f"Median average latency, cache on:  {r['median_cache_on_ms']:.2f} ms")
    print(f"Latency reduction: {r['latency_reduction_percent']:.2f}%")
else:
    raise SystemExit("Unrecognized result format")
