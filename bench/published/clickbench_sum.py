#!/usr/bin/env python3
"""Sum ClickBench result files the way docs/comparison.md reports them.

"Hot" is the sum over the 43 queries of the faster of the second and third runs; "cold" is
the sum of the first runs. These are our own aggregates, not ClickBench's published score
(a geometric mean of ratios to the best system).

    git clone --filter=blob:none https://github.com/ClickHouse/ClickBench
    python3 clickbench_sum.py ClickBench datafusion/results/20261212/c6a.4xlarge.json ...
"""
import json
import os
import sys

root = sys.argv[1]
print("file | date | machine | cluster | hot s | cold s | load s")
for rel in sys.argv[2:]:
    with open(os.path.join(root, rel)) as f:
        d = json.load(f)
    runs = d["result"]
    if any(x is None for q in runs for x in q):
        print(f"{rel}: has failed queries, skipped")
        continue
    hot = sum(min(q[1], q[2]) for q in runs)
    cold = sum(q[0] for q in runs)
    print(f"{rel} | {d['date']} | {d['machine']} | {d.get('cluster_size', '')} | {hot:.2f} | {cold:.2f} | {d.get('load_time')}")
