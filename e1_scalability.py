"""
experiment e1 (scalability): one run = build_base + analysis 3.a, then stage metrics from the
spark rest api appended as one row to output/e1/e1_results.csv. normally started by e1.sh.
    MASTER="local[2]" ./run.sh e1_scalability.py <run_label> <input_glob>
"""
import csv
import json
import os
import sys
import time
import urllib.request

from pyspark import SparkContext

import analysis_temp
import pipeline
from pipeline import build_base

RESULTS = "output/e1/e1_results.csv"
# the three inputs of e1.sh; any other input writes to output/dev/e1 instead
E1_INPUTS = ("data/gsod/2022/*.csv", "data/gsod/2022/*.csv,data/gsod/2023/*.csv", "data/gsod/*/*.csv")
COLUMNS = ("run", "input", "master", "cores", "rows", "build_s", "analysis_s", "total_s",
           "jobs", "stages", "tasks", "input_mb", "shuffle_read_mb", "shuffle_write_mb")


def spark_metrics(sc):
    """jobs, stages, tasks, input and shuffle mb from the rest api (same numbers as the stages tab).
    only complete stages count: skipped stages (cached or shuffle reused) run no tasks."""
    api = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    stages = json.load(urllib.request.urlopen(api + "/stages"))
    jobs = json.load(urllib.request.urlopen(api + "/jobs"))
    done = [s for s in stages if s["status"] == "COMPLETE"]
    mb = lambda key: sum(s[key] for s in done) / 1e6
    return {"jobs": len(jobs), "stages": len(done),
            "tasks": sum(s["numCompleteTasks"] for s in done),
            "input_mb": round(mb("inputBytes"), 1),
            "shuffle_read_mb": round(mb("shuffleReadBytes"), 1),
            "shuffle_write_mb": round(mb("shuffleWriteBytes"), 1)}


def main():
    """time build_base and 3.a separately, then append the metrics row."""
    global RESULTS
    label, path = sys.argv[1], sys.argv[2]
    out = "output/e1" if path in E1_INPUTS else "output/dev/e1"
    RESULTS = f"{out}/e1_results.csv"
    sc = SparkContext(appName=f"E1-{label}")
    sc.setLogLevel("ERROR")
    print(f"\nE1 run {label}: input {path}  master {sc.master}  "
          f"cores {sc.defaultParallelism}")

    t0 = time.time()
    base, _ = build_base(sc, path)
    rows = base.count()
    build_s = time.time() - t0
    pipeline.OUTPUT_DIR = out           # never overwrite the real results in output/

    t1 = time.time()
    analysis_temp.run(sc, base)
    analysis_s = time.time() - t1

    row = {"run": label, "input": path, "master": sc.master, "cores": sc.defaultParallelism,
           "rows": rows, "build_s": round(build_s, 1), "analysis_s": round(analysis_s, 1),
           "total_s": round(time.time() - t0, 1), **spark_metrics(sc)}
    os.makedirs(os.path.dirname(RESULTS), exist_ok=True)
    new = not os.path.exists(RESULTS)
    with open(RESULTS, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        if new:
            w.writeheader()
        w.writerow(row)
    print("\nE1 RESULT:", row)
    sc.stop()


if __name__ == "__main__":
    main()
