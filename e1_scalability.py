"""
Experiment E1 - Scalability. One run = build_base + Analysis 3.A, then the
metrics of every stage are read from Spark's REST API and appended as one row
to output/e1/e1_results.csv.

    MASTER="local[2]" ./run.sh e1_scalability.py <run_label> <input_glob>

Normally started by e1.sh, which does the 5 runs of the plan in sequence.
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
COLUMNS = ("run", "input", "master", "cores", "rows", "build_s", "analysis_s", "total_s",
           "jobs", "stages", "tasks", "input_mb", "shuffle_read_mb", "shuffle_write_mb")


def spark_metrics(sc):
    """Read what the Spark UI shows (Jobs / Stages tabs) through its REST API:
    http://localhost:4040/api/v1/applications/<app-id>/stages
    Only COMPLETE stages count: a stage whose input was already cached or shuffled
    is SKIPPED and runs no tasks."""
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
    label, path = sys.argv[1], sys.argv[2]
    sc = SparkContext(appName=f"E1-{label}")
    sc.setLogLevel("ERROR")
    print(f"\nE1 run {label}: input {path}  master {sc.master}  "
          f"cores {sc.defaultParallelism}")

    t0 = time.time()
    base, _ = build_base(sc, path)
    rows = base.count()
    build_s = time.time() - t0
    pipeline.OUTPUT_DIR = "output/e1"   # don't overwrite the real results in output/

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
