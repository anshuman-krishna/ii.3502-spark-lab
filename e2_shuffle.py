"""
experiment e2 (shuffle cost): the same aggregation with groupByKey and with reduceByKey, and the
country lookup as a broadcast and as an rdd join. shuffle read/write per version from the rest api.
    ./run.sh e2_shuffle.py                    # 2022 (the e2 input) -> output/e2/e2_results.csv
    ./run.sh e2_shuffle.py "<input_glob>"     # any other input     -> output/dev/e2/
"""
import csv
import json
import os
import sys
import time
import urllib.request

from pyspark import SparkContext

import pipeline
from pipeline import build_base, extract_fips, load_country_map, COUNTRY, NAME, TEMP_C

E2_INPUT = "data/gsod/2022/*.csv"
COLUMNS = ("version", "what", "time_s", "stages", "tasks", "shuffle_write_records",
           "shuffle_write_mb", "shuffle_read_records", "shuffle_read_mb")


# ===== metrics of one job group (one version) =====

def group_metrics(sc, group):
    """sum of the complete stages of every job in a job group: tasks, shuffle records and mb."""
    api = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    jobs = [j for j in json.load(urllib.request.urlopen(api + "/jobs")) if j.get("jobGroup") == group]
    ids = {s for j in jobs for s in j["stageIds"]}
    stages = [s for s in json.load(urllib.request.urlopen(api + "/stages"))
              if s["stageId"] in ids and s["status"] == "COMPLETE"]
    total = lambda k: sum(s[k] for s in stages)
    return {"stages": len(stages), "tasks": total("numCompleteTasks"),
            "shuffle_write_records": total("shuffleWriteRecords"),
            "shuffle_write_mb": round(total("shuffleWriteBytes") / 1e6, 3),
            "shuffle_read_records": total("shuffleReadRecords"),
            "shuffle_read_mb": round(total("shuffleReadBytes") / 1e6, 3)}


def measured(sc, version, what, action):
    """run action() in its own job group, return (result, metrics row)."""
    sc.setJobGroup(version, what)
    t0 = time.time()
    result = action()
    row = {"version": version, "what": what, "time_s": round(time.time() - t0, 1),
           **group_metrics(sc, version)}
    print(f"   {version:<18} {row['time_s']:6.1f} s  tasks {row['tasks']:4}  shuffle write "
          f"{row['shuffle_write_records']:>9} rec {row['shuffle_write_mb']:9.3f} mb  read "
          f"{row['shuffle_read_records']:>9} rec {row['shuffle_read_mb']:9.3f} mb")
    return result, row


# ===== part a: mean temperature per country, groupByKey vs reduceByKey =====

def mean_group(base):
    """groupByKey: every single temperature crosses the shuffle, the mean is computed after it."""
    return (base.filter(lambda r: r[COUNTRY] is not None and r[TEMP_C] is not None)
            .map(lambda r: (r[COUNTRY], r[TEMP_C]))
            .groupByKey()
            .mapValues(lambda temps: sum(temps) / len(temps)))


def mean_reduce(base):
    """reduceByKey: each task first adds its own (sum, count) per country, only those cross the shuffle."""
    return (base.filter(lambda r: r[COUNTRY] is not None and r[TEMP_C] is not None)
            .map(lambda r: (r[COUNTRY], (r[TEMP_C], 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .mapValues(lambda s: s[0] / s[1]))


# ===== part b: rows per country, country lookup as broadcast vs rdd join =====

def rows_broadcast(base, countries_bc):
    """broadcast: each task looks the fips code up in its local copy of the map, no shuffle for the lookup."""
    return (base.map(lambda r: countries_bc.value.get(extract_fips(r[NAME])))
            .filter(lambda c: c is not None)
            .map(lambda c: (c, 1))
            .reduceByKey(lambda a, b: a + b))


def rows_join(sc, base, countries):
    """rdd join: the big rdd is shuffled by fips code to meet the 292-row country rdd."""
    country_rdd = sc.parallelize(list(countries.items()))
    return (base.map(lambda r: (extract_fips(r[NAME]), 1))
            .join(country_rdd)                                   # (fips, (1, name))
            .map(lambda kv: (kv[1][1], 1))
            .reduceByKey(lambda a, b: a + b))


def same(a, b):
    """two {key: value} results are equal (means compared to 1e-9)."""
    return a.keys() == b.keys() and all(abs(a[k] - b[k]) < 1e-9 for k in a)


def main():
    """build the base once, then the four versions, each in its own job group."""
    path = sys.argv[1] if len(sys.argv) > 1 else E2_INPUT
    out = "output/e2" if path == E2_INPUT else "output/dev/e2"
    sc = SparkContext(appName=f"E2-shuffle {path}")
    sc.setLogLevel("ERROR")
    base, _ = build_base(sc, path)
    countries = load_country_map()
    countries_bc = sc.broadcast(countries)
    print(f"\nE2 input {path}: {base.count()} rows, {base.getNumPartitions()} partitions\n")

    print("a) mean temperature per country")
    g, row_g = measured(sc, "A1_groupByKey", "mean temp per country, groupByKey", lambda: mean_group(base).collectAsMap())
    r, row_r = measured(sc, "A2_reduceByKey", "mean temp per country, reduceByKey", lambda: mean_reduce(base).collectAsMap())
    print(f"   same result: {same(g, r)} ({len(g)} countries)\n")

    print("b) rows per country")
    bc, row_b = measured(sc, "B1_broadcast", "rows per country, broadcast lookup", lambda: rows_broadcast(base, countries_bc).collectAsMap())
    jn, row_j = measured(sc, "B2_rdd_join", "rows per country, rdd join", lambda: rows_join(sc, base, countries).collectAsMap())
    print(f"   same result: {same(bc, jn)} ({len(bc)} countries)")

    os.makedirs(out, exist_ok=True)
    with open(f"{out}/e2_results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows([row_g, row_r, row_b, row_j])
    print(f"\n   wrote {out}/e2_results.csv")
    if os.environ.get("PAUSE"):
        input("   spark ui still open on http://localhost:4040, press enter to stop ")
    sc.stop()


if __name__ == "__main__":
    main()
