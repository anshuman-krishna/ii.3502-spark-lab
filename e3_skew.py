"""
experiment e3 (partitioning and skew): mean temperature per country with groupByKey, where a few
countries (the us above all) have far more rows. records and task durations per partition for
16 partitions, 64 partitions, a salted key, and reduceByKey.
    ./run.sh e3_skew.py                      # 2022 (the e3 input) -> output/e3/
    ./run.sh e3_skew.py "<input_glob>"       # any other input     -> output/dev/e3/
"""
import csv
import json
import os
import statistics
import sys
import time
import urllib.request
import zlib

from pyspark import SparkContext

from pipeline import build_base, COUNTRY, STATION, TEMP_C

E3_INPUT = "data/gsod/2022/*.csv"
SALTS = 8          # each country key is split into up to 8 salted keys
COLUMNS = ("version", "partitions", "time_s", "reduce_tasks", "max_read_kb", "median_read_kb",
           "max_over_median", "max_task_ms", "median_task_ms")


# ===== where the rows of each country go =====

def country_pairs(base):
    """(country, temp_c) for every row with a known country and temperature."""
    return (base.filter(lambda r: r[COUNTRY] is not None and r[TEMP_C] is not None)
            .map(lambda r: (r[COUNTRY], r[TEMP_C])))


def partition_sizes(pairs, n):
    """rows per partition and the biggest country in each, after hash partitioning on the country key."""
    def count(i, it):
        sizes = {}
        for country, _ in it:
            sizes[country] = sizes.get(country, 0) + 1
        top = max(sizes, key=sizes.get) if sizes else ""
        yield i, sum(sizes.values()), top, sizes.get(top, 0)
    return sorted(pairs.partitionBy(n).mapPartitionsWithIndex(count).collect())


# ===== the four versions =====

def mean_group(pairs, n):
    """groupByKey on the raw country key: all rows of a country land in one task."""
    return pairs.groupByKey(n).mapValues(lambda t: sum(t) / len(t))


def salt(row_station, country):
    """deterministic salt from the station id, so a country is spread over up to SALTS keys."""
    return (country, zlib.crc32(row_station.encode()) % SALTS)


def mean_salted(base, n):
    """groupByKey on (country, salt) -> partial (sum, count), then drop the salt and add the partials."""
    return (base.filter(lambda r: r[COUNTRY] is not None and r[TEMP_C] is not None)
            .map(lambda r: (salt(r[STATION], r[COUNTRY]), r[TEMP_C]))
            .groupByKey(n)
            .map(lambda kv: (kv[0][0], (sum(kv[1]), len(kv[1]))))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .mapValues(lambda s: s[0] / s[1]))


def mean_reduce(pairs, n):
    """reduceByKey: map-side combine sends one (sum, count) per country per task, so skew disappears."""
    return (pairs.mapValues(lambda t: (t, 1))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]), n)
            .mapValues(lambda s: s[0] / s[1]))


# ===== task metrics of the first shuffle-reading stage of a job group =====

def reduce_stage_tasks(sc, group):
    """shuffle kb read and duration of every task of the first stage that reads a shuffle in this group.
    bytes, not records: pyspark groupByKey packs values into lists on the map side, so records hide the skew."""
    api = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    jobs = [j for j in json.load(urllib.request.urlopen(api + "/jobs")) if j.get("jobGroup") == group]
    ids = sorted({s for j in jobs for s in j["stageIds"]})
    stages = {s["stageId"]: s for s in json.load(urllib.request.urlopen(api + "/stages"))
              if s["stageId"] in ids and s["status"] == "COMPLETE"}
    first = min(i for i, s in stages.items() if s["shuffleReadRecords"] > 0)
    tasks = json.load(urllib.request.urlopen(
        f"{api}/stages/{first}/{stages[first]['attemptId']}/taskList?length=10000"))
    read = lambda m: (m["localBytesRead"] + m["remoteBytesRead"]) / 1e3
    return ([round(read(t["taskMetrics"]["shuffleReadMetrics"]), 1) for t in tasks],
            [t["duration"] for t in tasks])


def measured(sc, version, n, action):
    """run one version in its own job group, return (result, metrics row)."""
    sc.setJobGroup(version, version)
    t0 = time.time()
    result = action()
    secs = round(time.time() - t0, 1)
    kbs, durs = reduce_stage_tasks(sc, version)
    med = statistics.median(kbs)
    row = {"version": version, "partitions": n, "time_s": secs, "reduce_tasks": len(kbs),
           "max_read_kb": max(kbs), "median_read_kb": round(med, 1),
           "max_over_median": round(max(kbs) / med, 1) if med else "inf",
           "max_task_ms": max(durs), "median_task_ms": int(statistics.median(durs))}
    print(f"   {version:<16} {n:3} partitions  {secs:5.1f} s  shuffle kb per task: max {max(kbs):>8} "
          f"median {med:>7.1f}  task ms: max {max(durs):>5} median {int(statistics.median(durs)):>4}")
    return result, row


def same(a, b):
    """two {key: value} results are equal (means compared to 1e-9)."""
    return a.keys() == b.keys() and all(abs(a[k] - b[k]) < 1e-9 for k in a)


def main():
    """partition sizes for 16 and 64 partitions, then the four versions, then the csv files."""
    path = sys.argv[1] if len(sys.argv) > 1 else E3_INPUT
    out = "output/e3" if path == E3_INPUT else "output/dev/e3"
    sc = SparkContext(appName=f"E3-skew {path}")
    sc.setLogLevel("ERROR")
    base, _ = build_base(sc, path)
    pairs = country_pairs(base).cache()
    print(f"\nE3 input {path}: {pairs.count()} (country, temp) rows\n")

    os.makedirs(out, exist_ok=True)
    with open(f"{out}/e3_partitions.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["partitions", "partition", "records", "biggest_country", "biggest_country_records"])
        for n in (16, 64):
            sizes = partition_sizes(pairs, n)
            recs = [s[1] for s in sizes]
            big = max(sizes, key=lambda s: s[1])
            print(f"   {n} partitions: max {max(recs)} rows (partition {big[0]}, mostly {big[2]} "
                  f"{big[3]}), median {int(statistics.median(recs))}, min {min(recs)}")
            w.writerows([(n, *s) for s in sizes])
    print()

    g16, r1 = measured(sc, "G16_groupByKey", 16, lambda: mean_group(pairs, 16).collectAsMap())
    g64, r2 = measured(sc, "G64_groupByKey", 64, lambda: mean_group(pairs, 64).collectAsMap())
    s16, r3 = measured(sc, "S16_salted", 16, lambda: mean_salted(base, 16).collectAsMap())
    d16, r4 = measured(sc, "R16_reduceByKey", 16, lambda: mean_reduce(pairs, 16).collectAsMap())
    print(f"\n   same result in all four: {same(g16, g64) and same(g16, s16) and same(g16, d16)} "
          f"({len(g16)} countries)")

    with open(f"{out}/e3_results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows([r1, r2, r3, r4])
    print(f"   wrote {out}/e3_partitions.csv and {out}/e3_results.csv")
    if os.environ.get("PAUSE"):
        input("   spark ui still open on http://localhost:4040, press enter to stop ")
    sc.stop()


if __name__ == "__main__":
    main()
