"""
Main job: the whole lab in one Spark application.

    ./run.sh main.py                          # dev subset
    ./run.sh main.py "data/gsod/*/*.csv"      # full data (the real run, ~15 min)
    ./run.sh main.py "data/gsod/*/*.csv" --no-validation
    ./run.sh main.py "data/gsod/2022/*.csv" --no-persist --out=output/caching/nopersist
        --no-persist : caching experiment, base RDD NOT persisted (every action re-reads the CSVs)
        --out=DIR    : write the outputs to DIR (experiments: caching, E4) instead of output/

Builds the cleaned, cached base RDD ONCE (pipeline.build_base), then runs the
three analyses and the validation checks on it. Writes the 6 required files:

    output/temp_monthly.csv           (3.A)
    output/temp_yearly_trend.csv      (3.A)
    output/top_max_temp_stations.csv (3.A)
    output/precip_seasonal.csv        (3.B)
    output/extremes_by_country.csv    (3.C)
    output/summary.txt                (warmest year, wettest country, highest gust)
plus output/validation_report.txt.
"""
import os
import sys
import time

from pyspark import SparkContext

import analysis_extremes
import analysis_precip
import analysis_temp
import validation
import pipeline
from pipeline import DEV_INPUT, build_base


def write_lines(lines, filename):
    """Write a small driver-side result (a few lines) to output/filename.
    These lines are already on the driver (returned by the analyses), so plain
    Python is enough - no need for an RDD + coalesce(1) like the CSV files."""
    out_dir = pipeline.OUTPUT_DIR       # module attribute: the value build_base set
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, filename)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    print(f"   wrote {path}")


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    flags = {a for a in sys.argv[1:] if a.startswith("--")}
    out = [a.split("=", 1)[1] for a in flags if a.startswith("--out=")]
    path = args[0] if args else DEV_INPUT
    pipeline.PERSIST = "--no-persist" not in flags

    # The app name (shown in the Spark UI / History Server) says which experiment it is.
    sc = SparkContext(appName="gsod-main " + " ".join(sys.argv[1:]))
    sc.setLogLevel("ERROR")
    print(f"\nInput: {path}   master: {sc.master}   parallelism: {sc.defaultParallelism}"
          f"   persist: {pipeline.PERSIST}")

    timings = []
    t0 = time.time()
    base, acc = build_base(sc, path)
    timings.append(("build_base (read + clean + cache)", time.time() - t0))
    if out:
        pipeline.OUTPUT_DIR = out[0]
    if pipeline.PERSIST:
        print(f"Base rows: {base.count()}")
        pipeline.storage_info(sc)               # what the Storage tab shows

    summary = [f"GSOD climate summary - input: {path}", ""]
    for name, module in (("3.A temperature", analysis_temp),
                         ("3.B precipitation", analysis_precip),
                         ("3.C extremes", analysis_extremes)):
        t = time.time()
        summary += module.run(sc, base)
        timings.append((name, time.time() - t))

    print("\n=== summary.txt ===")
    for line in summary:
        print("  ", line)
    write_lines(summary, "summary.txt")

    if "--no-validation" not in flags:
        t = time.time()
        report = validation.run(sc, base, acc)
        timings.append(("validation", time.time() - t))
        print("\n=== validation_report.txt ===")
        for line in report:
            print("  ", line)
        write_lines(report, "validation_report.txt")

    total = time.time() - t0
    # With --no-persist every re-read adds to the counters again: compare with a persist run.
    print("\n=== accumulators at the end ===")
    for name, a in acc.items():
        print(f"   {name:<16} {a.value:>12}")
    print("\n=== timings ===")
    for name, sec in timings:
        print(f"   {name:<36} {sec:7.1f} s")
    print(f"   {'TOTAL':<36} {total:7.1f} s")
    print(f"TIMING_TOTAL {total:.1f}")
    sc.stop()


if __name__ == "__main__":
    main()
