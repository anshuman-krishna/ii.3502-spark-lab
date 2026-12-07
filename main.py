"""
main job: the whole lab in one spark application (base built once, then 3.a, 3.b, 3.c, validation).
    ./run.sh main.py                          # dev subset
    ./run.sh main.py "data/gsod/*/*.csv"      # full data (the real run)
    ./run.sh main.py "data/gsod/2022/*.csv" --no-persist --out=output/caching/nopersist
flags: --no-validation, --no-persist (caching experiment), --out=DIR (experiments write elsewhere)
writes temp_monthly, temp_yearly_trend, top_max_temp_stations, precip_seasonal,
extremes_by_country (.csv), summary.txt and validation_report.txt.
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
    """write a few driver-side lines to OUTPUT_DIR/filename with plain python (no rdd needed)."""
    out_dir = pipeline.OUTPUT_DIR       # the value build_base set
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, filename)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    print(f"   wrote {path}")


def main():
    """parse flags, build the base once, run the 3 analyses + validation, print timings."""
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    flags = {a for a in sys.argv[1:] if a.startswith("--")}
    out = [a.split("=", 1)[1] for a in flags if a.startswith("--out=")]
    path = args[0] if args else DEV_INPUT
    pipeline.PERSIST = "--no-persist" not in flags

    # the app name (spark ui / history server) shows which experiment this is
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
        pipeline.storage_info(sc)               # what the storage tab shows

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
    # with --no-persist every re-read adds to the counters again: compare with a persist run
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
