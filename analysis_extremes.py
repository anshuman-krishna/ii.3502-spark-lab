"""
analysis 3.c: extreme events per (country, year) and the highest wind gust.
    ./run.sh analysis_extremes.py                        # dev subset
    ./run.sh analysis_extremes.py "data/gsod/*/*.csv"    # full data
counts are station-days: 3 stations with a heat day on the same date add 3.
"""
import sys

from pyspark import SparkContext

from analysis_temp import unconfirmed_hot_readings
from pipeline import (DEV_INPUT, build_base, print_accumulators, save_csv, year_span,
                      STATION, NAME, COUNTRY, DATE, YEAR, MAX_C, PRCP_MM, GUST_KN,
                      WDSP_KN, THUNDER, SNOW, HAIL, TORNADO)

# event thresholds (documented in the report)
HEAT_MAX_C = 40.0        # heat day:       max  >  40 c
WIND_GUST_KN = 34.0      # high-wind day:  gust >= 34 kn (~63 km/h, gale force 8)
HEAVY_RAIN_MM = 50.0     # heavy-rain day: prcp >= 50 mm
KN_TO_KMH = 1.852
TOP_N = 10

# gust-factor check: real storm gusts are ~1.3-2x the mean wind, so a 4x gust is a glitch
GUST_CHECK_KN = 75.0     # only gusts at or above this are checked
MAX_GUST_FACTOR = 3.0    # gust <= 3 x mean wind (wdsp); unknown wdsp -> fails

# order of the counts tuple = order of the output columns
EVENTS = ("heat_days", "wind_days", "heavy_rain_days",
          "thunder_days", "snow_days", "hail_days", "tornado_days")


def event_flags(r, rejected):
    """one station-day -> 7 ints (1 = event that day). None never counts; rejected heat glitches don't count."""
    heat = (r[MAX_C] is not None and r[MAX_C] > HEAT_MAX_C
            and (r[STATION], r[DATE]) not in rejected.value)
    wind = r[GUST_KN] is not None and r[GUST_KN] >= WIND_GUST_KN
    rain = r[PRCP_MM] is not None and r[PRCP_MM] >= HEAVY_RAIN_MM
    return tuple(int(x) for x in (heat, wind, rain,
                                  r[THUNDER], r[SNOW], r[HAIL], r[TORNADO]))


def add_tuples(a, b):
    """element-wise sum: (1,0,2) + (0,1,1) = (1,1,3)."""
    return tuple(x + y for x, y in zip(a, b))


def extremes_by_country_year(base, rejected):
    """((country, year), 7 event counts) in one reduceByKey (one shuffle for all 7 counts)."""
    return (base.filter(lambda r: r[COUNTRY] is not None)
                .map(lambda r: ((r[COUNTRY], r[YEAR]), event_flags(r, rejected)))
                .reduceByKey(add_tuples))


def gust_plausible(r):
    """False for a very strong gust that the day's mean wind can't explain."""
    if r[GUST_KN] < GUST_CHECK_KN:
        return True
    return r[WDSP_KN] is not None and r[GUST_KN] <= MAX_GUST_FACTOR * r[WDSP_KN]


def gust_records(base, plausible=True):
    """(gust_kn, date, station, name, country, wdsp_kn) for gusts that pass (or fail) the check.
    tuple order makes max() deterministic: gust, then date, then station."""
    return (base.filter(lambda r: r[GUST_KN] is not None and gust_plausible(r) == plausible)
                .map(lambda r: (r[GUST_KN], r[DATE], r[STATION], r[NAME],
                                r[COUNTRY] or "", r[WDSP_KN])))


def run(sc, base):
    """analysis 3.c: writes extremes_by_country.csv, returns the highest-gust line for summary.txt."""
    print("\n=== 3.C: extreme events ===")

    # same glitch filter as 3.a, so a rejected 56 c reading is not a heat day
    rejected = sc.broadcast({k for k, _ in unconfirmed_hot_readings(base).collect()})
    print(f"   heat readings rejected by the 3.A neighbour check: {len(rejected.value)}")

    # 1) extremes_by_country.csv
    counts = extremes_by_country_year(base, rejected).cache()
    rows = (counts.map(lambda kv: (kv[0][0], kv[0][1]) + kv[1])
                  .sortBy(lambda t: (t[0], t[1])))
    save_csv(sc, rows, ("country_name", "year") + EVENTS, "extremes_by_country.csv")

    totals = counts.values().reduce(add_tuples)
    print(f"   {counts.count()} (country, year) rows. Station-day totals, 2022-2024:")
    for name, n in zip(EVENTS, totals):
        print(f"      {name:<16} {n:>9}")

    for i, name in ((0, "heat_days"), (2, "heavy_rain_days"), (6, "tornado_days")):
        top = counts.takeOrdered(5, key=lambda kv: (-kv[1][i], kv[0]))
        print(f"\n   Top 5 (country, year) by {name}:")
        for (country, year), c in top:
            print(f"      {c[i]:>6}  {country} {year}")

    # 2) highest gust: reduce(max) over plausible station-days
    failed = gust_records(base, plausible=False).takeOrdered(5, key=lambda t: (-t[0], t[1], t[2]))
    n_failed = gust_records(base, plausible=False).count()
    print(f"\n   Gust-factor check: {n_failed} gusts >= {GUST_CHECK_KN:.0f} kn rejected "
          f"(> {MAX_GUST_FACTOR:.0f}x mean wind or mean wind unknown). Highest rejected:")
    for g, date, st, name, country, w in failed:
        wtxt = f"{w:5.1f}" if w is not None else "  n/a"
        print(f"      {g:6.1f} kn  mean {wtxt} kn  {date}  {name:<34} {country}")

    gusts = gust_records(base)
    best = gusts.reduce(max)       # action: returns one tuple to the driver
    print(f"\n   Top {TOP_N} gusts (after the check):")
    for g, date, st, name, country, w in gusts.takeOrdered(TOP_N, key=lambda t: (-t[0], t[1], t[2])):
        wtxt = f"{w:5.1f}" if w is not None else "  n/a"   # gusts < 75 kn may have no mean wind
        print(f"      {g:6.1f} kn = {g * KN_TO_KMH:6.1f} km/h  mean {wtxt} kn  {date}  "
              f"{name:<34} {country}")

    g, date, st, name, country, _ = best
    return [f"Highest wind gust ({year_span(base)}): {g:.1f} kn = {g * KN_TO_KMH:.1f} km/h "
            f"at {name} ({country}) on {date}"]


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else DEV_INPUT
    sc = SparkContext(appName="analysis-3C-extremes")
    sc.setLogLevel("ERROR")
    print(f"\nInput: {path}")

    base, acc = build_base(sc, path)
    print(f"Base rows: {base.count()}")
    print_accumulators(acc)

    for line in run(sc, base):
        print("\nSUMMARY:", line)
    sc.stop()
