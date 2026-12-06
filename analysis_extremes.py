"""
Analysis 3.C - Extreme events (PySpark RDD API).

    ./run.sh analysis_extremes.py                        # dev subset, 3 years
    ./run.sh analysis_extremes.py "data/gsod/*/*.csv"    # full data

  - Extreme-event day counts per (country, year)  -> extremes_by_country.csv
  - Highest wind gust 2022-2024                    -> summary line

Counts are STATION-DAYS: if 3 stations in a country each have a heat day on the
same date, that adds 3. So countries with more stations get higher counts;
compare countries by rate (days / station), not by raw count.
"""
import sys

from pyspark import SparkContext

from analysis_temp import unconfirmed_hot_readings
from pipeline import (DEV_INPUT, build_base, print_accumulators, save_csv, year_span,
                      STATION, NAME, COUNTRY, DATE, YEAR, MAX_C, PRCP_MM, GUST_KN,
                      WDSP_KN, THUNDER, SNOW, HAIL, TORNADO)

# Thresholds (documented in the report).
HEAT_MAX_C = 40.0        # heat day:       MAX  >  40 C
WIND_GUST_KN = 34.0      # high-wind day:  GUST >= 34 kn (~63 km/h, gale force 8)
HEAVY_RAIN_MM = 50.0     # heavy-rain day: PRCP >= 50 mm
KN_TO_KMH = 1.852
TOP_N = 10

# Gust-factor check for the highest-gust record. In real storms the peak gust is
# ~1.3-2x the day's mean wind (Snyder Rocks, Antarctica: 107 kn gust, 60 kn mean
# = 1.8). A 106 kn gust on a 26 kn day (St George Island, AK: 4.1x) is not
# credible. Only applied to very strong gusts: thunderstorm gusts of 40-50 kn on
# calm days are real and still count as high-wind days.
GUST_CHECK_KN = 75.0     # gusts at or above this must pass the check
MAX_GUST_FACTOR = 3.0    # gust <= 3 x mean wind (WDSP); unknown WDSP -> fails

# Column order of the counts tuple = column order of the output file.
EVENTS = ("heat_days", "wind_days", "heavy_rain_days",
          "thunder_days", "snow_days", "hail_days", "tornado_days")


def event_flags(r, rejected):
    """One station-day -> tuple of 7 ints (1 = event happened that day, else 0).
    None (missing) never counts as an event. A heat reading the 3.A neighbour
    check rejected as a sensor glitch doesn't count either."""
    heat = (r[MAX_C] is not None and r[MAX_C] > HEAT_MAX_C
            and (r[STATION], r[DATE]) not in rejected.value)
    wind = r[GUST_KN] is not None and r[GUST_KN] >= WIND_GUST_KN
    rain = r[PRCP_MM] is not None and r[PRCP_MM] >= HEAVY_RAIN_MM
    return tuple(int(x) for x in (heat, wind, rain,
                                  r[THUNDER], r[SNOW], r[HAIL], r[TORNADO]))


def add_tuples(a, b):
    """Element-wise sum of two count tuples: (1,0,2) + (0,1,1) = (1,1,3)."""
    return tuple(x + y for x, y in zip(a, b))


def extremes_by_country_year(base, rejected):
    """((country, year), (heat, wind, heavy_rain, thunder, snow, hail, tornado))."""
    return (base.filter(lambda r: r[COUNTRY] is not None)
                .map(lambda r: ((r[COUNTRY], r[YEAR]), event_flags(r, rejected)))
                .reduceByKey(add_tuples))


def gust_plausible(r):
    """False for a very strong gust the day's mean wind can't explain."""
    if r[GUST_KN] < GUST_CHECK_KN:
        return True
    return r[WDSP_KN] is not None and r[GUST_KN] <= MAX_GUST_FACTOR * r[WDSP_KN]


def gust_records(base, plausible=True):
    """RDD of (gust_kn, date, station, name, country, wdsp_kn) for days with a gust
    that passes (plausible=True) or fails (plausible=False) the gust-factor check.
    Tuple order matters: max() compares gust first, then date, then station,
    so ties are broken the same way on every run (deterministic)."""
    return (base.filter(lambda r: r[GUST_KN] is not None and gust_plausible(r) == plausible)
                .map(lambda r: (r[GUST_KN], r[DATE], r[STATION], r[NAME],
                                r[COUNTRY] or "", r[WDSP_KN])))


def run(sc, base):
    """Run Analysis 3.C, write extremes_by_country.csv, return lines for summary.txt."""
    print("\n=== 3.C: extreme events ===")

    # Same glitch filter as 3.A, so a rejected 56 C reading isn't a "heat day".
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

    # 2) Highest gust: reduce(max) over all plausible station-days
    failed = gust_records(base, plausible=False).takeOrdered(5, key=lambda t: (-t[0], t[1], t[2]))
    n_failed = gust_records(base, plausible=False).count()
    print(f"\n   Gust-factor check: {n_failed} gusts >= {GUST_CHECK_KN:.0f} kn rejected "
          f"(> {MAX_GUST_FACTOR:.0f}x mean wind or mean wind unknown). Highest rejected:")
    for g, date, st, name, country, w in failed:
        wtxt = f"{w:5.1f}" if w is not None else "  n/a"
        print(f"      {g:6.1f} kn  mean {wtxt} kn  {date}  {name:<34} {country}")

    gusts = gust_records(base)
    best = gusts.reduce(max)       # an ACTION: returns one tuple to the driver
    print(f"\n   Top {TOP_N} gusts (after the check):")
    for g, date, st, name, country, w in gusts.takeOrdered(TOP_N, key=lambda t: (-t[0], t[1], t[2])):
        print(f"      {g:6.1f} kn = {g * KN_TO_KMH:6.1f} km/h  mean {w:5.1f} kn  {date}  "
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
