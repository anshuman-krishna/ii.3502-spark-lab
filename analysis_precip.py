"""
Analysis 3.B - Precipitation (PySpark RDD API).

    ./run.sh analysis_precip.py                        # dev subset, 3 years
    ./run.sh analysis_precip.py "data/gsod/*/*.csv"    # full data

  - Average daily precipitation per (country, season)   -> precip_seasonal.csv
  - Wettest country over all seasons and years          -> summary line

All averages are over REPORTED days only: days with PRCP = 99.99 (missing),
flagged I/H, or with a SYNOP-code artefact (see pipeline.py) are excluded,
NOT counted as 0 mm. And only station-years with >= MIN_REPORTED_DAYS_YEAR
reported days are used (see complete_station_years).
"""
import sys

from pyspark import SparkContext

from pipeline import (DEV_INPUT, build_base, print_accumulators, save_csv, year_span,
                      STATION, COUNTRY, YEAR, SEASON, PRCP_MM)

# A station-year only counts if precipitation was reported on enough days.
# Many stations report ONLY wet days (dry days are flagged I = "not reported"),
# so an average over their reported days is really an average over WET days:
# India came out at ~3,600 mm/yr (real ~1,100), Nigeria ~4,200 (real ~1,150).
# Tested 1/60/120/180/240/300: only 300 brings known countries close to their
# climate normals (Portugal 843 vs ~850, UK 1114 vs ~1150, USA 853 vs ~750-850).
# Same rule as for temperature (MIN_DAYS_YEAR = 300 in analysis_temp.py).
MIN_REPORTED_DAYS_YEAR = 300

# The wettest-country ranking only considers countries with enough data,
# so a single station on a rainy island can't win.
MIN_STATIONS_COUNTRY = 3
MIN_DAYS_COUNTRY = 1000      # reported days, all seasons and years together
TOP_N = 10
SEASON_ORDER = {"Winter": 0, "Spring": 1, "Summer": 2, "Autumn": 3}


def add_pairs(a, b):
    """Combine two (sum, count) pairs."""
    return (a[0] + b[0], a[1] + b[1])


def complete_station_years(base):
    """Set of (station, year) with >= MIN_REPORTED_DAYS_YEAR reported PRCP days.
    Small (one entry per station-year) -> collected to the driver, then broadcast."""
    return set(base.filter(lambda r: r[PRCP_MM] is not None)
                   .map(lambda r: ((r[STATION], r[YEAR]), 1))
                   .reduceByKey(lambda a, b: a + b)
                   .filter(lambda kv: kv[1] >= MIN_REPORTED_DAYS_YEAR)
                   .keys()
                   .collect())


def reported_precip(base, good):
    """Rows with a real precipitation value and a known country, from complete
    station-years only. good = broadcast set from complete_station_years."""
    return base.filter(lambda r: r[PRCP_MM] is not None and r[COUNTRY] is not None
                       and (r[STATION], r[YEAR]) in good.value)


def seasonal_averages(base, good):
    """((country, season), (avg_daily_mm, n_days)).
    Key = (country, season), value = (mm_sum, days) -> reduceByKey -> divide."""
    return (reported_precip(base, good)
            .map(lambda r: ((r[COUNTRY], r[SEASON]), (r[PRCP_MM], 1)))
            .reduceByKey(add_pairs)
            .mapValues(lambda s: (s[0] / s[1], s[1])))


def country_totals(base, good):
    """(country, (avg_daily_mm, n_days, n_stations)) over all seasons and years.

    n_stations: distinct stations that reported precipitation at least once.
    Computed with distinct() on (country, station), then counted per country."""
    reported = reported_precip(base, good)
    per_country = (reported.map(lambda r: (r[COUNTRY], (r[PRCP_MM], 1)))
                           .reduceByKey(add_pairs))
    n_stations = (reported.map(lambda r: (r[COUNTRY], r[STATION]))
                          .distinct()
                          .map(lambda kv: (kv[0], 1))
                          .reduceByKey(lambda a, b: a + b))
    return (per_country.join(n_stations)     # (country, ((sum, n), n_stations))
                       .mapValues(lambda v: (v[0][0] / v[0][1], v[0][1], v[1])))


def run(sc, base):
    """Run Analysis 3.B, write precip_seasonal.csv, return lines for summary.txt."""
    print("\n=== 3.B: precipitation ===")
    good = sc.broadcast(complete_station_years(base))
    print(f"   station-years with >= {MIN_REPORTED_DAYS_YEAR} reported days: {len(good.value)}")

    # 1) precip_seasonal.csv
    seasonal = seasonal_averages(base, good).cache()
    rows = (seasonal.map(lambda kv: (kv[0][0], kv[0][1], round(kv[1][0], 3), kv[1][1]))
                    .sortBy(lambda t: (t[0], SEASON_ORDER[t[1]])))
    save_csv(sc, rows, ("country_name", "season", "avg_daily_precip_mm", "n_days"),
             "precip_seasonal.csv")
    print(f"   {seasonal.count()} (country, season) rows")

    # 2) Wettest country (with minimum stations / days)
    totals = country_totals(base, good).collect()
    eligible = [(c, v) for c, v in totals
                if v[2] >= MIN_STATIONS_COUNTRY and v[1] >= MIN_DAYS_COUNTRY]
    print(f"\n   {len(eligible)} of {len(totals)} countries have >= {MIN_STATIONS_COUNTRY} "
          f"stations and >= {MIN_DAYS_COUNTRY} reported days")
    ranked = sorted(eligible, key=lambda kv: (-kv[1][0], kv[0]))
    for title, part in (("WETTEST", ranked[:TOP_N]), ("DRIEST", ranked[::-1][:TOP_N])):
        print(f"\n   Top {TOP_N} {title} (average daily precipitation, reported days):")
        for i, (country, (avg, n, n_st)) in enumerate(part, 1):
            print(f"   {i:>3}. {country:<28} {avg:6.2f} mm/day  (~{avg * 365:5.0f} mm/yr)"
                  f"  {n:>7} days, {n_st:>4} stations")

    if not ranked:   # tiny test inputs: no country meets the thresholds
        return [f"Wettest country ({year_span(base)}): no country with >= {MIN_STATIONS_COUNTRY} "
                f"stations and >= {MIN_DAYS_COUNTRY} reported days"]
    country, (avg, n, n_st) = ranked[0]
    return [f"Wettest country ({year_span(base)}, avg daily precipitation over reported days, "
            f">= {MIN_STATIONS_COUNTRY} stations, station-years >= {MIN_REPORTED_DAYS_YEAR} "
            f"reported days): {country} with {avg:.2f} mm/day "
            f"({n} days, {n_st} stations)"]


def demo(sc, base):
    """Sanity checks on the dev subset: season patterns we know."""
    print("\n=== 3.B demo: seasonal pattern per country ===")
    good = sc.broadcast(complete_station_years(base))
    table = dict(seasonal_averages(base, good).collect())
    countries = sorted({c for c, _ in table})
    print(f"   {'':<12}" + "".join(f"{s:>10}" for s in SEASON_ORDER))
    for c in countries:
        print(f"   {c:<12}" + "".join(
            f"{table[(c, s)][0]:10.2f}" if (c, s) in table else f"{'-':>10}"
            for s in SEASON_ORDER))
    print("   (mm/day, reported days only)")


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else DEV_INPUT
    sc = SparkContext(appName="analysis-3B-precipitation")
    sc.setLogLevel("ERROR")
    print(f"\nInput: {path}")

    base, acc = build_base(sc, path)
    print(f"Base rows: {base.count()}")
    print_accumulators(acc)

    demo(sc, base)
    for line in run(sc, base):
        print("\nSUMMARY:", line)
    sc.stop()
