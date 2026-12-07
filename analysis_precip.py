"""
analysis 3.b: precipitation (seasonal average per country, wettest country).
    ./run.sh analysis_precip.py                        # dev subset
    ./run.sh analysis_precip.py "data/gsod/*/*.csv"    # full data
averages use reported days only: missing (99.99), flag I/H and synop artefacts are excluded, not 0 mm.
"""
import sys

from pyspark import SparkContext

from pipeline import (DEV_INPUT, build_base, print_accumulators, save_csv, year_span,
                      STATION, COUNTRY, YEAR, SEASON, PRCP_MM)

# a station-year counts only with >= 300 reported days (wet-days-only reporters inflate averages)
# tested 1/60/120/180/240/300: only 300 brings portugal, uk, usa close to their climate normals
MIN_REPORTED_DAYS_YEAR = 300

# wettest-country ranking: enough stations and days, so one rainy island station can't win
MIN_STATIONS_COUNTRY = 3
MIN_DAYS_COUNTRY = 1000      # reported days, all seasons and years together
TOP_N = 10
SEASON_ORDER = {"Winter": 0, "Spring": 1, "Summer": 2, "Autumn": 3}


def add_pairs(a, b):
    """(sum, count) + (sum, count)."""
    return (a[0] + b[0], a[1] + b[1])


def complete_station_years(base):
    """set of (station, year) with >= MIN_REPORTED_DAYS_YEAR reported days (small: collected, then broadcast)."""
    return set(base.filter(lambda r: r[PRCP_MM] is not None)
                   .map(lambda r: ((r[STATION], r[YEAR]), 1))
                   .reduceByKey(lambda a, b: a + b)
                   .filter(lambda kv: kv[1] >= MIN_REPORTED_DAYS_YEAR)
                   .keys()
                   .collect())


def reported_precip(base, good):
    """rows with a real prcp value, a known country, and a complete station-year (good = broadcast set)."""
    return base.filter(lambda r: r[PRCP_MM] is not None and r[COUNTRY] is not None
                       and (r[STATION], r[YEAR]) in good.value)


def seasonal_averages(base, good):
    """((country, season), (avg_daily_mm, n_days)) via (sum, count) + reduceByKey."""
    return (reported_precip(base, good)
            .map(lambda r: ((r[COUNTRY], r[SEASON]), (r[PRCP_MM], 1)))
            .reduceByKey(add_pairs)
            .mapValues(lambda s: (s[0] / s[1], s[1])))


def country_totals(base, good):
    """(country, (avg_daily_mm, n_days, n_stations)) over all seasons and years.
    n_stations = distinct (country, station) pairs counted per country."""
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
    """analysis 3.b: writes precip_seasonal.csv, returns the wettest-country line for summary.txt."""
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

    # 2) wettest country (minimum stations and days)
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

    if not ranked:   # tiny inputs: no country meets the thresholds
        return [f"Wettest country ({year_span(base)}): no country with >= {MIN_STATIONS_COUNTRY} "
                f"stations and >= {MIN_DAYS_COUNTRY} reported days"]
    country, (avg, n, n_st) = ranked[0]
    return [f"Wettest country ({year_span(base)}, avg daily precipitation over reported days, "
            f">= {MIN_STATIONS_COUNTRY} stations, station-years >= {MIN_REPORTED_DAYS_YEAR} "
            f"reported days): {country} with {avg:.2f} mm/day "
            f"({n} days, {n_st} stations)"]


def demo(sc, base):
    """demo: seasonal table per country (mm/day) to eyeball known patterns."""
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
