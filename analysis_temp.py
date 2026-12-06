"""
Analysis 3.A - Temperature (PySpark RDD API).

    ./run.sh analysis_temp.py                         # dev subset, 3 years
    ./run.sh analysis_temp.py "data/gsod/*/*.csv"     # full data
    ./run.sh analysis_temp.py --part 1                # only the part-1 demo

  Part 1: monthly and yearly station averages, with minimum-valid-days thresholds.
  Part 2: trends (OLS slope) per station and country, rankings, warmest year,
          top daily MAX, output files.
"""
import math
import sys

from pyspark import SparkContext

from pipeline import (DEV_INPUT, build_base, print_accumulators, save_csv,
                      STATION, NAME, COUNTRY, DATE, YEAR, MONTH, TEMP_C, MAX_C, LAT, LON)

# A month/year only counts if the station reported TEMP on enough days.
# Without this, a station that only reported in July would get a "yearly mean"
# that is really a summer mean -> fake warm/cold years ("partial-year artefacts").
MIN_DAYS_MONTH = 20    # of ~30
MIN_DAYS_YEAR = 300    # of 365/366

# A trend needs the station/country in ALL years of the input. Which years those
# are is read from the data in run() (n_years), so the same code works for the
# E1 runs on 1 or 2 years. On the full input: 2022, 2023, 2024 -> n_years = 3.
MIN_STATIONS_COUNTRY = 3    # rankings ignore countries with fewer stations
TOP_N = 10

# Neighbour check for sensor glitches (see unconfirmed_hot_readings).
HOT_CHECK_C = 45.0           # readings at or above this must be confirmed
NEIGHBOUR_TOLERANCE_C = 5.0  # a neighbour must have recorded >= value - 5 C
CELL_DEG = 2.0               # grid cell size in degrees (~220 km)


# ---------------------------------------------------------------------------
# Part 1: averages
# ---------------------------------------------------------------------------

def add_pairs(a, b):
    """Combine two (sum, count) pairs. Used by every reduceByKey below."""
    return (a[0] + b[0], a[1] + b[1])


def station_month_sums(base):
    """((station, year, month), (temp_sum, n_days)) for every station-month."""
    return (base.filter(lambda r: r[TEMP_C] is not None)
                .map(lambda r: ((r[STATION], r[YEAR], r[MONTH]), (r[TEMP_C], 1)))
                .reduceByKey(add_pairs))


def station_year_sums(base):
    """((station, year), (temp_sum, n_days)) for every station-year.
    Built from the DAILY values, not from the 12 monthly averages: averaging
    averages would give a 20-day month the same weight as a 31-day month."""
    return (base.filter(lambda r: r[TEMP_C] is not None)
                .map(lambda r: ((r[STATION], r[YEAR]), (r[TEMP_C], 1)))
                .reduceByKey(add_pairs))


def station_info(base):
    """station -> (name, country). A station can appear with slightly different
    names over the years; max() picks one DETERMINISTICALLY, so two runs (e.g. the
    E4 fault-tolerance run) produce identical output."""
    return (base.map(lambda r: (r[STATION], (r[NAME], r[COUNTRY] or "")))
                .reduceByKey(max))


def monthly_averages(base):
    """Station-months with >= MIN_DAYS_MONTH valid days:
    ((station, year, month), (avg_temp_c, n_days))."""
    return (station_month_sums(base)
            .filter(lambda kv: kv[1][1] >= MIN_DAYS_MONTH)
            .mapValues(lambda s: (s[0] / s[1], s[1])))


def yearly_averages(base):
    """Station-years with >= MIN_DAYS_YEAR valid days:
    ((station, year), (avg_temp_c, n_days))."""
    return (station_year_sums(base)
            .filter(lambda kv: kv[1][1] >= MIN_DAYS_YEAR)
            .mapValues(lambda s: (s[0] / s[1], s[1])))


# ---------------------------------------------------------------------------
# Part 2: trends, rankings, outputs
# ---------------------------------------------------------------------------

def ols_slope(points):
    """Ordinary least-squares slope of y on x, for [(x, y), ...].
        slope = sum((x - x_mean) * (y - y_mean)) / sum((x - x_mean)^2)
    With x = 2022, 2023, 2024 this simplifies to (y_2024 - y_2022) / 2:
    the middle year has x - x_mean = 0, so it does not affect the slope at all.
    3 points = a short-term tendency, NOT a climate trend."""
    n = len(points)
    if n < 2:
        return None          # a slope needs at least 2 years (E1 runs on 1 year)
    x_mean = sum(x for x, _ in points) / n
    y_mean = sum(y for _, y in points) / n
    num = sum((x - x_mean) * (y - y_mean) for x, y in points)
    den = sum((x - x_mean) ** 2 for x, _ in points)
    return num / den


def complete_stations(base, n_years):
    """Stations with a valid yearly mean (>= MIN_DAYS_YEAR) in EVERY one of the
    n_years years of the input:
    (station, [(year, avg), ...] sorted by year).

    groupByKey is normally avoided (it ships every value through the shuffle),
    but here each station has at most 3 values, so it's cheap and readable."""
    return (yearly_averages(base)
            .map(lambda kv: (kv[0][0], (kv[0][1], kv[1][0])))   # (station, (year, avg))
            .groupByKey()
            .mapValues(sorted)
            .filter(lambda kv: len(kv[1]) == n_years))


def station_trends(base, info, n_years):
    """(station, (name, country, n_years, slope)) for complete stations."""
    return (complete_stations(base, n_years)
            .mapValues(ols_slope)
            .join(info)                                  # (station, (slope, (name, country)))
            .mapValues(lambda v: (v[1][0], v[1][1], n_years, v[0])))


def country_yearly_means(base, complete_ids):
    """((country, year), (mean_temp_c, n_days)) using ONLY complete stations.

    Same station set every year -> the yearly means are comparable. If a cold
    mountain station joined the network in 2024, a country would otherwise look
    colder in 2024 just because the station mix changed.
    Means come from summed DAILY values of all those stations (no averaging of
    station averages)."""
    return (station_year_sums(base)
            .filter(lambda kv: kv[0][0] in complete_ids.value)      # broadcast set
            .map(lambda kv: (kv[0][0], (kv[0][1], kv[1])))          # (station, (year, (sum, n)))
            .join(complete_ids_country(base, complete_ids))         # + country
            .filter(lambda kv: kv[1][1] != "")                      # drop unmapped countries
            .map(lambda kv: ((kv[1][1], kv[1][0][0]), kv[1][0][1])) # ((country, year), (sum, n))
            .reduceByKey(add_pairs)
            .mapValues(lambda s: (s[0] / s[1], s[1])))


def complete_ids_country(base, complete_ids):
    """(station, country) for complete stations."""
    return (station_info(base)
            .filter(lambda kv: kv[0] in complete_ids.value)
            .mapValues(lambda v: v[1]))


def country_trends(base, complete_ids, n_years):
    """(country, (slope, n_stations)) for countries with >= MIN_STATIONS_COUNTRY
    complete stations."""
    n_stations = (complete_ids_country(base, complete_ids)
                  .filter(lambda kv: kv[1] != "")
                  .map(lambda kv: (kv[1], 1))
                  .reduceByKey(lambda a, b: a + b))
    slopes = (country_yearly_means(base, complete_ids)
              .map(lambda kv: (kv[0][0], (kv[0][1], kv[1][0])))   # (country, (year, mean))
              .groupByKey()
              .mapValues(sorted)
              .filter(lambda kv: len(kv[1]) == n_years)
              .mapValues(ols_slope))
    return (slopes.join(n_stations)
                  .filter(lambda kv: kv[1][1] >= MIN_STATIONS_COUNTRY))


def warmest_year(base, complete_ids):
    """[(year, mean_temp_c, n_days)] over all complete stations, warmest first."""
    per_year = (station_year_sums(base)
                .filter(lambda kv: kv[0][0] in complete_ids.value)
                .map(lambda kv: (kv[0][1], kv[1]))       # (year, (sum, n))
                .reduceByKey(add_pairs)
                .mapValues(lambda s: (s[0] / s[1], s[1]))
                .collect())
    return sorted(((y, m, n) for y, (m, n) in per_year), key=lambda t: -t[1])


def cell_of(lat, lon):
    """Grid cell (row, col) of a position: 2-degree squares, ~220 km."""
    return (math.floor(lat / CELL_DEG), math.floor(lon / CELL_DEG))


def neighbour_keys(r):
    """For a hot reading, the 9 keys (date, cell) it wants support from:
    its own cell and the 8 cells around it."""
    row, col = cell_of(r[LAT], r[LON])
    return [((r[DATE], (row + dr, col + dc)), (r[STATION], r[MAX_C]))
            for dr in (-1, 0, 1) for dc in (-1, 0, 1)]


def unconfirmed_hot_readings(base):
    """Sensor-glitch filter. A daily MAX >= HOT_CHECK_C is CONFIRMED if ANOTHER
    station in the same or a neighbouring grid cell recorded a MAX within
    NEIGHBOUR_TOLERANCE_C of it on the same date. Real heatwaves hit a whole
    region (Agadir 2023: several stations at 47-50 C); a glitch is an isolated
    spike (St George Island, Alaska: 54 C while neighbours had ~8 C).

    -> RDD ((station, date), (name, country, max_c)) of UNconfirmed readings.
    """
    hot = base.filter(lambda r: r[MAX_C] is not None and r[MAX_C] >= HOT_CHECK_C)

    # Each hot reading "asks" 9 cells; each warm reading "answers" in its own cell.
    asks = hot.flatMap(neighbour_keys)
    answers = (base.filter(lambda r: r[MAX_C] is not None
                           and r[MAX_C] >= HOT_CHECK_C - NEIGHBOUR_TOLERANCE_C)
                   .map(lambda r: ((r[DATE], cell_of(r[LAT], r[LON])),
                                   (r[STATION], r[MAX_C]))))

    confirmed = (asks.join(answers)    # key (date, cell) -> (ask, answer) pairs
                     .filter(lambda kv: kv[1][1][0] != kv[1][0][0]   # another station
                             and kv[1][1][1] >= kv[1][0][1] - NEIGHBOUR_TOLERANCE_C)
                     .map(lambda kv: ((kv[1][0][0], kv[0][0]), None))  # (station, date)
                     .distinct())

    return (hot.map(lambda r: ((r[STATION], r[DATE]), (r[NAME], r[COUNTRY] or "", r[MAX_C])))
               .subtractByKey(confirmed))   # hot readings nobody confirmed


def top_max_stations(base, rejected, n=TOP_N):
    """Top n daily MAX temperatures, ONE (the hottest day) per station, so a single
    hot station can't fill the whole list. Ties broken by date -> deterministic.
    rejected: broadcast set of (station, date) glitches to skip.
    -> [(station, name, country, date, max_c)]"""
    best = (base.filter(lambda r: r[MAX_C] is not None
                        and (r[STATION], r[DATE]) not in rejected.value)
                .map(lambda r: (r[STATION], (r[MAX_C], r[DATE], r[NAME], r[COUNTRY] or "")))
                .reduceByKey(max))   # tuple max: highest MAX_C, then latest date
    return [(st, v[2], v[3], v[1], v[0])
            for st, v in best.takeOrdered(n, key=lambda kv: (-kv[1][0], kv[0]))]


def run(sc, base):
    """Run Analysis 3.A, write its 3 output files, return lines for summary.txt."""
    print("\n=== 3.A part 2: trends, rankings, outputs ===")
    info = station_info(base).cache()   # reused 3 times below

    # 1) temp_monthly.csv
    monthly = (monthly_averages(base)
               .map(lambda kv: (kv[0][0], (kv[0][1], kv[0][2], kv[1][0], kv[1][1])))
               .join(info)   # (station, ((year, month, avg, n), (name, country)))
               .map(lambda kv: (kv[1][1][1], kv[0], kv[1][1][0],
                                kv[1][0][0], kv[1][0][1], round(kv[1][0][2], 2), kv[1][0][3]))
               .sortBy(lambda t: (t[0], t[1], t[3], t[4])))
    save_csv(sc, monthly, ("country_name", "station_id", "station_name", "year", "month",
                           "avg_temp_c", "n_days"), "temp_monthly.csv")

    # Which years are in the input? (1 small job; 3 on the full data, 1-2 in E1 runs)
    years_in_data = sorted(base.map(lambda r: r[YEAR]).distinct().collect())
    n_years = len(years_in_data)
    span = f"{years_in_data[0]}-{years_in_data[-1]}"

    # 2) temp_yearly_trend.csv  (stations present in all years of the input)
    trends = station_trends(base, info, n_years).cache()
    rows = (trends.map(lambda kv: (kv[1][1], kv[0], kv[1][0], kv[1][2],
                                   None if kv[1][3] is None else round(kv[1][3], 3)))
                  .sortBy(lambda t: (t[0], t[1])))
    save_csv(sc, rows, ("country_name", "station_id", "station_name", "n_years",
                        "trend_c_per_year"), "temp_yearly_trend.csv")
    complete_ids = sc.broadcast(set(trends.keys().collect()))
    print(f"   stations with a valid mean in all {n_years} years ({span}): {len(complete_ids.value)}")

    # 3) Country trend rankings
    ct = [c for c in country_trends(base, complete_ids, n_years).collect()
          if c[1][0] is not None]                       # [(country, (slope, n_st))]
    # Only positive slopes can be "warming" and only negative ones "cooling":
    # otherwise, with few countries, the cooling list would show warming countries.
    warming = sorted((c for c in ct if c[1][0] > 0), key=lambda kv: (-kv[1][0], kv[0]))[:TOP_N]
    cooling = sorted((c for c in ct if c[1][0] < 0), key=lambda kv: (kv[1][0], kv[0]))[:TOP_N]
    print(f"\n   {len(ct)} countries with >= {MIN_STATIONS_COUNTRY} complete stations")
    for title, ranking in (("largest WARMING", warming), ("largest COOLING", cooling)):
        print(f"\n   Top {TOP_N} {title} slope (C/year):")
        for i, (country, (slope, n_st)) in enumerate(ranking, 1):
            print(f"   {i:>3}. {country:<28} {slope:+7.3f}   ({n_st} stations)")

    # 4) Warmest year (same station set every year)
    years = warmest_year(base, complete_ids)
    print("\n   Mean temperature per year (complete stations only):")
    for y, m, n in years:
        print(f"      {y}  {m:6.3f} C   ({n} station-days)")

    # 5) Glitch filter, then top_max_temp_stations.csv
    unconfirmed = unconfirmed_hot_readings(base).collect()
    n_hot = base.filter(lambda r: r[MAX_C] is not None and r[MAX_C] >= HOT_CHECK_C).count()
    print(f"\n   Neighbour check: {n_hot} readings >= {HOT_CHECK_C:.0f} C, "
          f"{len(unconfirmed)} NOT confirmed by a nearby station -> excluded")
    for (st, date), (name, country, tmax) in sorted(unconfirmed, key=lambda kv: -kv[1][2])[:TOP_N]:
        print(f"      rejected {tmax:5.1f} C  {date}  {name:<34} {country}")
    rejected = sc.broadcast({k for k, _ in unconfirmed})

    top = top_max_stations(base, rejected)
    print(f"\n   Top {TOP_N} daily MAX (hottest day per station):")
    for i, (st, name, country, date, tmax) in enumerate(top, 1):
        print(f"   {i:>3}. {tmax:6.1f} C  {date}  {name:<34} {country}")
    save_csv(sc, sc.parallelize([(i, name, country, date, round(tmax, 1))
                                 for i, (_, name, country, date, tmax) in enumerate(top, 1)], 1),
             ("rank", "station_name", "country_name", "date", "temp_max_c"),
             "top_max_temp_stations.csv")

    if not years:
        return [f"Warmest year ({span}): no station with >= {MIN_DAYS_YEAR} valid days"]
    y, m, _ = years[0]
    return [f"Warmest year ({span}, {len(complete_ids.value)} stations present all years): "
            f"{y} with mean {m:.2f} C"]


def demo_part1(sc, base):
    print("\n=== 3.A part 1: monthly & yearly averages ===")

    all_months = station_month_sums(base)
    monthly = monthly_averages(base)
    n_all, n_kept = all_months.count(), monthly.count()
    print(f"Station-months: {n_all} total, {n_kept} kept (>= {MIN_DAYS_MONTH} days), "
          f"{n_all - n_kept} dropped")

    all_years = station_year_sums(base)
    yearly = yearly_averages(base)
    y_all, y_kept = all_years.count(), yearly.count()
    print(f"Station-years : {y_all} total, {y_kept} kept (>= {MIN_DAYS_YEAR} days), "
          f"{y_all - y_kept} dropped")

    # Which station-years were dropped, and how many days did they have?
    dropped = all_years.filter(lambda kv: kv[1][1] < MIN_DAYS_YEAR).collect()
    info = dict(station_info(base).collect())   # small: one entry per station
    print("\nDropped station-years (too few days):")
    for (st, yr), (_, n) in sorted(dropped)[:8]:
        print(f"   {info[st][0]:<34} {yr}  {n:>3} days")
    if len(dropped) > 8:
        print(f"   ... and {len(dropped) - 8} more")

    # Known stations: compare with public climate normals (validation check).
    print("\nYearly mean temperature, known stations (n_days in brackets):")
    known = {"LISBOA, PO": "~17.4 C", "SYDNEY OBSERVATORY HILL, AS": "~18.4 C",
             "JAN MAYEN NOR NAVY, NO": "~ -0.5 C"}
    ids = {st for st, (name, _) in info.items() if name in known}
    rows = yearly.filter(lambda kv: kv[0][0] in ids).collect()
    for (st, yr), (avg, n) in sorted(rows, key=lambda kv: (info[kv[0][0]][0], kv[0][1])):
        name = info[st][0]
        print(f"   {name:<28} {yr}  {avg:6.2f} C  ({n} days)   normal {known[name]}")

    # Monthly profile for Lisbon vs Sydney in 2023: hemispheres are opposite.
    print("\nMonthly mean 2023 (C):   " + " ".join(f"{m:>5}" for m in range(1, 13)))
    for name in ("LISBOA, PO", "SYDNEY OBSERVATORY HILL, AS"):
        st = next(s for s, (n, _) in info.items() if n == name)
        months = dict(monthly.filter(lambda kv: kv[0][0] == st and kv[0][1] == 2023)
                             .map(lambda kv: (kv[0][2], kv[1][0])).collect())
        print(f"   {name[:21]:<21} " +
              " ".join(f"{months[m]:5.1f}" if m in months else "    -" for m in range(1, 13)))


if __name__ == "__main__":
    args = sys.argv[1:]
    part = None
    if args and args[0] == "--part":
        part, args = int(args[1]), args[2:]
    path = args[0] if args else DEV_INPUT

    sc = SparkContext(appName="analysis-3A-temperature")
    sc.setLogLevel("ERROR")
    print(f"\nInput: {path}")

    base, acc = build_base(sc, path)
    print(f"Base rows: {base.count()}")
    print_accumulators(acc)

    if part in (None, 1):
        demo_part1(sc, base)
    if part in (None, 2):
        for line in run(sc, base):
            print("\nSUMMARY:", line)
    sc.stop()
