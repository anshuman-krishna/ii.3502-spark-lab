"""
Phase 4 - Validation checks (the plan's mandatory list), on the shared base RDD.

Called from main.py:  run(sc, base, acc) -> list of report lines
(also written to output/validation_report.txt).

  1. Plausible ranges   (min/max per field, MIN <= TEMP <= MAX)
  2. Coverage           (first/last date and number of dates per year)
  3. Hemisphere         (Southern Hemisphere countries warmest in Dec-Feb)
  4. Known stations     (yearly means of Paris, Lisbon, Oslo vs climate normals)
  5. Country mapping    (unmapped codes, 5 random station -> country checks)
  6. Data-quality counters (the accumulators)
"""
import datetime as dt

from analysis_temp import yearly_averages
from pipeline import (STATION, NAME, COUNTRY, DATE, YEAR, SEASON,
                      TEMP_C, MAX_C, MIN_C, PRCP_MM, GUST_KN, extract_fips)

YEARS = (2022, 2023, 2024)

# Plausible physical limits (world records: -89.2 C Vostok, 56.7 C Death Valley).
TEMP_LIMITS_C = (-90.0, 57.0)
# GSOD computes TEMP (mean) and MAX/MIN from different reports, so tiny
# inconsistencies are normal; only count violations larger than this.
ORDER_TOLERANCE_C = 0.5

SOUTHERN = ("AUSTRALIA", "ARGENTINA", "SOUTH AFRICA", "NEW ZEALAND", "CHILE")
NORTHERN = ("FRANCE", "CANADA", "JAPAN")

# Approximate 1991-2020 annual mean temperatures (cite a source in the report).
KNOWN_STATIONS = {
    "07156099999": ("PARIS MONTSOURIS", 12.5),
    "08536099999": ("LISBOA", 17.4),
    "01492099999": ("OSLO BLINDERN", 6.9),
}


def check_ranges(base, out):
    """1) min/max per field in ONE pass each: RDD.stats() returns a StatCounter
    (count, mean, stdev, min, max) computed with a single aggregate."""
    out.append("1. PLAUSIBLE RANGES")
    fields = (("TEMP", TEMP_C, "C"), ("MAX", MAX_C, "C"), ("MIN", MIN_C, "C"),
              ("PRCP", PRCP_MM, "mm"), ("GUST", GUST_KN, "kn"))
    ok = True
    for label, idx, unit in fields:
        s = base.map(lambda r: r[idx]).filter(lambda v: v is not None).stats()
        out.append(f"   {label:<5} n={s.count():>9}  min {s.min():8.2f}  max {s.max():8.2f}  "
                   f"mean {s.mean():7.2f} {unit}")
        if unit == "C" and not (TEMP_LIMITS_C[0] <= s.min() and s.max() <= TEMP_LIMITS_C[1]):
            ok = False
    out.append(f"   All temperatures within {TEMP_LIMITS_C} C "
               f"(no 9999.9-derived values): {'YES' if ok else 'NO - see above'}")

    both = base.filter(lambda r: None not in (r[TEMP_C], r[MAX_C], r[MIN_C]))
    n = both.count()
    bad = both.filter(lambda r: r[MIN_C] > r[TEMP_C] + ORDER_TOLERANCE_C
                      or r[TEMP_C] > r[MAX_C] + ORDER_TOLERANCE_C).count()
    out.append(f"   MIN <= TEMP <= MAX (tolerance {ORDER_TOLERANCE_C} C): "
               f"{bad} of {n} rows violate it ({100 * bad / n:.3f}%)")


LOW_COVERAGE_SHARE = 0.5   # a date is "under-reported" if < 50% of the median station count


def check_coverage(base, out):
    """2) Per year: first/last date, dates present, and UNDER-REPORTED dates.
    Counting stations per date (not just whether a date exists) matters: in 2024,
    11 dates exist but only ~20-30% of stations reported on them."""
    out.append("2. COVERAGE & COMPLETENESS")
    per_date = (base.map(lambda r: ((r[YEAR], r[DATE]), 1))
                    .reduceByKey(lambda a, b: a + b)
                    .collect())                       # <= ~1,100 (year, date) pairs
    for year in YEARS:
        counts = {d: n for (y, d), n in per_date if y == year}
        if not counts:
            out.append(f"   {year}: NO DATA")
            continue
        n_days = (dt.date(year + 1, 1, 1) - dt.date(year, 1, 1)).days
        calendar = {(dt.date(year, 1, 1) + dt.timedelta(i)).isoformat() for i in range(n_days)}
        missing = sorted(calendar - set(counts))
        median = sorted(counts.values())[len(counts) // 2]
        low = sorted(d for d, n in counts.items() if n < LOW_COVERAGE_SHARE * median)
        ds = sorted(counts)
        out.append(f"   {year}: {ds[0]} .. {ds[-1]}  {len(ds)}/{n_days} dates, "
                   f"median {median} stations/day"
                   + (f", missing: {', '.join(m[5:] for m in missing)}" if missing else ""))
        if low:
            out.append(f"         under-reported (< {LOW_COVERAGE_SHARE:.0%} of median): " +
                       ", ".join(f"{d[5:]} ({counts[d]})" for d in low))
    out.append("   Thresholds used: temperature month >= 20 days, year >= 300 days; "
               "precipitation station-year >= 300 reported days.")


def check_hemisphere(base, out):
    """3) Warmest season per country: Dec-Feb must be warmest in the south."""
    out.append("3. HEMISPHERE CHECK (warmest season by mean TEMP)")
    wanted = set(SOUTHERN + NORTHERN)
    avg = (base.filter(lambda r: r[COUNTRY] in wanted and r[TEMP_C] is not None)
               .map(lambda r: ((r[COUNTRY], r[SEASON]), (r[TEMP_C], 1)))
               .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
               .mapValues(lambda s: s[0] / s[1])
               .collect())
    for country in SOUTHERN + NORTHERN:
        seasons = {s: t for (c, s), t in avg if c == country}
        if not seasons:
            continue
        warmest = max(seasons, key=seasons.get)
        # Our seasons are already flipped for lat < 0, so "Summer" = Dec-Feb in the south.
        months = "Dec-Feb" if country in SOUTHERN else "Jun-Aug"
        out.append(f"   {country:<13} warmest = {warmest:<6} ({seasons[warmest]:5.1f} C)  "
                   f"expected Summer = {months}: {'OK' if warmest == 'Summer' else 'CHECK'}")


def check_known_stations(base, out):
    """4) Yearly means of well-known stations vs approximate climate normals."""
    out.append("4. KNOWN STATIONS vs CLIMATE NORMALS (approx. 1991-2020)")
    ids = set(KNOWN_STATIONS)
    rows = sorted(yearly_averages(base.filter(lambda r: r[STATION] in ids)).collect())
    for (st, year), (avg, n) in rows:
        name, normal = KNOWN_STATIONS[st]
        out.append(f"   {name:<17} {year}  {avg:6.2f} C  ({n} days)  normal ~{normal} C  "
                   f"diff {avg - normal:+.1f}")


def check_mapping(base, acc, out):
    """5) Unmapped country codes + 5 random station -> country mappings."""
    out.append("5. COUNTRY MAPPING")
    stations = base.map(lambda r: (r[STATION], r[NAME], r[COUNTRY])).distinct().cache()
    unmapped = stations.filter(lambda t: t[2] is None).collect()
    codes = {}
    for _, name, _ in unmapped:
        code = extract_fips(name) or "(no code)"
        codes[code] = codes.get(code, 0) + 1
    out.append(f"   Stations: {stations.count()} mapped+unmapped; unmapped stations: "
               f"{len(unmapped)} ({acc['unmapped_rows'].value} rows)")
    out.append("   Unmapped codes: " + ", ".join(f"{c} x{n}" for c, n in sorted(codes.items())))
    out.append(f"   Rows dropped for missing LATITUDE/NAME (no_location): {acc['no_location'].value}")
    out.append("   5 random mappings (seed 42, verify by hand against country-list.txt):")
    for st, name, country in stations.filter(lambda t: t[2] is not None).takeSample(False, 5, seed=42):
        out.append(f"      {st}  {name:<36} -> {extract_fips(name)} -> {country}")


def check_counters(acc, out):
    """6) The accumulators (counted exactly once thanks to persist in build_base)."""
    out.append("6. DATA-QUALITY COUNTERS (accumulators)")
    for name, a in acc.items():
        out.append(f"   {name:<16} {a.value:>10}")
    out.append("   Note: Spark retries of failed tasks can over-count accumulators "
               "updated inside transformations.")


def run(sc, base, acc):
    out = ["VALIDATION REPORT", ""]
    for check in (check_ranges, check_coverage, check_hemisphere, check_known_stations):
        check(base, out)
        out.append("")
    check_mapping(base, acc, out)
    out.append("")
    check_counters(acc, out)
    return out
