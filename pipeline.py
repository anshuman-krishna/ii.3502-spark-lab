"""
Shared core pipeline for the NOAA GSOD climate lab (PySpark, RDD API only).

Built step by step (run one demo with: ./run.sh pipeline.py --step N):
  Step 2: load raw CSV lines and parse them safely.
  Step 3: clean sentinels, convert units, FRSHTT flags, accumulators.
  Step 4: year/month, season (hemisphere-aware), country via broadcast.
  Step 5: project to needed fields (tuples) + persist(MEMORY_AND_DISK) -> build_base().
"""
import csv
import sys

from pyspark import SparkContext

# Data layout: data/gsod/<year>/<station>.csv for 2022, 2023, 2024.
# "*" in the year position = all three years (Hadoop glob).
FULL_INPUT = "data/gsod/*/*.csv"

# Small development subset (all 3 years): Norway+Svalbard (0100*),
# Portugal+Cape Verde (085*), Sydney area (9476*, Southern Hemisphere).
# Pass a different path/glob on the command line to run on more data.
DEV_INPUT = "data/gsod/*/0100*.csv,data/gsod/*/085*.csv,data/gsod/*/9476*.csv"
COUNTRY_LIST = "data/country-list.txt"

# Every GSOD CSV has exactly these 28 columns, in this order.
# We look columns up by name -> index so the code never uses "magic numbers".
COLUMNS = [
    "STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION", "NAME",
    "TEMP", "TEMP_ATTRIBUTES", "DEWP", "DEWP_ATTRIBUTES",
    "SLP", "SLP_ATTRIBUTES", "STP", "STP_ATTRIBUTES",
    "VISIB", "VISIB_ATTRIBUTES", "WDSP", "WDSP_ATTRIBUTES",
    "MXSPD", "GUST", "MAX", "MAX_ATTRIBUTES", "MIN", "MIN_ATTRIBUTES",
    "PRCP", "PRCP_ATTRIBUTES", "SNDP", "FRSHTT",
]
COL = {name: i for i, name in enumerate(COLUMNS)}  # e.g. COL["NAME"] == 5


def is_header(line):
    """Each station file starts with a header line. textFile() merges all files,
    so the header appears once PER FILE -> we must filter them all out."""
    return line.startswith('"STATION"')


def parse_line(line):
    """Turn one raw CSV line into a list of 28 strings, or None if malformed.

    We use the csv module, NOT line.split(","), because station names contain
    commas inside quotes, e.g. "LISBOA GEOFISICA, PO".
    """
    try:
        fields = next(csv.reader([line]))
    except Exception:  # broken quoting, etc.
        return None
    if len(fields) != len(COLUMNS):  # truncated / extra columns
        return None
    return [f.strip() for f in fields]  # values are padded with spaces: "  26.6"


def load_raw(sc, path, acc=None):
    """RDD of parsed rows (lists of 28 strings). Headers and malformed rows removed.
    If accumulators are given, malformed rows are counted in acc["malformed"]."""
    lines = sc.textFile(path)                  # one element per line, across all files
    data_lines = lines.filter(lambda l: not is_header(l))
    parsed = data_lines.map(parse_line)

    def keep(row):
        if row is None:
            if acc is not None:
                acc["malformed"].add(1)
            return False
        return True

    return parsed.filter(keep)


# ---------------------------------------------------------------------------
# Step 3: cleaning, unit conversion, data-quality accumulators
# ---------------------------------------------------------------------------

# NOAA marks a missing value with a "sentinel" number instead of leaving it empty.
SENTINELS = {
    "TEMP": 9999.9, "MAX": 9999.9, "MIN": 9999.9,   # degrees Fahrenheit
    "PRCP": 99.99,                                  # inches
    "WDSP": 999.9, "GUST": 999.9,                   # knots
}

FRSHTT_FLAGS = ("fog", "rain", "snow", "hail", "thunder", "tornado")  # in string order

# PRCP_ATTRIBUTES flags that mean "this 0.00 is NOT a real measurement" (NOAA GSOD docs):
#   I = station did not report any precipitation for the day -> unknown, not zero
#   H = reported 0, but hourly observations show precipitation occurred -> incomplete
# They are ~35% of all PRCP values (Brazil 98%, India 63%): keeping them as 0 mm
# would make whole countries look like deserts. A-G are real measured totals: kept.
PRCP_UNREPORTED_FLAGS = ("I", "H")

# Hidden sentinel: 3.90-3.93 inches = 99.0-99.9 mm. In the WMO SYNOP code, precipitation
# 990 = "trace" and 991-999 = 0.1-0.9 mm; upstream these codes were decoded as real
# millimetres. So a "99 mm" day is really < 1 mm. Found as a spike in the value
# histogram (3.90: 1064x, 3.91: 754x vs 3.95: 15x), mostly Armenia/Azerbaijan,
# often on days with no rain flag. The true amount is unknown -> treated as missing.
PRCP_SYNOP_ARTEFACT_IN = (3.90, 3.93)   # inclusive range, inches


def f_to_c(f):
    return (f - 32) * 5 / 9


def in_to_mm(inches):
    return inches * 25.4


def kn_to_kmh(knots):
    return knots * 1.852


def make_accumulators(sc):
    """Counters that workers can add to and only the driver can read.
    One for malformed rows, one per field for missing (sentinel) values.
    (The unmapped-country accumulator comes in step 4.)"""
    acc = {"malformed": sc.accumulator(0)}
    for field in SENTINELS:
        acc["missing_" + field] = sc.accumulator(0)
    acc["unreported_PRCP"] = sc.accumulator(0) # PRCP 0.00 with flag I or H -> treated as missing
    acc["synop_PRCP"] = sc.accumulator(0)      # PRCP 3.90-3.93 in = mis-decoded SYNOP code -> missing
    acc["no_location"] = sc.accumulator(0)    # station has no LATITUDE/NAME -> row dropped
    acc["unmapped_rows"] = sc.accumulator(0)  # step 4: rows whose country code isn't in the list
    return acc


def read_measure(row, field, acc):
    """Return the field as a float, or None if it holds the sentinel (or is empty).
    The sentinel check happens BEFORE any maths: otherwise 9999.9 F would turn
    into a believable-looking 5537.7 C."""
    text = row[COL[field]]
    value = float(text) if text else None
    if value is None or value == SENTINELS[field]:
        acc["missing_" + field].add(1)
        return None
    return value


def clean_row(row, acc):
    """Parsed row (28 strings) -> dict of typed, converted values.

    A missing metric becomes None; the row itself is KEPT, so a day with no GUST
    still counts for temperature and precipitation analyses.
    Returns None (and counts it as malformed) if a value can't be read at all.
    """
    # 38 stations (IDs 999999xxxxx) have an empty LATITUDE and NAME: without them
    # we can't compute a season or a country, so the row is dropped - but counted
    # separately from "malformed" so the report can explain it.
    if not row[COL["LATITUDE"]]:
        acc["no_location"].add(1)
        return None
    try:
        temp = read_measure(row, "TEMP", acc)
        tmax = read_measure(row, "MAX", acc)
        tmin = read_measure(row, "MIN", acc)
        prcp = read_measure(row, "PRCP", acc)
        if prcp is not None and row[COL["PRCP_ATTRIBUTES"]] in PRCP_UNREPORTED_FLAGS:
            acc["unreported_PRCP"].add(1)
            prcp = None
        if prcp is not None and PRCP_SYNOP_ARTEFACT_IN[0] <= prcp <= PRCP_SYNOP_ARTEFACT_IN[1]:
            acc["synop_PRCP"].add(1)
            prcp = None
        wdsp = read_measure(row, "WDSP", acc)
        gust = read_measure(row, "GUST", acc)

        # FRSHTT stays a 6-character STRING: as an int, "010000" would become 10000
        # and we couldn't tell which position (= which event) was set.
        frshtt = row[COL["FRSHTT"]]
        if len(frshtt) != 6 or not frshtt.isdigit():
            raise ValueError("bad FRSHTT " + frshtt)

        return {
            "station": row[COL["STATION"]],
            "date": row[COL["DATE"]],
            "name": row[COL["NAME"]],
            "lat": float(row[COL["LATITUDE"]]),
            "lon": float(row[COL["LONGITUDE"]]),
            "temp_c": None if temp is None else f_to_c(temp),
            "max_c": None if tmax is None else f_to_c(tmax),
            "min_c": None if tmin is None else f_to_c(tmin),
            "prcp_mm": None if prcp is None else in_to_mm(prcp),
            "wdsp_kmh": None if wdsp is None else kn_to_kmh(wdsp),
            "gust_kmh": None if gust is None else kn_to_kmh(gust),
            "gust_kn": gust,  # kept in knots too: the high-wind threshold is ">= 34 kn"
            "wdsp_kn": wdsp,  # mean wind in knots: for the gust-factor check (3.C)
            "frshtt": frshtt,
            # "011000"[1] == "1" -> rain is True. One boolean per position.
            **{flag: frshtt[i] == "1" for i, flag in enumerate(FRSHTT_FLAGS)},
        }
    except (ValueError, IndexError):
        acc["malformed"].add(1)
        return None


def load_clean(sc, path, acc):
    """Steps 2 + 3: RDD of cleaned dicts."""
    return (load_raw(sc, path, acc)
            .map(lambda row: clean_row(row, acc))
            .filter(lambda r: r is not None))


def print_accumulators(acc):
    for name, a in acc.items():
        print(f"   {name:<14} {a.value}")


# ---------------------------------------------------------------------------
# Step 4: enrichment - year/month, season, country (broadcast)
# ---------------------------------------------------------------------------

def load_country_map(path=COUNTRY_LIST):
    """Read country-list.txt on the DRIVER (plain Python, it's tiny) into
    {FIPS_code: country_name}. Fixed-width file:
        AS          AUSTRALIA
        ^^ code (cols 0-1)   ^ name starts at col 12
    The first line is a header ("FIPS ID  COUNTRY NAME"), then a blank line."""
    countries = {}
    with open(path, encoding="latin-1") as f:
        for line in f:
            code, name = line[:2].strip(), line[12:].strip()
            if len(code) == 2 and name and not line.startswith("FIPS"):
                countries[code] = name
    return countries


def extract_fips(station_name):
    """The country code is the LAST 2 letters of NAME:
        "LISBOA GEOFISICA, PO"        -> "PO"
        "TWENTYNINE PALMS MC, CA US"  -> "US"   (US names have the state first)
    Blank or odd names (e.g. "FORMER MIKE") -> None."""
    parts = station_name.split()
    if not parts:
        return None
    last = parts[-1]
    return last if len(last) == 2 and last.isalpha() and last.isupper() else None


# Meteorological seasons (whole months), Northern Hemisphere view.
NORTH_SEASON = {12: "Winter", 1: "Winter", 2: "Winter",
                3: "Spring", 4: "Spring", 5: "Spring",
                6: "Summer", 7: "Summer", 8: "Summer",
                9: "Autumn", 10: "Autumn", 11: "Autumn"}
OPPOSITE = {"Winter": "Summer", "Summer": "Winter", "Spring": "Autumn", "Autumn": "Spring"}


def season_of(month, lat):
    """South of the equator the seasons are flipped: January is SUMMER in Sydney."""
    season = NORTH_SEASON[month]
    return season if lat >= 0 else OPPOSITE[season]


def enrich_row(r, countries_bc, acc):
    """Add year, month, season, fips, country to a cleaned row.
    countries_bc is a BROADCAST variable: read it with .value on the worker."""
    year, month = int(r["date"][0:4]), int(r["date"][5:7])  # "2024-01-02"
    fips = extract_fips(r["name"])
    country = countries_bc.value.get(fips)                  # None if not found
    if country is None:
        acc["unmapped_rows"].add(1)
    return {**r,  # copy - never modify an RDD element in place
            "year": year, "month": month, "season": season_of(month, r["lat"]),
            "fips": fips, "country": country}


def load_enriched(sc, path, acc, countries_bc):
    """Steps 2 + 3 + 4."""
    return load_clean(sc, path, acc).map(lambda r: enrich_row(r, countries_bc, acc))


# ---------------------------------------------------------------------------
# Step 5: projection (only needed fields, as tuples) + persist
# ---------------------------------------------------------------------------

# Fields the analyses need, in tuple order. A dict repeats every key name in
# every record; a tuple stores only the values -> much less memory.
KEEP = ("station", "name", "country", "date", "year", "month", "season",
        "temp_c", "max_c", "min_c", "prcp_mm", "gust_kn",
        "thunder", "snow", "hail", "tornado",
        "lat", "lon",   # lat/lon: for the neighbour check of hot readings (3.A)
        "wdsp_kn")      # mean wind: for the gust-factor check of the highest gust (3.C)
# Index constants so analyses read r[TEMP_C] instead of r[7].
(STATION, NAME, COUNTRY, DATE, YEAR, MONTH, SEASON,
 TEMP_C, MAX_C, MIN_C, PRCP_MM, GUST_KN,
 THUNDER, SNOW, HAIL, TORNADO,
 LAT, LON,
 WDSP_KN) = range(len(KEEP))


def project(r):
    """Enriched dict -> compact tuple with only the KEEP fields."""
    return tuple(r[k] for k in KEEP)


# textFile gives ~1 partition per file: 12,159 for the full year -> 12,159 tiny
# tasks per action, where scheduling overhead dominates (57 s per action!).
# coalesce() merges partitions WITHOUT a shuffle (narrow), so it is pipelined
# into the reading stage: 16 tasks, each reading ~760 files.
BASE_PARTITIONS = 16


# Caching experiment switch (main.py --no-persist): when False, build_base returns
# the plain lazy RDD -> EVERY action re-reads and re-parses all the CSV files,
# and the accumulators are counted once per re-read (over-counted).
PERSIST = True


def build_base(sc, path):
    """The full shared pipeline (steps 2-5). Every analysis starts from this RDD.

    Returns (base_rdd, acc). The RDD is persisted and already MATERIALISED
    (one count() has run), so:
      - the accumulators are final and correct (counted exactly once),
      - every analysis afterwards reads the cleaned data from memory/disk
        instead of re-reading and re-parsing all the CSV files.
    """
    from pyspark import StorageLevel

    choose_output_dir(path)
    acc = make_accumulators(sc)
    countries_bc = sc.broadcast(load_country_map())
    base = (load_enriched(sc, path, acc, countries_bc)
            .map(project)
            .coalesce(BASE_PARTITIONS)                  # 12,159 tiny partitions -> 16
            .setName("gsod_base"))                      # name shown in the Storage tab
    if not PERSIST:
        return base, acc                                # lazy: nothing read yet
    base.persist(StorageLevel.MEMORY_AND_DISK)          # spill to disk if RAM is full
    base.count()                                        # action -> fill cache + accumulators
    return base, acc


def year_span(base):
    """'2022-2024' from the data itself (1 small job), for labels in summary lines."""
    years = base.map(lambda r: r[YEAR]).distinct().collect()
    return f"{min(years)}-{max(years)}"


def storage_info(sc):
    """What the Storage tab of the Spark UI shows, read from the driver."""
    for info in sc._jsc.sc().getRDDStorageInfo():
        print(f"   {info.name():<16} cached partitions {info.numCachedPartitions()}/"
              f"{info.numPartitions()}  memory {info.memSize() / 1e6:6.2f} MB  "
              f"disk {info.diskSize() / 1e6:6.2f} MB")


# ---------------------------------------------------------------------------
# Output: one CSV file per result (shared by all analyses)
# ---------------------------------------------------------------------------

# ONLY the full input (all 3 years, all stations) writes to output/. Every other
# input (dev subset, one year, one country...) goes to output/dev/, so a test run
# can never overwrite the real results. Set by build_base() from the input.
OUTPUT_DIR = "output"


def choose_output_dir(path):
    global OUTPUT_DIR
    OUTPUT_DIR = "output" if path == FULL_INPUT else "output/dev"
    return OUTPUT_DIR


def to_csv_line(values):
    """Tuple -> one CSV line. Uses the csv module so that a station name with a
    comma ("LISBOA GEOFISICA, PO") is quoted - the mirror image of step 2."""
    import io
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(values)
    return buf.getvalue()


def save_csv(sc, rows, header, filename, out_dir=None):
    """Write an RDD of tuples to out_dir/filename as ONE CSV file with a header.

    rows must already be sorted (sortBy) so the file is identical on every run
    (needed to prove E4's output == normal run's output).
    Spark always writes a DIRECTORY of part-files; coalesce(1) makes it a single
    part-00000, which we then move to the final file name.
    """
    import glob
    import os
    import shutil

    out_dir = out_dir or OUTPUT_DIR      # read at CALL time (set by build_base)

    tmp_dir = os.path.join(out_dir, "_tmp_" + filename)
    shutil.rmtree(tmp_dir, ignore_errors=True)          # saveAsTextFile refuses to overwrite
    lines = sc.parallelize([to_csv_line(header)], 1).union(rows.map(to_csv_line))
    lines.coalesce(1).saveAsTextFile(tmp_dir)           # header partition comes first
    part = glob.glob(os.path.join(tmp_dir, "part-00000*"))[0]
    shutil.move(part, os.path.join(out_dir, filename))
    shutil.rmtree(tmp_dir)
    print(f"   wrote {os.path.join(out_dir, filename)}")


# ---------------------------------------------------------------------------
# Demos: one per step.   ./run.sh pipeline.py --step 4 [input_glob]
# ---------------------------------------------------------------------------

def demo_step2(sc, path):
    print("\n=== Step 2: load & parse ===")
    lines = sc.textFile(path)
    print(f"Partitions: {lines.getNumPartitions()}  (roughly one per small file)")
    print(f"Raw lines (incl. headers): {lines.count()}")

    # Why not split(",")? Show it on one real line.
    sample = lines.filter(lambda l: not is_header(l)).first()
    naive, good = sample.split(","), parse_line(sample)
    print(f"split(',') -> {len(naive)} fields, NAME = {naive[COL['NAME']]!r}, "
          f"TEMP = {naive[COL['TEMP']]!r}   <- wrong, shifted by one")
    print(f"csv.reader -> {len(good)} fields, NAME = {good[COL['NAME']]!r}, "
          f"TEMP = {good[COL['TEMP']]!r}")
    print(f"Parsed data rows: {load_raw(sc, path).count()}")


def demo_step3(sc, path):
    print("\n=== Step 3: cleaning ===")
    acc = make_accumulators(sc)
    clean = load_clean(sc, path, acc)

    # Raw vs clean for the 2nd row of Jan Mayen (it has PRCP = 99.99 = missing).
    raw2 = load_raw(sc, path).take(2)[1]
    print("Raw  :", {c: raw2[COL[c]] for c in ("DATE", "TEMP", "MAX", "PRCP", "GUST", "FRSHTT")})
    c2 = clean_row(raw2, make_accumulators(sc))  # throwaway counters, just for the demo
    print("Clean:", {k: (round(v, 1) if isinstance(v, float) else v)
                     for k, v in c2.items() if k not in ("station", "name", "lat")})

    # First action on `clean` -> this is when the accumulators actually get filled.
    print(f"\nClean rows: {clean.count()}")
    print("Accumulators after 1st action:")
    print_accumulators(acc)

    temps = clean.map(lambda r: r["temp_c"]).filter(lambda v: v is not None)
    print(f"\nTEMP range: {temps.min():.1f} .. {temps.max():.1f} C")
    # Each action RE-RUNS the whole lineage (no persist yet) -> counted again.
    print("Accumulators after 3 actions (count, min, max) -> over-counted:")
    print_accumulators(acc)


def demo_step4(sc, path):
    print("\n=== Step 4: enrichment ===")
    countries = load_country_map()
    print(f"country-list.txt -> {len(countries)} codes, e.g. "
          f"PO={countries['PO']}, AS={countries['AS']}, US={countries['US']}")
    for n in ("LISBOA GEOFISICA, PO", "TWENTYNINE PALMS MC, CA US", "FORMER MIKE", ""):
        print(f"   extract_fips({n!r:30}) -> {extract_fips(n)!r}")

    # Broadcast: ship the dict to each executor ONCE, instead of inside every task.
    countries_bc = sc.broadcast(countries)
    acc = make_accumulators(sc)
    rows = load_enriched(sc, path, acc, countries_bc)

    print("\nSame date, three stations (look at season vs latitude):")
    wanted = ("JAN MAYEN NOR NAVY, NO", "LISBOA, PO", "SYDNEY OBSERVATORY HILL, AS")
    picked = rows.filter(lambda r: r["date"] == "2024-01-15" and r["name"] in wanted).collect()
    for r in picked:
        print(f"   {r['name']:<28} lat {r['lat']:>7.2f}  fips {r['fips']}  -> {r['country']:<10}"
              f" month {r['month']}  season {r['season']:<6}  temp {r['temp_c']:.1f} C")

    # Hemisphere sanity check: average temperature per (country, season).
    # Pattern: map to (key, (sum, count)) -> reduceByKey adds them -> divide at the end.
    avg = (rows.filter(lambda r: r["temp_c"] is not None and r["country"] is not None)
               .map(lambda r: ((r["country"], r["season"]), (r["temp_c"], 1)))
               .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
               .mapValues(lambda s: s[0] / s[1])
               .collect())
    print("\nAverage temperature per (country, season):")
    for (country, season), t in sorted(avg):
        print(f"   {country:<10} {season:<6} {t:6.1f} C")

    unmapped = (rows.filter(lambda r: r["country"] is None)
                    .map(lambda r: (r["fips"], r["name"])).distinct().collect())
    print(f"\nUnmapped stations in this input: {unmapped if unmapped else 'none'}")
    print("Accumulators (note: several actions above -> over-counted, fixed in step 5):")
    print_accumulators(acc)


def demo_step5(sc, path):
    import os
    import time
    from pyspark import StorageLevel

    def timed(label, fn):
        t = time.time()
        result = fn()
        print(f"   {label:<34} {time.time() - t:5.2f} s")
        return result

    print("\n=== Step 5: projection + persist ===")

    # A) WITHOUT persist: every action re-reads and re-parses all CSV files.
    print("A) No persist, 3 actions:")
    acc = make_accumulators(sc)
    rows = load_enriched(sc, path, acc, sc.broadcast(load_country_map()))
    timed("count()", rows.count)
    timed("max temp", lambda: rows.map(lambda r: r["temp_c"] or -999).max())
    timed("max gust", lambda: rows.map(lambda r: r["gust_kn"] or -1).max())
    print(f"   missing_GUST = {acc['missing_GUST'].value}   <- 3x too high")

    # B) Memory footprint: dict rows vs projected tuples (both persisted).
    print("\nB) Also persisting the un-projected dict rows, to compare sizes below.")
    dicts = (load_enriched(sc, path, make_accumulators(sc), sc.broadcast(load_country_map()))
             .setName("enriched_dicts").persist(StorageLevel.MEMORY_AND_DISK))
    dicts.count()

    # C) WITH projection + persist: first action fills the cache, the rest reuse it.
    print("\nC) build_base(): project + persist, then 3 actions:")
    t = time.time()
    base, acc = build_base(sc, path)
    print(f"   {'count() (reads CSV, fills cache)':<34} {time.time() - t:5.2f} s")
    timed("max temp (from cache)",
          lambda: base.map(lambda r: r[TEMP_C] if r[TEMP_C] is not None else -999).max())
    timed("max gust (from cache)",
          lambda: base.map(lambda r: r[GUST_KN] if r[GUST_KN] is not None else -1).max())
    print(f"   missing_GUST = {acc['missing_GUST'].value}   <- correct, counted once")

    print("\nOne projected row:")
    print("  ", base.first())

    print("\nStorage (same as the UI's Storage tab):")
    storage_info(sc)
    print("\nAccumulators (final, correct):")
    print_accumulators(acc)

    if os.environ.get("PAUSE"):
        input("\nOpen http://localhost:4040/storage/ now - press Enter to finish...")


if __name__ == "__main__":
    args = sys.argv[1:]
    step = None
    if args and args[0] == "--step":
        step, args = int(args[1]), args[2:]
    path = args[0] if args else DEV_INPUT

    sc = SparkContext(appName="gsod-pipeline")
    sc.setLogLevel("ERROR")
    print(f"\nInput: {path}")
    demos = {2: demo_step2, 3: demo_step3, 4: demo_step4, 5: demo_step5}
    for s in ([step] if step else sorted(demos)):
        demos[s](sc, path)
    sc.stop()
