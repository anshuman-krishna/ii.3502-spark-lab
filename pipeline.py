"""
shared pipeline (steps 2-5): read, parse, clean, enrich, project, persist. rdd api only.
demo one step:  ./run.sh pipeline.py --step N [input_glob]
"""
import csv
import sys

from pyspark import SparkContext

# data layout: data/gsod/<year>/<station>.csv ("*" in the year slot = all years)
FULL_INPUT = "data/gsod/*/*.csv"

# dev subset: norway + svalbard (0100*), portugal + cape verde (085*), sydney area (9476*)
DEV_INPUT = "data/gsod/*/0100*.csv,data/gsod/*/085*.csv,data/gsod/*/9476*.csv"
COUNTRY_LIST = "data/country-list.txt"

# the 28 gsod columns, in file order
COLUMNS = [
    "STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION", "NAME",
    "TEMP", "TEMP_ATTRIBUTES", "DEWP", "DEWP_ATTRIBUTES",
    "SLP", "SLP_ATTRIBUTES", "STP", "STP_ATTRIBUTES",
    "VISIB", "VISIB_ATTRIBUTES", "WDSP", "WDSP_ATTRIBUTES",
    "MXSPD", "GUST", "MAX", "MAX_ATTRIBUTES", "MIN", "MIN_ATTRIBUTES",
    "PRCP", "PRCP_ATTRIBUTES", "SNDP", "FRSHTT",
]
COL = {name: i for i, name in enumerate(COLUMNS)}  # column name -> index, e.g. COL["NAME"] == 5


# ===== step 2: load and parse =====

def is_header(line):
    """true for the header line (every station file has one, so it appears once per file)."""
    return line.startswith('"STATION"')


def parse_line(line):
    """raw csv line -> list of 28 strings, or None if malformed (csv.reader handles quoted commas)."""
    try:
        fields = next(csv.reader([line]))
    except Exception:  # broken quoting
        return None
    if len(fields) != len(COLUMNS):  # wrong column count
        return None
    return [f.strip() for f in fields]  # values are space padded: "  26.6"


def load_raw(sc, path, acc=None):
    """textFile -> drop headers -> parse -> drop malformed (counted in acc["malformed"])."""
    lines = sc.textFile(path)                  # one element per line, all files together
    data_lines = lines.filter(lambda l: not is_header(l))
    parsed = data_lines.map(parse_line)

    def keep(row):
        if row is None:
            if acc is not None:
                acc["malformed"].add(1)
            return False
        return True

    return parsed.filter(keep)


# ===== step 3: cleaning, unit conversion, accumulators =====

# missing-value codes per field, checked before any conversion
SENTINELS = {
    "TEMP": 9999.9, "MAX": 9999.9, "MIN": 9999.9,   # fahrenheit
    "PRCP": 99.99,                                  # inches
    "WDSP": 999.9, "GUST": 999.9,                   # knots
}

FRSHTT_FLAGS = ("fog", "rain", "snow", "hail", "thunder", "tornado")  # position order in the string

# prcp flag I (no report) or H (incomplete): the 0.00 is unknown, not a dry day -> missing
PRCP_UNREPORTED_FLAGS = ("I", "H")

# 3.90-3.93 in (99.0-99.9 mm) = mis-decoded wmo synop codes (trace, 0.1-0.9 mm) -> missing
PRCP_SYNOP_ARTEFACT_IN = (3.90, 3.93)   # inclusive, inches


def f_to_c(f):
    return (f - 32) * 5 / 9


def in_to_mm(inches):
    return inches * 25.4


def kn_to_kmh(knots):
    return knots * 1.852


def make_accumulators(sc):
    """data-quality counters: workers add, only the driver reads .value."""
    acc = {"malformed": sc.accumulator(0)}
    for field in SENTINELS:
        acc["missing_" + field] = sc.accumulator(0)
    acc["unreported_PRCP"] = sc.accumulator(0) # prcp flag I/H -> missing
    acc["synop_PRCP"] = sc.accumulator(0)      # prcp 3.90-3.93 in -> missing
    acc["no_location"] = sc.accumulator(0)    # no latitude/name -> row dropped
    acc["unmapped_rows"] = sc.accumulator(0)  # country code not in country-list.txt (step 4)
    return acc


def read_measure(row, field, acc):
    """field as float, or None if empty or sentinel (checked before maths: 9999.9 f is not 5537 c)."""
    text = row[COL[field]]
    value = float(text) if text else None
    if value is None or value == SENTINELS[field]:
        acc["missing_" + field].add(1)
        return None
    return value


def clean_row(row, acc):
    """28 strings -> dict of typed metric values. a missing field becomes None, the row is kept."""
    # 38 stations have no latitude/name: no season or country possible, so drop and count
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

        # frshtt stays a 6-char string: as an int "010000" would lose its leading zeros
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
            "gust_kn": gust,  # knots kept: the high-wind threshold is >= 34 kn
            "wdsp_kn": wdsp,  # mean wind in knots: for the gust-factor check (3.c)
            "frshtt": frshtt,
            # one boolean per event: "011000"[1] == "1" -> rain
            **{flag: frshtt[i] == "1" for i, flag in enumerate(FRSHTT_FLAGS)},
        }
    except (ValueError, IndexError):
        acc["malformed"].add(1)
        return None


def load_clean(sc, path, acc):
    """steps 2 + 3: rdd of cleaned dicts."""
    return (load_raw(sc, path, acc)
            .map(lambda row: clean_row(row, acc))
            .filter(lambda r: r is not None))


def print_accumulators(acc):
    for name, a in acc.items():
        print(f"   {name:<14} {a.value}")


# ===== step 4: enrichment (year, month, season, country via broadcast) =====

def load_country_map(path=COUNTRY_LIST):
    """country-list.txt -> {fips_code: country_name}, read on the driver (code cols 0-1, name from col 12)."""
    countries = {}
    with open(path, encoding="latin-1") as f:
        for line in f:
            code, name = line[:2].strip(), line[12:].strip()
            if len(code) == 2 and name and not line.startswith("FIPS"):
                countries[code] = name
    return countries


def extract_fips(station_name):
    """last 2 capital letters of NAME: "LISBOA GEOFISICA, PO" -> "PO", "..., CA US" -> "US", else None."""
    parts = station_name.split()
    if not parts:
        return None
    last = parts[-1]
    return last if len(last) == 2 and last.isalpha() and last.isupper() else None


# meteorological seasons (whole months), northern hemisphere view
NORTH_SEASON = {12: "Winter", 1: "Winter", 2: "Winter",
                3: "Spring", 4: "Spring", 5: "Spring",
                6: "Summer", 7: "Summer", 8: "Summer",
                9: "Autumn", 10: "Autumn", 11: "Autumn"}
OPPOSITE = {"Winter": "Summer", "Summer": "Winter", "Spring": "Autumn", "Autumn": "Spring"}


def season_of(month, lat):
    """season of a month, swapped south of the equator (january is summer in sydney)."""
    season = NORTH_SEASON[month]
    return season if lat >= 0 else OPPOSITE[season]


def enrich_row(r, countries_bc, acc):
    """add year, month, season, fips, country. countries_bc is a broadcast dict (.value on the worker)."""
    year, month = int(r["date"][0:4]), int(r["date"][5:7])  # "2024-01-02"
    fips = extract_fips(r["name"])
    country = countries_bc.value.get(fips)                  # None if not in the list
    if country is None:
        acc["unmapped_rows"].add(1)
    return {**r,  # new dict: never modify an rdd element in place
            "year": year, "month": month, "season": season_of(month, r["lat"]),
            "fips": fips, "country": country}


def load_enriched(sc, path, acc, countries_bc):
    """steps 2 + 3 + 4."""
    return load_clean(sc, path, acc).map(lambda r: enrich_row(r, countries_bc, acc))


# ===== step 5: projection to tuples + persist =====

# fields the analyses need, in tuple order (a tuple stores no key names -> less memory than a dict)
KEEP = ("station", "name", "country", "date", "year", "month", "season",
        "temp_c", "max_c", "min_c", "prcp_mm", "gust_kn",
        "thunder", "snow", "hail", "tornado",
        "lat", "lon",   # for the neighbour check of hot readings (3.a)
        "wdsp_kn")      # for the gust-factor check (3.c)
# index constants: analyses write r[TEMP_C] instead of r[7]
(STATION, NAME, COUNTRY, DATE, YEAR, MONTH, SEASON,
 TEMP_C, MAX_C, MIN_C, PRCP_MM, GUST_KN,
 THUNDER, SNOW, HAIL, TORNADO,
 LAT, LON,
 WDSP_KN) = range(len(KEEP))


def project(r):
    """enriched dict -> compact tuple with only the KEEP fields."""
    return tuple(r[k] for k in KEEP)


# textFile makes ~1 partition per file (12,159 per year); coalesce merges them without a shuffle
BASE_PARTITIONS = 16


# caching experiment switch (main.py --no-persist): False -> every action re-reads the csvs
PERSIST = True


def build_base(sc, path):
    """the shared base rdd: steps 2-5, persisted and counted once. returns (base_rdd, acc).
    the single count() fills the cache and makes the accumulators final (counted exactly once)."""
    from pyspark import StorageLevel

    choose_output_dir(path)
    acc = make_accumulators(sc)
    countries_bc = sc.broadcast(load_country_map())
    base = (load_enriched(sc, path, acc, countries_bc)
            .map(project)
            .coalesce(BASE_PARTITIONS)                  # 12,159 tiny partitions -> 16 tasks
            .setName("gsod_base"))                      # name shown in the storage tab
    if not PERSIST:
        return base, acc                                # lazy: nothing read yet
    base.persist(StorageLevel.MEMORY_AND_DISK)          # spills to disk if memory is full
    base.count()                                        # action: fills cache + accumulators
    return base, acc


def year_span(base):
    """'2022-2024' read from the data (one small job), for summary labels."""
    years = base.map(lambda r: r[YEAR]).distinct().collect()
    return f"{min(years)}-{max(years)}"


def storage_info(sc):
    """print what the spark ui storage tab shows (cached partitions, memory, disk)."""
    for info in sc._jsc.sc().getRDDStorageInfo():
        print(f"   {info.name():<16} cached partitions {info.numCachedPartitions()}/"
              f"{info.numPartitions()}  memory {info.memSize() / 1e6:6.2f} MB  "
              f"disk {info.diskSize() / 1e6:6.2f} MB")


# ===== output: one csv file per result =====

# only the full input writes to output/; any other input goes to output/dev/ (set by build_base)
OUTPUT_DIR = "output"


def choose_output_dir(path):
    """output/ for the full input, output/dev/ for anything else."""
    global OUTPUT_DIR
    OUTPUT_DIR = "output" if path == FULL_INPUT else "output/dev"
    return OUTPUT_DIR


def to_csv_line(values):
    """tuple -> one csv line, quoting names with commas (mirror of parse_line)."""
    import io
    buf = io.StringIO()
    csv.writer(buf, lineterminator="").writerow(values)
    return buf.getvalue()


def save_csv(sc, rows, header, filename, out_dir=None):
    """write a sorted rdd of tuples as one csv with a header: union header, coalesce(1), move part-00000.
    rows must be sorted first so every run writes an identical file (e4 relies on this)."""
    import glob
    import os
    import shutil

    out_dir = out_dir or OUTPUT_DIR      # read at call time (set by build_base)

    tmp_dir = os.path.join(out_dir, "_tmp_" + filename)
    shutil.rmtree(tmp_dir, ignore_errors=True)          # saveAsTextFile refuses to overwrite
    lines = sc.parallelize([to_csv_line(header)], 1).union(rows.map(to_csv_line))
    lines.coalesce(1).saveAsTextFile(tmp_dir)           # header partition comes first
    part = glob.glob(os.path.join(tmp_dir, "part-00000*"))[0]
    shutil.move(part, os.path.join(out_dir, filename))
    shutil.rmtree(tmp_dir)
    print(f"   wrote {os.path.join(out_dir, filename)}")


# ===== demos, one per step:  ./run.sh pipeline.py --step 4 [input_glob] =====

def demo_step2(sc, path):
    """step 2 demo: partitions, raw line count, split(",") vs csv.reader on a real line."""
    print("\n=== Step 2: load & parse ===")
    lines = sc.textFile(path)
    print(f"Partitions: {lines.getNumPartitions()}  (roughly one per small file)")
    print(f"Raw lines (incl. headers): {lines.count()}")

    # why not split(","): shown on one real line
    sample = lines.filter(lambda l: not is_header(l)).first()
    naive, good = sample.split(","), parse_line(sample)
    print(f"split(',') -> {len(naive)} fields, NAME = {naive[COL['NAME']]!r}, "
          f"TEMP = {naive[COL['TEMP']]!r}   <- wrong, shifted by one")
    print(f"csv.reader -> {len(good)} fields, NAME = {good[COL['NAME']]!r}, "
          f"TEMP = {good[COL['TEMP']]!r}")
    print(f"Parsed data rows: {load_raw(sc, path).count()}")


def demo_step3(sc, path):
    """step 3 demo: raw vs clean row, and accumulators over-counting without persist."""
    print("\n=== Step 3: cleaning ===")
    acc = make_accumulators(sc)
    clean = load_clean(sc, path, acc)

    # raw vs clean for the 2nd row of jan mayen (its prcp is 99.99 = missing)
    raw2 = load_raw(sc, path).take(2)[1]
    print("Raw  :", {c: raw2[COL[c]] for c in ("DATE", "TEMP", "MAX", "PRCP", "GUST", "FRSHTT")})
    c2 = clean_row(raw2, make_accumulators(sc))  # throwaway counters, demo only
    print("Clean:", {k: (round(v, 1) if isinstance(v, float) else v)
                     for k, v in c2.items() if k not in ("station", "name", "lat")})

    # first action on clean: this is when the accumulators get filled
    print(f"\nClean rows: {clean.count()}")
    print("Accumulators after 1st action:")
    print_accumulators(acc)

    temps = clean.map(lambda r: r["temp_c"]).filter(lambda v: v is not None)
    print(f"\nTEMP range: {temps.min():.1f} .. {temps.max():.1f} C")
    # no persist: each action re-runs the whole lineage, so the counters grow again
    print("Accumulators after 3 actions (count, min, max) -> over-counted:")
    print_accumulators(acc)


def demo_step4(sc, path):
    """step 4 demo: fips extraction, seasons by hemisphere, unmapped stations."""
    print("\n=== Step 4: enrichment ===")
    countries = load_country_map()
    print(f"country-list.txt -> {len(countries)} codes, e.g. "
          f"PO={countries['PO']}, AS={countries['AS']}, US={countries['US']}")
    for n in ("LISBOA GEOFISICA, PO", "TWENTYNINE PALMS MC, CA US", "FORMER MIKE", ""):
        print(f"   extract_fips({n!r:30}) -> {extract_fips(n)!r}")

    # broadcast: the dict is sent once per executor, not inside every task
    countries_bc = sc.broadcast(countries)
    acc = make_accumulators(sc)
    rows = load_enriched(sc, path, acc, countries_bc)

    print("\nSame date, three stations (look at season vs latitude):")
    wanted = ("JAN MAYEN NOR NAVY, NO", "LISBOA, PO", "SYDNEY OBSERVATORY HILL, AS")
    picked = rows.filter(lambda r: r["date"] == "2024-01-15" and r["name"] in wanted).collect()
    for r in picked:
        print(f"   {r['name']:<28} lat {r['lat']:>7.2f}  fips {r['fips']}  -> {r['country']:<10}"
              f" month {r['month']}  season {r['season']:<6}  temp {r['temp_c']:.1f} C")

    # hemisphere check: (key, (sum, count)) -> reduceByKey -> divide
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
    """step 5 demo: timings without vs with persist, dict vs tuple size, storage tab."""
    import os
    import time
    from pyspark import StorageLevel

    def timed(label, fn):
        t = time.time()
        result = fn()
        print(f"   {label:<34} {time.time() - t:5.2f} s")
        return result

    print("\n=== Step 5: projection + persist ===")

    # a) no persist: every action re-reads and re-parses all csv files
    print("A) No persist, 3 actions:")
    acc = make_accumulators(sc)
    rows = load_enriched(sc, path, acc, sc.broadcast(load_country_map()))
    timed("count()", rows.count)
    timed("max temp", lambda: rows.map(lambda r: r["temp_c"] or -999).max())
    timed("max gust", lambda: rows.map(lambda r: r["gust_kn"] or -1).max())
    print(f"   missing_GUST = {acc['missing_GUST'].value}   <- 3x too high")

    # b) memory: dict rows vs projected tuples (both persisted, compare in storage)
    print("\nB) Also persisting the un-projected dict rows, to compare sizes below.")
    dicts = (load_enriched(sc, path, make_accumulators(sc), sc.broadcast(load_country_map()))
             .setName("enriched_dicts").persist(StorageLevel.MEMORY_AND_DISK))
    dicts.count()

    # c) project + persist: first action fills the cache, the others reuse it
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
