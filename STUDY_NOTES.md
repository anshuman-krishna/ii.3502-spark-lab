# LAB5 Study Notes: Spark GSOD Climate Pipeline

Review notes for the live demo and oral defence. Each step has: **what we built**, **how the code works**, **Spark concepts**, **demo talking points**, and **likely questions**.

**Contents:** [Function trace](#function-trace-demo-cheat-sheet) · [Step 1](#step-1-environment) · [Step 2](#step-2-load-and-parse-the-csvs) · [Step 3](#step-3-cleaning-unit-conversion-and-accumulators) · [Step 4](#step-4-enrichment-yearmonth-season-country) · [Step 5](#step-5-projection--persist-build_base) · [3 years of data](#data-update-3-years-20222024) · [3.A part 1](#analysis-3a-part-1-monthly-and-yearly-averages-analysis_temppy) · [3.A part 2](#analysis-3a-part-2-trends-rankings-warmest-year-top-max-output-files) · [3.B](#analysis-3b-precipitation-analysis_precippy) · [3.C](#analysis-3c-extreme-events-analysis_extremespy) · [Phase 4](#phase-4-all-outputs--validation-mainpy-validationpy) · [E1](#phase-5--e1-scalability-e1_scalabilitypy-e1sh) · [Caching + DAG](#phase-5--caching-comparison--dag-mainpy---no-persist) · [E4](#phase-5--e4-fault-tolerance-e4sh) · [Bonus](#phase-5--bonus-3b-with-dataframes--spark-sql-bonus_precippy) · [Screenshots](#screenshot-checklist-for-the-report)

---

## Function trace (demo cheat sheet)

Use this to answer *"walk me through what happens when you run this"* and to find the right place for a live edit. It's updated whenever new code is added. Line numbers are hints only (they move as code is added), so **search for the function name**.

### Legend
- **[D]** runs on the **driver** (your main Python process). **[W]** runs on the **workers** (inside tasks, on each partition).
- **T** = transformation (lazy, only adds to the plan). **A** = action (starts a job). **⇄** = shuffle (wide, starts a new stage).

### 0. The whole lab in one run: `./run.sh main.py "data/gsod/*/*.csv"`

```
run.sh → spark-submit … --py-files pipeline.py,analysis_temp.py,analysis_precip.py,
                                   analysis_extremes.py,validation.py   main.py
└─ main()                                                              [D]
   ├─ SparkContext
   ├─ build_base(sc, path)            ONE read + clean + cache (section 2); also sets the
   │                                   output folder: output/ (full data) or output/dev/ (sample)
   ├─ analysis_temp.run(sc, base)      → 3 CSVs + "Warmest year …"        (section 4)
   ├─ analysis_precip.run(sc, base)    → precip_seasonal.csv + "Wettest country …" (4b)
   ├─ analysis_extremes.run(sc, base)  → extremes_by_country.csv + "Highest wind gust …" (4c)
   ├─ write_lines(summary, "summary.txt")       [D] plain Python: 3 lines already on the driver
   ├─ validation.run(sc, base, acc)    → validation_report.txt          (section 4d)
   └─ timings printed per part         (used for E1 and the caching comparison)
```
Flags: `--no-validation`, `--no-persist` (caching experiment: `pipeline.PERSIST = False`), `--out=DIR` (experiments write to their own folder). At the end `main` prints the **accumulators** (over-counted without persist) and `TIMING_TOTAL`.
**Why one script:** the 11.9 million-row base is built and cached **once** (~5 min) and the three analyses reuse it. Three separate scripts would read and parse 2.7 GB of CSV three times.

### 1. What `./run.sh analysis_temp.py` does

```
run.sh                       sets JAVA_HOME (21) + PYSPARK_PYTHON (3.10), then:
└─ spark-submit --master local[*] --driver-memory 3g --py-files pipeline.py analysis_temp.py
   └─ analysis_temp.py  __main__                                         [D]
      ├─ SparkContext(appName=...)          starts the JVM, the Spark UI on :4040, the executors
      ├─ build_base(sc, path)               → (base RDD, acc)   the shared pipeline, section 2
      ├─ base.count()                       A   (cheap: reads the cache)
      ├─ print_accumulators(acc)            [D] reads .value: only the driver can
      ├─ demo_part1(sc, base)               --part 1 (section 3)
      ├─ run(sc, base)                      --part 2 (section 4), returns the summary line
      └─ sc.stop()
```

### 2. `build_base(sc, path)`: the shared pipeline (`pipeline.py`)

Read the chain **bottom-up for the code** (each function wraps the one before) or **top-down for the data** (the order each record goes through):

```
build_base(sc, path)                                                   pipeline.py ~279
│  acc = make_accumulators(sc)                [D] 9 counters, all 0
│  countries_bc = sc.broadcast(load_country_map())   [D] reads country-list.txt → {code: name}, sent once per executor
│
└─ load_enriched(sc, path, acc, countries_bc)                          ~245
   └─ load_clean(sc, path, acc)                                        ~175
      └─ load_raw(sc, path, acc)                                       ~59
         ├─ sc.textFile(path)                 T  RDD[str]       1 partition per file
         ├─ .filter(not is_header(line))      T  [W] drop the "STATION",... line of each file
         ├─ .map(parse_line)                  T  [W] str → list of 28 str, or None
         └─ .filter(keep)                     T  [W] None → acc["malformed"] += 1, dropped
      ├─ .map(clean_row(row, acc))            T  [W] → dict (typed, converted) or None
      │     ├─ read_measure(row, field, acc)       ×6: sentinel → None + acc["missing_X"] += 1
      │     │                                      f_to_c / in_to_mm / kn_to_kmh
      │     ├─ PRCP flag I or H (PRCP_UNREPORTED_FLAGS) → prcp None + acc["unreported_PRCP"] += 1
      │     └─ PRCP 3.90–3.93 in (PRCP_SYNOP_ARTEFACT_IN) → prcp None + acc["synop_PRCP"] += 1
      └─ .filter(r is not None)               T  [W]
   └─ .map(enrich_row(r, countries_bc, acc))  T  [W] + year, month, season, fips, country
         ├─ extract_fips(name)                     last 2 letters of NAME
         ├─ countries_bc.value.get(fips)           None → acc["unmapped_rows"] += 1
         └─ season_of(month, lat)                  NORTH_SEASON, flipped by OPPOSITE if lat < 0
.map(project)                                 T  [W] dict → 19-field tuple (KEEP order)
.coalesce(BASE_PARTITIONS)                    T  ~36,800 file partitions → 16 (no shuffle)
.setName("gsod_base").persist(MEMORY_AND_DISK)   T  marks it for caching, nothing happens yet
.count()                                      A  ← THE FIRST JOB: reads every CSV, runs every
                                                   function above, fills the cache + accumulators
return base, acc
```
**Key sentence for the demo:** *"Nothing is read until `count()` inside `build_base`. That single action runs the whole chain once, caches the result, and makes the accumulators final. Every analysis afterwards starts from the cache."*

### 3. One record's journey (real data: Jan Mayen, 2 January 2024)

| Function | Output for this record |
|---|---|
| raw line (`textFile`) | `"01001099999","2024-01-02","70.9333333","-8.6666667","9.0","JAN MAYEN NOR NAVY, NO","  33.3","24",…,"  34.5"," ","  31.1"," ","99.99"," ","999.9","111000"` |
| `is_header` | `False` → kept |
| `parse_line` | `['01001099999', '2024-01-02', '70.9333333', '-8.6666667', '9.0', 'JAN MAYEN NOR NAVY, NO', '33.3', …, '34.5', '', '31.1', '', '99.99', '', '999.9', '111000']`, 28 strings, spaces stripped, the comma in the name kept |
| `clean_row` | `temp_c 0.72, max_c 1.39, min_c -0.5, prcp_mm None, wdsp_kmh 11.85, gust_kmh 38.15, gust_kn 20.6, frshtt '111000', fog True, rain True, snow True, hail/thunder/tornado False, lat 70.93, lon -8.67` |
| ↳ accumulators | `missing_PRCP += 1` (99.99 is the sentinel) |
| `enrich_row` adds | `year 2024, month 1, season 'Winter', fips 'NO', country 'NORWAY'` |
| `project` → tuple | `('01001099999', 'JAN MAYEN NOR NAVY, NO', 'NORWAY', '2024-01-02', 2024, 1, 'Winter', 0.72, 1.39, -0.5, None, 20.6, False, True, False, False, 70.93, -8.67, 6.4)` |

**Reading the tuple with the index constants** (`KEEP` order):
```
STATION 0 | NAME 1 | COUNTRY 2 | DATE 3 | YEAR 4 | MONTH 5 | SEASON 6 | TEMP_C 7 | MAX_C 8 | MIN_C 9
PRCP_MM 10 | GUST_KN 11 | THUNDER 12 | SNOW 13 | HAIL 14 | TORNADO 15 | LAT 16 | LON 17 | WDSP_KN 18
```
(`LAT`/`LON` were added for the 3.A neighbour check, `WDSP_KN` for the 3.C gust-factor check.)
So `r[TEMP_C]` = `r[7]` = `0.72`, and `r[SNOW]` = `True`. (Fog and rain are not kept; no analysis uses them.)

### 4. Analysis 3.A: `run(sc, base)` (`analysis_temp.py`)

The four "building blocks" (part 1). Everything else is built from them:
```
station_month_sums(base)   filter TEMP_C → map ((station, year, month), (temp, 1)) → reduceByKey(add_pairs) ⇄
station_year_sums(base)    filter TEMP_C → map ((station, year), (temp, 1))        → reduceByKey(add_pairs) ⇄
monthly_averages(base)     station_month_sums → filter n ≥ MIN_DAYS_MONTH (20) → mapValues(sum/n) → (avg, n)
yearly_averages(base)      station_year_sums  → filter n ≥ MIN_DAYS_YEAR (300) → mapValues(sum/n) → (avg, n)
station_info(base)         map (station, (name, country)) → reduceByKey(max) ⇄   deterministic name choice
```

`run(sc, base)` step by step, with the data shape that comes out of each step:
```
info = station_info(base).cache()                     (station, (name, country))         reused 3×

1) temp_monthly.csv
   monthly_averages → map to (station, (year, month, avg, n))
   .join(info) ⇄ → (country, station, name, year, month, round(avg,2), n)
   .sortBy(country, station, year, month) ⇄ → save_csv(...)  A

   years_in_data = base.map(year).distinct().collect()  ⇄ A  → n_years (3 on full data, 1–2 in E1)
2) temp_yearly_trend.csv
   station_trends(base, info, n_years)
   └─ complete_stations(base, n_years)                stations with a valid year in ALL n_years years
      yearly_averages → map (station, (year, avg)) → groupByKey ⇄ → mapValues(sorted) → filter len == n_years
   └─ .mapValues(ols_slope) → .join(info) ⇄ → (station, (name, country, n_years, slope))
      ols_slope returns None with < 2 years (E1 one-year runs: empty trend column, no crash)
   → sortBy → save_csv  A
   complete_ids = sc.broadcast(set(trends.keys().collect()))   A  [D] → broadcast to the workers

3) Country rankings
   country_trends(base, complete_ids, n_years)
   ├─ complete_ids_country → (station, country) → count per country = n_stations
   └─ country_yearly_means: station_year_sums filtered to complete_ids
        → join country ⇄ → ((country, year), (sum, n)) → reduceByKey ⇄ → mean
        → groupByKey ⇄ → ols_slope → join n_stations ⇄ → filter n_stations ≥ 3
   .collect()  A → [D] sort: warming = top 10 slope > 0, cooling = top 10 slope < 0

4) Warmest year
   warmest_year(base, complete_ids): station_year_sums (complete only) → (year, (sum, n))
   → reduceByKey ⇄ → mean → collect A → sort by mean, warmest first

5) Glitch filter + top_max_temp_stations.csv
   unconfirmed_hot_readings(base)
   ├─ hot     = MAX_C ≥ HOT_CHECK_C (45)
   ├─ asks    = hot.flatMap(neighbour_keys)             9 keys ((date, cell), (station, max)) per hot reading
   ├─ answers = MAX_C ≥ 40 → ((date, cell_of(lat, lon)), (station, max))
   ├─ confirmed = asks.join(answers) ⇄ → filter other station AND max ≥ value − 5 → distinct ⇄
   └─ hot.subtractByKey(confirmed) ⇄               = readings nobody confirmed
   .collect() A → rejected = sc.broadcast(set of (station, date))
   top_max_stations(base, rejected)
     filter not rejected → map (station, (max, date, name, country)) → reduceByKey(max) ⇄
     → takeOrdered(10, key = −max) A → save_csv

return ["Warmest year ...: 2024 with mean ... C"]   → later goes into summary.txt
```

**Worked example of `ols_slope`** (Lisbon: 2022 = 17.31, 2023 = 17.42, 2024 = 17.29):
```
x_mean = 2023,  y_mean = 17.34
num = (−1)(17.31 − 17.34) + (0)(…) + (1)(17.29 − 17.34) = 0.03 − 0.05 = −0.02
den = (−1)² + 0² + 1² = 2
slope = −0.02 / 2 = −0.01 °C/year          = (y2024 − y2022) / 2: the middle year cancels out
```

### 4b. Analysis 3.B: `run(sc, base)` (`analysis_precip.py`)

```
complete_station_years(base)   filter PRCP_MM not None → map ((station, year), 1) → reduceByKey ⇄
                               → filter count ≥ MIN_REPORTED_DAYS_YEAR (300) → keys → collect A
good = sc.broadcast(that set)  [D] → every worker gets the set of good (station, year)

reported_precip(base, good)    filter PRCP_MM not None AND COUNTRY not None
                               AND (station, year) in good.value                      T
                               (99.99, flags I/H and SYNOP 3.90–3.93 are already None from clean_row)

1) precip_seasonal.csv
   seasonal_averages(base, good)
     reported_precip → map ((country, season), (prcp_mm, 1))
     → reduceByKey(add_pairs) ⇄ → mapValues(sum/n) → ((country, season), (avg_mm, n_days))
   .cache()  (used for the file and for the count)
   → map (country, season, round(avg,3), n) → sortBy(country, SEASON_ORDER) ⇄ → save_csv  A

2) Wettest country
   country_totals(base, good)
   ├─ per_country = reported_precip → map (country, (mm, 1)) → reduceByKey ⇄
   ├─ n_stations  = map (country, station) → distinct ⇄ → map (country, 1) → reduceByKey ⇄
   └─ per_country.join(n_stations) ⇄ → (country, (avg_mm, n_days, n_stations))
   .collect()  A → [D] keep n_stations ≥ MIN_STATIONS_COUNTRY (3) AND n_days ≥ MIN_DAYS_COUNTRY (1000)
   → sort by avg desc → top 10 wettest / driest printed, #1 = summary line

return ["Wettest country (...): X with N mm/day ..."]
```

### 4c. Analysis 3.C: `run(sc, base)` (`analysis_extremes.py`)

```
rejected = sc.broadcast(set of unconfirmed_hot_readings(base))   ← reused from analysis_temp.py
                                                                     (the 3.A neighbour check)
1) extremes_by_country.csv
   extremes_by_country_year(base, rejected)
     filter COUNTRY not None
     → map ((country, year), event_flags(r, rejected))       T [W]
          event_flags → (heat, wind, heavy_rain, thunder, snow, hail, tornado) as 0/1
            heat  = MAX_C  > HEAT_MAX_C (40)    and (station, date) not in rejected
            wind  = GUST_KN ≥ WIND_GUST_KN (34)
            rain  = PRCP_MM ≥ HEAVY_RAIN_MM (50)
            the 4 FRSHTT flags as they are (True → 1)
     → reduceByKey(add_tuples) ⇄            element-wise sum of 7-tuples
   .cache() → map (country, year, 7 counts) → sortBy(country, year) ⇄ → save_csv  A
   counts.values().reduce(add_tuples)  A    → totals per event
   counts.takeOrdered(5, key = −count)  A   → top (country, year) per event

2) Highest gust
   gust_plausible(r)   gust < GUST_CHECK_KN (75)  OR  gust ≤ MAX_GUST_FACTOR (3) × WDSP_KN
   gust_records(base, plausible=False) → takeOrdered(5) + count()  A   the rejected ones, printed
   gust_records(base) = filter GUST_KN not None and plausible
                        → map (gust_kn, date, station, name, country, wdsp_kn)
   .reduce(max)  A          one tuple back to the driver; the tuple order makes ties deterministic
   .takeOrdered(10, …)  A   top 10, printed for the report

return ["Highest wind gust (2022-2024): X kn = Y km/h at NAME (COUNTRY) on DATE"]
```

### 4d. Validation: `validation.run(sc, base, acc)` (`validation.py`)

```
check_ranges          per field: map(value) → filter not None → .stats()  A   (count/mean/min/max in ONE pass)
                      MIN ≤ TEMP ≤ MAX: filter all 3 present → count A; filter violation → count A
check_coverage        map ((year, date), 1) → reduceByKey ⇄ → collect A → [D] compare with the calendar,
                      flag dates with < 50% of the median number of stations (LOW_COVERAGE_SHARE)
check_hemisphere      filter chosen countries → ((country, season), (temp, 1)) → reduceByKey ⇄ → collect A
check_known_stations  filter 3 station IDs → yearly_averages (from analysis_temp) → collect A
check_mapping         map (station, name, country) → distinct ⇄ → cache
                      unmapped = filter country None → collect A → count codes on the driver
                      takeSample(False, 5, seed=42)  A   (seed → the same 5 stations every run)
check_counters        [D] read acc[...].value (no Spark job)
```

### 5. Where to make common live edits

| Request | File → what to change |
|---|---|
| Use a different minimum number of days per month/year | `analysis_temp.py` → `MIN_DAYS_MONTH`, `MIN_DAYS_YEAR` |
| Top-10 → top-5 | `analysis_temp.py` → `TOP_N` |
| Minimum stations per country in rankings | `analysis_temp.py` → `MIN_STATIONS_COUNTRY` |
| Glitch filter stricter/looser | `analysis_temp.py` → `HOT_CHECK_C`, `NEIGHBOUR_TOLERANCE_C`, `CELL_DEG` |
| Different missing-value code | `pipeline.py` → `SENTINELS` |
| Count flag-I/H precipitation days as 0 mm again | `pipeline.py` → `PRCP_UNREPORTED_FLAGS = ()` |
| Keep the SYNOP 3.90–3.93 in values | `pipeline.py` → `PRCP_SYNOP_ARTEFACT_IN = (99, 99)` (an empty range) |
| Precipitation coverage rule per station-year | `analysis_precip.py` → `MIN_REPORTED_DAYS_YEAR` |
| Wettest-country thresholds | `analysis_precip.py` → `MIN_STATIONS_COUNTRY`, `MIN_DAYS_COUNTRY` |
| Top-10 wettest → top-5 | `analysis_precip.py` → `TOP_N` |
| **Heat-day threshold 40 → 35 °C** (the plan's example) | `analysis_extremes.py` → `HEAT_MAX_C = 35.0` |
| Wind / heavy-rain thresholds | `analysis_extremes.py` → `WIND_GUST_KN`, `HEAVY_RAIN_MM` |
| Gust-factor check stricter/looser/off | `analysis_extremes.py` → `MAX_GUST_FACTOR`, `GUST_CHECK_KN` (999 = off) |
| Validation limits / known cities | `validation.py` → `TEMP_LIMITS_C`, `ORDER_TOLERANCE_C`, `KNOWN_STATIONS` |
| Run without validation (faster) | `./run.sh main.py "data/gsod/*/*.csv" --no-validation` |
| Add a new event column | `analysis_extremes.py` → add a condition in `event_flags` **and** a name in `EVENTS` (same position) |
| Season definition / hemisphere rule | `pipeline.py` → `NORTH_SEASON`, `OPPOSITE`, `season_of` |
| Number of partitions | `pipeline.py` → `BASE_PARTITIONS` |
| Add a field for a new analysis | `pipeline.py` → add to `clean_row` (or `enrich_row`), **then** to `KEEP` **and** the index-constant list, in the same position |
| Smaller/bigger test input | command line: `./run.sh analysis_temp.py "data/gsod/2023/085*.csv"` |
| Fewer cores | `MASTER="local[1]" ./run.sh ...` |
| Run only 2022 / 2 years | input `"data/gsod/2022/*.csv"` or `"data/gsod/2022/*.csv,data/gsod/2023/*.csv"`: 3.A adapts (`n_years`), results go to `output/dev/` |
| Redo the E1 experiment | `rm output/e1/e1_results.csv; ./e1.sh` (~27 min, Mac idle!) |
| See finished runs (screenshots) | `./history.sh` → http://localhost:18080, `./history.sh stop` |
| Run without persist | `./run.sh main.py "data/gsod/2022/*.csv" --no-persist --no-validation --out=output/caching/nopersist` |
| Write to another folder | `--out=DIR` on `main.py` |
| Redo E4 | `./e4.sh all` (cluster, normal run, fault run, compare, stop) |
| Kill a different worker / later | `e4.sh` → `killer()`: `Worker-2.pid`, condition `$1 -ge 3` (jobs done) |
| Bonus with/without cache | `./run.sh bonus_precip.py df|dfcache|rdd "data/gsod/*/*.csv"` |
| Summary of any run's event log | `python3 eventlog_summary.py e4` (filter on the app name) |

---

## Step 1: Environment

### What we use
| Component | Version | Why |
|---|---|---|
| Spark | 4.3.0 (`../spark-4.3.0-bin-hadoop3`) | The full Spark download, which includes PySpark (`python/lib/pyspark.zip`). No `pip install` needed. |
| Java | 21 | Spark 4 needs Java 17 or newer. The default Java 23 on this Mac isn't the one to use. |
| Python | 3.10 | Python 3.14 is too new for this Spark. |
| Machine | 4 cores, 8 GB RAM | Driver memory set to 3 GB. `local[4]` is the most cores E1 can test. |

### How to run
```bash
./run.sh pipeline.py                           # dev subset (35 files)
./run.sh pipeline.py "data/gsod/2024/*.csv"    # full year (12,159 files, 895 MB)
MASTER="local[1]" ./run.sh pipeline.py         # change number of cores
```
`run.sh` sets `JAVA_HOME` and `PYSPARK_PYTHON`, then calls `spark-submit` with `--master`, `--driver-memory 3g` and `spark.log.level=WARN`.

**Spark UI:** http://localhost:4040 (only while a job is running).

### Data
- 2024 only, for now.
- **Dev subset:** `0100*` (Norway, including Jan Mayen) + `085*` (Portugal, including Lisbon) = 35 files, 10,464 rows. Use it for fast iteration before running on the full year.

---

## Step 2: Load and parse the CSVs

### What we built
Functions `is_header`, `parse_line` and `load_raw` in `pipeline.py`.

### How the code works
1. **`COLUMNS` / `COL`**: the 28 column names, plus a lookup from name to position. We write `r[COL["TEMP"]]` instead of `r[6]`, which is easier to read and safer to change during a live edit.
2. **`is_header(line)`**: checks whether the line starts with `"STATION"`.
3. **`parse_line(line)`**: `next(csv.reader([line]))` gives a list of fields. If there aren't exactly 28 fields, the row is malformed and the function returns `None`. Each value is `.strip()`ped because the values are padded with spaces (`"  26.6"`).
4. **`load_raw(sc, path)`**: `textFile` → `filter(not header)` → `map(parse_line)` → `filter(not None)`.

### Why `csv.reader` and not `split(",")`
Station names contain commas inside quotes: `"JAN MAYEN NOR NAVY, NO"`.

```
split(',') -> 29 fields, NAME = '"JAN MAYEN NOR NAVY', TEMP = ' NO"'   <- wrong, shifted by one
csv.reader -> 28 fields, NAME = 'JAN MAYEN NOR NAVY, NO', TEMP = '26.6'
```
`split` cuts the name in two, and **every column after NAME moves one place**. The `csv` module understands the quotes.

### Results on the dev subset
- 10,499 raw lines − 35 headers = **10,464 data rows**, 0 malformed.
- The 35 headers match the 35 files: `textFile` reads all the files as one stream of lines, so **the header appears once per file**.

### Spark concepts
- **RDD (Resilient Distributed Dataset):** a collection split into partitions and processed in parallel.
- **Transformations vs actions (lazy evaluation):** `textFile`, `filter` and `map` are *transformations*. They only record the plan (the **lineage**) and do no work. *Actions* (`count`, `take`, `first`, `collect`, `saveAsTextFile`) start the actual computation.
- **Each action re-runs the whole lineage from the start** unless the RDD is persisted. Our script calls `count()` twice, so Spark reads the files twice.
- **Partitions:** `textFile` on many small files gives **about one partition per file**. 35 files gave 35 partitions. Each partition is processed by one **task**. The full year has about 12,000 tiny tasks, and the overhead of all those small files will matter in E1.

### Demo talking points
- Show the `split` vs `csv.reader` lines in the output.
- Point out that 10,499 − 10,464 = 35, one header per file.

### Likely questions
- *Why not just skip the first line?* Because there are 35 (or 12,159) first lines. The header is repeated in every file.
- *What happens to a broken row?* `parse_line` returns `None` and the next `filter` drops it. From step 3 onwards it's also counted in an accumulator.
- *When does Spark actually read the files?* Only when an action runs.

---

## Step 3: Cleaning, unit conversion and accumulators

### What we built
`SENTINELS`, `make_accumulators`, `read_measure`, `clean_row`, `load_clean` and `print_accumulators` in `pipeline.py`.

### Missing-value codes ("sentinels")
NOAA marks missing data with a special number instead of leaving the field empty:

| Field | Sentinel | Unit | Converted to |
|---|---|---|---|
| TEMP, MAX, MIN | `9999.9` | °F | °C = (F − 32) × 5/9 |
| PRCP | `99.99` | inches | mm = in × 25.4 |
| WDSP, GUST | `999.9` | knots | km/h = kn × 1.852 |

### How the code works
- **`read_measure(row, field, acc)`**: converts the text to a float. If the value is the sentinel (or empty), it adds 1 to that field's "missing" counter and returns `None`. **The sentinel check comes before any maths.** Otherwise 9999.9 °F would become a believable-looking **5537.7 °C** and quietly corrupt the averages.
- **`clean_row(row, acc)`**: turns the 28 strings into a dict: `station, date, name, lat, temp_c, max_c, min_c, prcp_mm, wdsp_kmh, gust_kmh, gust_kn, frshtt` plus 6 true/false flags `fog, rain, snow, hail, thunder, tornado`. If a value can't be read at all, it counts the row as malformed and returns `None`.
- **`load_clean(sc, path, acc)`**: `load_raw` → `map(clean_row)` → `filter(not None)`.

### Key design decisions
1. **Keep the row when one value is missing.** A day with no GUST still counts for temperature and precipitation. In the dev subset, **GUST is missing on 6,307 of 10,464 days (60%)**. Dropping those rows would throw away most of the data.
2. **FRSHTT stays a 6-character string.** As a number, `"010000"` would become `10000` and lose its leading zero, so you couldn't tell which position (which event) was set. Positions: **F**og, **R**ain, **S**now, **H**ail, **T**hunder, **T**ornado. `frshtt[i] == "1"` gives each flag.
3. **`gust_kn` is kept in knots as well.** The high-wind threshold is `>= 34 knots`, so comparing in knots avoids rounding errors from converting.

### Example: one row before and after (Jan Mayen, 2 January 2024)
```
Raw  : TEMP '33.3'  MAX '34.5'  PRCP '99.99'  GUST '20.6'  FRSHTT '111000'
Clean: temp_c 0.7   max_c 1.4   prcp_mm None  gust_kmh 38.2  fog/rain/snow True, hail/thunder/tornado False
```
33.3 °F becomes 0.7 °C, which makes sense for an Arctic island in January. PRCP is missing, but the row is kept.

### Accumulators
- **What they are:** shared counters. They're **created on the driver**, **workers can only `.add()`** to them, and **only the driver can read `.value`**.
- **When they fill:** only when an action runs (lazy evaluation again). Before the first action they read 0.
- **Dev results (checked against plain Python, an exact match):**
  ```
  malformed 0 | missing_TEMP 0 | missing_MAX 17 | missing_MIN 17
  missing_PRCP 1619 | missing_WDSP 34 | missing_GUST 6307
  ```

### Over-counting (important for the report)
After 3 actions (`count`, `min`, `max`) **every counter was exactly 3 times too high** (PRCP 1,619 → 4,857).
- **Cause:** without `persist`, each action re-runs the whole lineage, including the `map` that adds to the accumulators.
- **The same thing happens when Spark retries a failed task** (E4): the retried task adds again. Spark only guarantees exactly-once accumulator updates inside **actions** (such as `foreach`), not inside transformations (such as `map` and `filter`).
- **Fix:** persist the cleaned RDD (step 5) and read the accumulators after the first action. Mention in the report that the counts can be too high if tasks are retried.

### Demo talking points / live edits
- Change `SENTINELS["PRCP"]` to a wrong value: `missing_PRCP` drops to 0.
- Remove the sentinel check in `read_measure`: the 17 missing MAX values turn into about 5,500 °C.
- Show the counters going from 1× to 3× and explain why.

### Likely questions
- *Why not drop rows with missing values?* Each analysis needs different fields. GUST is missing 60% of the time, but temperature is almost always present.
- *Why are the accumulator values wrong after several actions?* Each action re-runs the transformations. Use persist, and read the counters after the first action.
- *Can a worker read an accumulator?* No. Workers can only add to it; only the driver can read the value.
- *Why is FRSHTT not an int?* The leading zeros would vanish, and the position of each digit is what tells you the event type.

---

## Step 4: Enrichment (year/month, season, country)

### What we built
`load_country_map`, `extract_fips`, `NORTH_SEASON` / `OPPOSITE`, `season_of`, `enrich_row` and `load_enriched` in `pipeline.py`. The demos are now split per step: `./run.sh pipeline.py --step 4`.

**The dev subset grew to 42 files.** We added `9476*` (7 Sydney-area stations) so there's a Southern Hemisphere country to test. Step 2/3 numbers above were for the old 35 files.

### How the code works
1. **`load_country_map()`** reads `country-list.txt` on the **driver** with plain Python (it's tiny: 292 codes). The file has fixed-width columns: the code is in columns 0–1 and the name starts at column 12. The header and blank lines are skipped.
2. **`extract_fips(name)`** returns the **last 2 letters** of the station name:
   - `"LISBOA, PO"` → `PO`
   - `"TWENTYNINE PALMS MC, CA US"` → `US` (US names include the state before the country)
   - `"MANSTON, ENG UK"` → `UK`
   - `"FORMER MIKE"` or `""` → `None`
3. **`season_of(month, lat)`** looks up the Northern Hemisphere season, then swaps it to the opposite season if `lat < 0`.
4. **`enrich_row(r, countries_bc, acc)`** adds `year, month, season, fips, country` to the row. It reads the dictionary with `countries_bc.value`. An unknown code gives `country = None` and adds 1 to `acc["unmapped_rows"]`. It returns a **new dict** (`{**r, ...}`) rather than modifying the row in place.
5. **`load_enriched`** = `load_clean(...)` → `map(enrich_row)`.

### Why the country comes from NAME, not the station ID
Station IDs are grouped by **region**, not by country. The `085*` block contains Portugal **and Cape Verde**, and `0100*` contains Norway **and Svalbard**. Only the end of the NAME tells you the country.

### Full-dataset check (12,159 stations)
| Name ending | Stations | Example |
|---|---|---|
| `..., XX` | 9,317 | `JAN MAYEN NOR NAVY, NO` |
| `..., ST US` (US state first) | 2,653 | `TWENTYNINE PALMS MC, CA US` |
| Others (`X., XX`, `ENG UK`) | ~150 | `ST. ANDRAE I.L., AU` |
| **Unmapped** | **61** | 38 blank names; codes not in the FIPS list: `AE` ×8, `TR` ×4, `JP` ×3, `XK`, `RU`, `OM`, ... |

The codes that don't map (for example `AE` for UAE, where FIPS uses `TC`) look like **ISO codes mixed into the data**. Report them in the report's "Country Mapping" section rather than guessing a country.

### Seasons (meteorological, whole months)
| Months | North (lat ≥ 0) | South (lat < 0) |
|---|---|---|
| Dec, Jan, Feb | Winter | **Summer** |
| Mar, Apr, May | Spring | **Autumn** |
| Jun, Jul, Aug | Summer | **Winter** |
| Sep, Oct, Nov | Autumn | **Spring** |

December belongs to the **winter of the following year**: Dec 2024 goes with Jan–Feb 2025. With 2024 data only, our "Winter" is Jan, Feb and Dec of the same calendar year. That's fine, but mention it in the report.

### Results on the dev subset
```
Same date (2024-01-15), three stations:
   JAN MAYEN NOR NAVY, NO       lat  70.93  -> NORWAY     season Winter  temp -8.2 C
   LISBOA, PO                   lat  38.78  -> PORTUGAL   season Winter  temp 17.4 C
   SYDNEY OBSERVATORY HILL, AS  lat -33.85  -> AUSTRALIA  season Summer  temp 21.2 C
```
Average temperature per (country, season): **Australia's Summer is the warmest (23.9 °C) and its Winter the coldest (12.7 °C).** This passes the plan's validation check that "a Southern Hemisphere country is warmest in Dec–Feb". Norway: Summer 7.4 °C and Winter −5.5 °C, as expected.

### Spark concepts
- **Broadcast variable** (`sc.broadcast(dict)`): the dictionary is sent to each **executor** (worker process) **once** and cached there. Every task then reads it with `.value`.
  - *Without broadcast*, a dict used inside a lambda is serialised **into every task's closure**. With about 12,000 tasks that means about 12,000 copies sent over the network.
  - Broadcast variables are **read-only**. Accumulators are the opposite: workers can only add to them.
- **`reduceByKey` with `(sum, count)`**, the pattern every analysis will use:
  ```python
  .map(lambda r: ((country, season), (temp, 1)))          # key, (sum, count)
  .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))   # add sums and counts
  .mapValues(lambda s: s[0] / s[1])                       # divide only at the end
  ```
  You **never average averages**. Two stations with 10 days and 300 days would otherwise count equally. `reduceByKey` also combines values **inside each partition before the shuffle** (map-side combine), so only small partial sums cross the network. It's a **wide** transformation and creates a stage boundary.
- **`distinct()`**, used to list the unmapped (fips, name) pairs, is also a wide transformation (shuffle).
- **Accumulators are still counted too many times** after several actions. This is fixed in step 5.

### Demo talking points / live edits
- Show the three stations on the same date: same month, different seasons.
- Show Australia's warmest season is Summer.
- Live edit: flip the condition in `season_of` (`lat < 0`) and watch Australia's "Winter" become the hottest season.
- Explain why broadcast and not a plain dict in the lambda.

### Likely questions
- *Why broadcast instead of a join?* The lookup table is tiny (292 rows). A broadcast avoids shuffling the big data RDD. A `join` would shuffle both sides. This is also called a "map-side join".
- *What happens to stations with unknown codes?* `country = None`. They're counted and listed, then **excluded from per-country results** but kept for station-level results.
- *Why not use the station ID prefix for the country?* The prefixes are regional blocks: `085*` mixes Portugal and Cape Verde.
- *Can a task modify the broadcast dict?* No. Broadcast variables are read-only, and changes made on one worker wouldn't be seen anywhere else.

---

## Step 5: Projection + persist (`build_base`)

### What we built
`KEEP`, the index constants (`STATION, NAME, COUNTRY, ... TORNADO`), `project`, `BASE_PARTITIONS`, `build_base` and `storage_info`, plus the new `no_location` accumulator. **`build_base(sc, path)` is the single entry point every analysis will use.** It returns `(base_rdd, acc)`.

### The shared pipeline, end to end
```
textFile → filter(header) → map(parse_line) → filter(None)     step 2
        → map(clean_row) → filter(None)                         step 3
        → map(enrich_row)   (broadcast country dict)            step 4
        → map(project) → coalesce(16) → persist → count()       step 5
```

### How the code works
1. **Projection (`project`)** turns each enriched dict into a **tuple** of only the fields the analyses need (16 at first; **`lat` and `lon` were added in 3.A part 2** for the glitch neighbour check, so 18 now):
   ```
   station, name, country, date, year, month, season,
   temp_c, max_c, min_c, prcp_mm, gust_kn, thunder, snow, hail, tornado
   ```
   Dropped: `lat` (no longer needed once season is set), `fips`, `wdsp_kmh`, `gust_kmh` (converted when printing; the threshold is in knots), `frshtt`, `fog`, `rain`.
   **Index constants** let analyses write `r[TEMP_C]` instead of `r[7]`.
2. **`coalesce(16)`** merges the partitions (explained below).
3. **`persist(StorageLevel.MEMORY_AND_DISK)`** keeps the computed partitions after the first action. If RAM runs out, partitions spill to disk instead of being recomputed.
4. **`count()` inside `build_base`** is the action that fills the cache. Afterwards the accumulators are **final and correct**, because they were counted exactly once.
5. **`setName("gsod_base")`** is the name shown in the Spark UI Storage tab.

### Why tuples instead of dicts
A dict stores **every key name in every record**. A tuple stores only the values.
- Dev subset, both persisted: dict rows **0.49 MB** vs projected tuples **0.31 MB**, about **37% less memory**.
- In PySpark, cached data is stored as **pickled (serialised) Python objects**, so smaller objects directly mean less cache memory.

### Results: persist vs no persist (dev subset)
```
A) No persist:    count 6.37 s | max temp 0.63 s | max gust 0.51 s | missing_GUST 25770  ← 3× too high
C) build_base():  count 3.18 s | max temp 0.14 s | max gust 0.15 s | missing_GUST  8590  ← correct
```
- Actions after the first read from the cache and **skip reading and parsing the CSV files**.
- (The first `count()` in A also includes Spark warm-up, starting the Python worker processes, so compare the 2nd and 3rd actions.)

### Full-year results (12,159 files, 3,919,438 rows)
| | Before | After `coalesce(16)` |
|---|---|---|
| `build_base` (read + cache) | 180 s | **110 s** |
| One action on the cached RDD | **57 s** | **2.6 s** |
| Partitions = tasks per action | 12,159 | 16 |
| Cache size | 99 MB | 98 MB (fits easily in RAM) |

Final accumulators (full year, counted once):
```
malformed 0 | missing_TEMP 0 | missing_MAX 2562 | missing_MIN 3234
missing_PRCP 319142 | missing_WDSP 137503 | missing_GUST 2825360 (72% of days)
no_location 11981 | unmapped_rows 7647 (23 stations)
```

### Problem found: the small-files problem
- `textFile` gives **one partition per file**, so 12,159 partitions. Each action ran **12,159 tiny tasks**, and the scheduling overhead for each task (launching it, sending its closure, collecting its result) was much larger than the actual work, hence 57 s for a simple `max()`.
- **Fix: `coalesce(16)`.** It merges partitions **without a shuffle**. It's a *narrow* transformation, so it is **pipelined into the reading stage**: 16 tasks, each reading about 760 files. That speeds up the read as well (180 → 110 s).
- **`coalesce` vs `repartition`:** `repartition(n)` always does a full **shuffle** (it can increase or decrease the number of partitions and balances them evenly). `coalesce(n)` only **merges** existing partitions locally (it can only decrease), which is cheap.
- **Why 16?** That's 4 tasks per core on 4 cores, enough to keep every core busy and balance uneven files, but small enough that overhead is negligible. It's fixed (not tied to the core count), so E1 runs with `local[1]`, `local[2]` and `local[4]` process **the same 16 partitions**, a fair comparison.
- **Useful for E1's analysis:** "disk I/O and per-task overhead from thousands of small CSV files" is exactly one of the speed-up limits the plan asks you to discuss. We measured it here.

### Problem found: the "malformed" rows
The first full-year run showed `malformed = 11,981`. All of them came from **38 stations (IDs `999999xxxxx`) with an empty LATITUDE and NAME**. Without a latitude there's no season, and without a name there's no country, so the rows are dropped. They're now counted separately as **`no_location`**, so the report can explain them. This also explains why the unmapped count went from 61 stations (checked on the raw files) to **23**: the 38 blank-name stations are now `no_location` instead.

### Spark concepts
- **`persist` is lazy as well.** It only marks the RDD. The data is cached when the **first action** runs.
- **`cache()` vs `persist(MEMORY_AND_DISK)`:** for RDDs, `cache()` = `persist(MEMORY_ONLY)`. If a partition doesn't fit in memory, `MEMORY_ONLY` **drops it and recomputes it** from the lineage every time. `MEMORY_AND_DISK` **spills it to local disk** instead, which is safer on an 8 GB machine.
- **Lineage is still kept.** If a cached partition is lost (an executor dies, as in E4), Spark recomputes **only that partition** from the lineage.
- **`unpersist()`** frees the cache when you're done.
- **The Storage tab** (http://localhost:4040/storage/) shows each persisted RDD: number of cached partitions, memory size and disk size. `storage_info()` prints the same thing from code. To screenshot it: `PAUSE=1 ./run.sh pipeline.py --step 5`, then open the page before pressing Enter.

### Demo talking points / live edits
- Show the accumulators: 25,770 without persist vs 8,590 with persist.
- Show the Storage tab with `PAUSE=1`.
- Live edit: change `BASE_PARTITIONS`, or remove the `.coalesce(...)` line and watch the partition count in `storage_info`.
- Live edit: add a field to `KEEP` (for example `"fog"`). You must also add a constant to the index list, in the same position.

### Likely questions
- *Why persist after projection, not before?* So that only the small tuples are cached, not the large dicts.
- *Why `MEMORY_AND_DISK` and not `cache()`?* If memory is short, partitions spill to disk instead of being recomputed from the CSVs every time.
- *What happens to the cache if a worker dies?* Its cached partitions are lost. Spark recomputes just those partitions from the lineage (this is shown in E4).
- *Why `coalesce` and not `repartition`?* No shuffle is needed: we only want fewer, bigger partitions, not a different distribution of data.
- *Why does the first action take much longer than the rest?* It reads 895 MB of CSV and runs all the parsing and cleaning. Later actions read about 98 MB of cached tuples.

---

## Data update: 3 years (2022–2024)

We downloaded the NOAA archives `2022.tar.gz` and `2023.tar.gz` (107 MB each) into `data/raw/` and extracted them into `data/gsod/2022/` and `data/gsod/2023/`.

| Year | Station files | Size |
|---|---|---|
| 2022 | 12,319 | 910 MB |
| 2023 | 12,311 | 919 MB |
| 2024 | 12,159 | 895 MB |

- **Paths use a Hadoop glob:** `data/gsod/*/*.csv` (`FULL_INPUT`) matches all three years. `DEV_INPUT` uses `data/gsod/*/0100*.csv,...`, the same 42 stations for each of the 3 years.
- `run.sh` now adds **`--py-files pipeline.py`**, which ships our module to the worker processes so the analysis scripts can `import pipeline`. (On a real cluster the workers are on other machines and don't have our files.)

### Data finding: 11 under-reported dates in 2024
On 11 dates in 2024, `03-28 … 03-31, 05-01, 08-12, 11-18 … 11-21, 12-01`, **only 2,250–3,450 stations reported, instead of the usual ~11,000 (about 20–30%)**. Many stations (including Lisbon, Sydney and Jan Mayen) have no row at all for these dates, so they have at most 355 of 366 days in 2024.
- **Correction:** I first wrote "missing at every station", after checking only 3 stations. The full validation run showed all 366 dates present, so I counted stations per date. Lesson: **check a claim on the full data, not 3 examples.** The coverage check now flags these dates automatically.
- **This is a gap in NOAA's archive, not in our code.** Our thresholds still work: the shortest affected month (March) has 27 days, which is ≥ 20. Report this under **"Coverage & Completeness"**.

---

## Analysis 3.A, part 1: Monthly and yearly averages (`analysis_temp.py`)

### What we built
A new file, `analysis_temp.py`, with `MIN_DAYS_MONTH = 20`, `MIN_DAYS_YEAR = 300`, `add_pairs`, `station_month_sums`, `station_year_sums`, `station_info`, `monthly_averages` and `yearly_averages`. Run it with `./run.sh analysis_temp.py`.

### How the code works
1. **Start from the shared base:** `base, acc = build_base(sc, path)`. All the parsing, cleaning and caching is already done.
2. **Station-month sums:** filter `temp_c is not None`, then map to `((station, year, month), (temp_c, 1))`, then `reduceByKey(add_pairs)`.
3. **Station-year sums:** the same, but with the key `(station, year)`. These are computed from the **daily values**, *not* from the 12 monthly averages.
4. **Apply the thresholds:** `.filter(n_days >= MIN)`, then `.mapValues(sum / n)` to get `(avg, n_days)`.
5. **`station_info`** gives `station → (name, country)` using `reduceByKey(max)`.

### Why minimum valid days?
A station that reported only in summer would get a "yearly mean" that is really a **summer mean**, a fake warm year. These are called **partial-year artefacts**. In the dev subset, **42 of 142 station-years were dropped**, for example Hornsund 2022 (9 days) and Edgeøya 2022 (5 days). Those are Arctic stations that started or stopped reporting part-way through the year.

### Why never average averages?
If the yearly mean were the mean of 12 monthly means, a month with 20 valid days would weigh as much as one with 31. Summing the daily values with `(sum, count)` gives the **true mean over all valid days**. The same rule applies later to country averages: sum all the days from all the stations, and don't average the station averages.

### Why `reduceByKey(max)` for the station name (determinism)
A station can appear under slightly different names over the years. `max()` always picks the same one, whatever order the partitions arrive in. **E4 requires the output after a worker failure to be 100% identical to a normal run**, so every choice in the code must be deterministic. Something like "take the first name seen" depends on partition order and could differ between runs.

### Results (dev subset, 3 years, 42,774 rows)
```
Station-months: 1529 total, 1413 kept (>= 20 days), 116 dropped
Station-years :  142 total,  100 kept (>= 300 days), 42 dropped
```
**Validation against public climate normals:**
| Station | 2022 | 2023 | 2024 | Normal |
|---|---|---|---|---|
| Lisbon | 17.31 | 17.42 | 17.29 | ~17.4 °C |
| Sydney Observatory Hill | 17.78 | 18.46 | 18.72 | ~18.4 °C |
| Jan Mayen | *(dropped, 217 days)* | 0.17 | 0.79 | ~−0.5 °C |

The results are very close to the normals. Jan Mayen being slightly warmer fits the fast warming of the Arctic.

**Monthly profile for 2023:** Lisbon peaks in Aug (23.8 °C) and is lowest in Jan (11.1 °C). Sydney is the **mirror image**: it peaks in Feb (23.0 °C) and is lowest in Jun (13.5 °C). This confirms the hemispheres are handled correctly.

### Spark concepts
- **Several analyses reuse the same cached `base`.** Each `count()` / `collect()` above is a separate job, but none of them re-reads the CSVs.
- **`mapValues`** changes only the value and keeps the key. Spark knows the partitioning is unchanged, so a later operation on the same key can **avoid another shuffle**.
- **`collect()` only on small results.** `station_info` has about 100 entries on the dev subset and about 13,000 on the full data, which is fine to bring to the driver. Never `collect()` the 11.7 million-row base.
- **Each `reduceByKey` is a shuffle**, so it adds a stage boundary in the DAG. Here there are 2 shuffles: station-month and station-year.

### Demo talking points / live edits
- Change `MIN_DAYS_YEAR` from 300 to 200 and watch Jan Mayen 2022 (217 days) come back.
- Show the Lisbon/Sydney monthly rows as the hemisphere proof.

### Likely questions
- *Why 20 and 300?* About two-thirds of a month and about 82% of a year: enough days that every season is represented. It's a judgement call; state it in the report.
- *Why compute the yearly mean from daily values and not from the monthly means?* Months have different numbers of valid days. Averaging averages weights them wrongly.
- *Why is everything keyed on station ID and not name?* IDs are unique and stable. Names can change slightly over the years.

---

## Analysis 3.A, part 2: Trends, rankings, warmest year, top MAX, output files

### What we built
- **`analysis_temp.py`:** `ols_slope`, `complete_stations`, `station_trends`, `country_yearly_means`, `complete_ids_country`, `country_trends`, `warmest_year`, `cell_of`, `neighbour_keys`, `unconfirmed_hot_readings`, `top_max_stations` and `run(sc, base)`. `run` writes the 3 files and returns the summary line.
- **`pipeline.py`:** `to_csv_line` and `save_csv` (shared by all analyses), plus `lon` in `clean_row`, and `lat`/`lon` in `KEEP` (18 fields now).
- Run: `./run.sh analysis_temp.py --part 2 ["data/gsod/*/*.csv"]`. The full data takes about 10 minutes, and the log is saved in `logs/full_3A_part2.log`.
- The call tree is in the **Function trace**, section 4, at the top of this file.

### 1. Trend = ordinary least-squares (OLS) slope of the 3 yearly means
`slope = Σ(x − x̄)(y − ȳ) / Σ(x − x̄)²`. With x = 2022, 2023, 2024 this is exactly **(y₂₀₂₄ − y₂₀₂₂) / 2**: the middle year has x − x̄ = 0 and **has no influence on the slope**.
- **Report sentence:** *3 points show a short-term tendency, not a climate trend. One unusual year at either end changes the sign.*
- **Proof from our results:** **France (−0.277 °C/yr) and Spain (−0.109)** come out as "cooling". This is because **2022 was their record-hot year** and 2024 was cooler, not because Europe is cooling.

### 2. Same stations every year ("complete stations")
- **Station trend:** only stations with a valid yearly mean (≥ 300 days) in **all 3 years** are used. That's **9,116 stations** on the full data.
- **Country trend and warmest year:** these use **only those same stations**. If the set of stations changed between years (for example a cold mountain station joining in 2024), the yearly mean would change just because of *which* stations are included, not because of the weather.
- **Country yearly mean:** summed from **daily values** of all its complete stations, so stations aren't averaged as averages. Countries need **≥ 3 complete stations** (`MIN_STATIONS_COUNTRY`) to be ranked: 137 countries qualify.
- **`complete_ids` is a broadcast set** (about 9,000 IDs), so each worker filters locally with `in complete_ids.value`.

### 3. Warming and cooling rankings
- **Only positive slopes count as "warming", and only negative ones as "cooling".** (Bug found on the dev subset: with 3 countries, the "cooling" list showed warming countries.)

| Top warming (°C/yr) | | Top cooling (°C/yr) | |
|---|---|---|---|
| Syria (3 st.) | +0.896 | Angola (4 st.) | −0.510 |
| North Korea (27) | +0.847 | Antarctica (34) | −0.433 |
| Belarus (16) | +0.838 | Iceland (18) | −0.304 |
| Lithuania (10) | +0.810 | France (160) | −0.277 |
| Ukraine (4) | +0.796 | Uruguay (8) | −0.268 |
| Macedonia (15) | +0.770 | New Zealand (49) | −0.229 |
| South Korea (61) | +0.754 | New Caledonia (4) | −0.216 |
| Canada (707) | +0.750 | Kyrgyzstan (9) | −0.181 |
| Latvia (25) | +0.719 | Turkmenistan (23) | −0.109 |
| Egypt (20) | +0.711 | Spain (78) | −0.109 |

**Ranking sanity (for the report):** the top entries have **few stations** (Syria 3, Angola 4, Ukraine 4), so one station can dominate. Ukraine is also affected by war-time station outages. Raising `MIN_STATIONS_COUNTRY` to 10 would remove them; say this in the report.

### 4. Warmest year
| Year | Mean (9,116 complete stations) |
|---|---|
| **2024** | **13.79 °C** |
| 2023 | 13.49 °C |
| 2022 | 13.03 °C |

This matches the public record: 2024 was the warmest year globally, ahead of 2023. (The absolute value is the average over the stations, which are mostly in the Northern Hemisphere and on land, so it's not the "global temperature".)

### 5. Top-10 daily MAX and the sensor-glitch neighbour check
**Problem:** the first full run's top 10 included **56 °C in Maine, 54.4 °C on an Alaskan island, 55.4 °C at Coffee Bay (South Africa)**. These are physically impossible; on those days even the *daily mean* was 39–42 °C.

**Why a simple rule doesn't work:** we measured every reading ≥ 45 °C (17,545 of them). Real events like **Agadir, Morocco at about 50 °C on 11 Aug 2023** and the **California heatwave of Sept 2022** were 10–17 °C above their station's usual mean for that month, exactly the same range as some glitches. A per-station rule can't separate them.

**The fix: check the neighbours** (`unconfirmed_hot_readings`)
1. The map is cut into **2° × 2° cells** (about 220 km): `cell_of(lat, lon)`.
2. Each reading ≥ `HOT_CHECK_C` (45 °C) **asks** its own cell and the 8 surrounding cells for support: `flatMap(neighbour_keys)` produces 9 keys `(date, cell)`.
3. Each reading ≥ 40 °C **answers** in its own cell.
4. `asks.join(answers)` on `(date, cell)`. A reading is **confirmed** if a **different station** recorded ≥ value − 5 °C on the same date.
5. `hot.subtractByKey(confirmed)` gives the unconfirmed readings. These are collected, broadcast as a set, and skipped by `top_max_stations`.

**Result on the full data:** **20,764 readings ≥ 45 °C, 630 not confirmed (3%)**. The rejected ones are exactly the glitches found by hand: Scottsboro AL 56.0, Steven A Bean ME 56.0, Coffee Bay 55.4/54.7, Siteki 55.0, St George Island AK 54.4/53.9, Fort Worth TX 53.9, Thabazimbi 53.6.

**Final top 10** (one row per station; all in the world's known hottest region):
```
 1. 53.0 C  2022-08-05  ABADAN, IR                IRAN
 2. 52.6 C  2022-08-04  BASRAH INTERNATIONAL, IZ  IRAQ
 3. 52.3 C  2022-08-05  ABDALY, KU                KUWAIT
 4. 52.1 C  2022-06-06  JAHRA, KU                 KUWAIT
 5. 52.1 C  2022-08-07  SULAIBIYA, KU             KUWAIT
 6. 52.0 C  2023-08-24  BASRAH AIRPORT, IZ        IRAQ
 7. 52.0 C  2023-08-02  AGHAJARI, IR              IRAN
 8. 52.0 C  2024-05-26  SHAHBAZ AB, PK            PAKISTAN
 9. 51.8 C  2022-08-05  AMARAH, IZ                IRAQ
10. 51.6 C  2022-08-05  SABRIYAH, KU              KUWAIT
```
- **One row per station** (`reduceByKey(max)` on station first): without it, a single station could fill the list with consecutive days of the same heatwave.
- **Limitations (say them):** an isolated *real* reading with no station within about 300 km would be rejected. Cells don't wrap around at ±180° longitude. Readings below 45 °C aren't checked.

### 6. Output files (`save_csv`)
| File | Rows (full data) | Columns |
|---|---|---|
| `output/temp_monthly.csv` | 393,835 | country_name, station_id, station_name, year, month, avg_temp_c, n_days |
| `output/temp_yearly_trend.csv` | 9,116 | country_name, station_id, station_name, n_years, trend_c_per_year |
| `output/top_max_temp_stations.csv` | 10 | rank, station_name, country_name, date, temp_max_c |

How `save_csv` works:
1. `to_csv_line` writes each row with the **`csv` module**, so `"LISBOA, PO"` is quoted. This is the mirror image of step 2's parsing.
2. The **header** is a 1-partition RDD placed **first** with `union`. Then `coalesce(1)` produces one part-file, and `saveAsTextFile` writes the directory.
3. Spark **always writes a directory** (`part-00000`, `_SUCCESS`), so the part-file is moved to the final file name.
4. Rows are **sorted (`sortBy`) before writing**, and values are rounded, so two runs give **byte-identical files**. E4 needs this (`diff` of a normal run against a run with a killed worker).

### Spark concepts in this part
- **`join`** = shuffle both sides by key. Used for station → name/country and `(date, cell)`.
- **`groupByKey` vs `reduceByKey`:** `groupByKey` ships **every value** through the shuffle with no partial combining. Normally avoid it, but here each key has **at most 3 values** (years), so it's cheap and readable.
- **`flatMap`:** one input gives 0..n outputs. Here 1 hot reading gives 9 keys.
- **`subtractByKey`:** keeps the keys of the left RDD that are not in the right RDD (a shuffle).
- **`takeOrdered(n, key)`:** top-n **without a full sort**. Each partition keeps its own top n, and the driver merges them.
- **`.cache()` on `info` and `trends`:** each is reused several times inside `run`, so they're computed once.
- **Broadcast again**, for `complete_ids` and the `rejected` set: small sets used to filter the big RDD without a join.

### Demo talking points / live edits
- France "cooling" is the best illustration of the 3-point slope: (2024 − 2022) / 2.
- Show the rejected list next to the final top 10.
- Live edits: `TOP_N = 5`. `MIN_STATIONS_COUNTRY = 10` (Syria/Angola/Ukraine drop out). `HOT_CHECK_C = 60` (turns the check off, so the glitches come back).

### Likely questions
- *Why does the middle year not matter?* Its x − x̄ is 0, so it adds nothing to the numerator. The slope is just (last − first) / 2.
- *Why only stations present all 3 years?* So the yearly means compare the same stations. Otherwise a change in which stations are included looks like a temperature change.
- *How do you know a 56 °C reading is a glitch?* No station within about 300 km recorded anything close to it that day, and the station's daily mean was impossible too. Real heatwaves cover whole regions.
- *Why `groupByKey` here when it's "bad"?* At most 3 values per key. The usual warning applies when keys have thousands of values.
- *Is the output deterministic?* Yes: names are chosen with `max`, rows are sorted before writing, and values are rounded. That's what the E4 comparison needs.

---

## Analysis 3.B: Precipitation (`analysis_precip.py`)

### What we built
- **`analysis_precip.py`:** `MIN_REPORTED_DAYS_YEAR`, `complete_station_years`, `reported_precip`, `seasonal_averages`, `country_totals`, `run(sc, base)` (writes `precip_seasonal.csv` and returns the summary line) and `demo` (a seasonal table).
- **`pipeline.py`, two new cleaning rules in `clean_row`:** `PRCP_UNREPORTED_FLAGS` (flags I/H) and `PRCP_SYNOP_ARTEFACT_IN` (3.90–3.93 in), with accumulators `unreported_PRCP` and `synop_PRCP`.
- Run: `./run.sh analysis_precip.py ["data/gsod/*/*.csv"]`. The full run takes about 10 minutes; the log is in `logs/full_3B.log`. The call tree is in **Function trace §4b**.

### How the code works
1. **`complete_station_years(base)`:** count the reported precipitation days per `(station, year)` → keep those with ≥ 300 → `collect` → **broadcast** the set.
2. **`reported_precip(base, good)`:** keep rows with a real PRCP value, a known country, and a good station-year.
3. **`seasonal_averages`:** key `(country, season)` → `(mm, 1)` → `reduceByKey(add_pairs)` → `sum / n`. Same `(sum, count)` pattern as 3.A.
4. **`country_totals`:** per country, `(mm, 1)` summed, **joined** with the number of distinct stations (`distinct()` on `(country, station)`).
5. **Wettest country:** among countries with **≥ 3 stations and ≥ 1,000 reported days**, the highest average mm/day.

### "Averages over reported days only" (the plan requires this to be documented)
Missing days are **excluded**, never counted as 0 mm. Three kinds of value count as missing:

| Rule | What | Full data | Why |
|---|---|---|---|
| `99.99` | the official missing code | 951,031 | step 3 |
| flag **I** or **H** | "not reported" / "incomplete": stored as `0.00` | **3,926,783 (33% of all rows!)** | NOAA docs: an I-day is unknown, not dry. Brazil 98% I, India 63% |
| **3.90–3.93 in** | hidden SYNOP code (990 = trace, 991–999 = 0.1–0.9 mm) decoded as 99.0–99.9 mm | 2,517 | spike in the value histogram (3.90 appears 1,064×, 3.95 only 15×), mostly Armenia and Azerbaijan |

### The problem we found: averages over wet days only
The **first full run** gave Azerbaijan ~3,800 mm/yr (real ~450), Nigeria ~4,100 (~1,150), North Korea ~3,900 (~1,000), India ~3,600 (~1,100).

**Two causes, found by looking at the raw files:**
1. **Many stations report precipitation only on wet days.** Their dry days are flagged I, which we exclude, so the "average over reported days" is really an average over **wet days**. For example, an Indonesian station had 4 reported days in 2023, all wet, giving 134 mm/day.
2. **Azerbaijan's stations had the SYNOP artefact:** about 58 days a year at exactly 3.90–3.93 in, often on days with no rain flag at all.

**The fix, chosen by testing on 2023 data:**

| Min reported days per station-year | Portugal (~850) | UK (~1150) | USA (~750–850) | India (~1100) | Nigeria (~1150) |
|---|---|---|---|---|---|
| none | 1,033 | 1,110 | 958 | 3,602 | 4,216 |
| 120 | 947 | 1,110 | 940 | 3,691 | 3,386 |
| **300** | **843** | **1,114** | **853** | excluded | excluded |

**Only 300 removes the bias.** It's the same rule as temperature (`MIN_DAYS_YEAR = 300`). Countries with no station reporting that completely are **excluded, not guessed**. After the fix: 15,448 good station-years, and 82 countries qualify for the ranking.

### Results (full data, 2022–2024)
| Wettest | mm/day | ≈ mm/yr | | Driest | mm/day | ≈ mm/yr |
|---|---|---|---|---|---|---|
| **Micronesia** (5 st.) | **13.02** | 4,754 | | Azerbaijan* | 0.29 | 105 |
| Philippines (15) | 11.16 | 4,074 | | Iraq | 0.46 | 169 |
| Marshall Islands (4) | 9.56 | 3,489 | | Morocco | 0.58 | 213 |
| Malaysia (20) | 8.15 | 2,974 | | Chile | 0.61 | 224 |
| Solomon Islands (4) | 7.76 | 2,831 | | Tunisia | 0.62 | 225 |
| Bangladesh (35) | 7.24 | 2,643 | | Israel | 0.62 | 228 |
| Suriname (3) | 6.50 | 2,373 | | Algeria | 0.68 | 247 |
| Sri Lanka (21) | 6.21 | 2,268 | | Armenia | 0.76 | 279 |
| Vietnam (25) | 5.93 | 2,165 | | Iran | 0.79 | 290 |
| Fiji (10) | 5.74 | 2,094 | | Cyprus | 1.09 | 398 |

- **Wettest country = Micronesia.** Pohnpei is one of the wettest inhabited places on Earth (~4,800 mm/yr). Malaysia and Bangladesh are close to their published averages.
- \***Azerbaijan is a known limitation:** after removing the SYNOP values, its remaining data is implausibly dry (real ~450 mm/yr). Its stations' precipitation reporting is unreliable, so say this in the report.
- **Seasonal sanity:** Portugal Winter 2.78 / Spring 2.19 / **Summer 0.99** / Autumn 4.06 mm/day (dry Mediterranean summer). Australia **Summer 3.19** is its wettest season (Dec–Feb, the Southern Hemisphere summer, when tropical northern Australia gets its monsoon).
- `output/precip_seasonal.csv`: 560 rows (140 countries × 4 seasons).

### Spark concepts
- **A Python error in a lambda only shows up when an action runs.** I forgot to import `YEAR`. Building the plan worked fine; the `NameError` appeared only at `collect()`, raised **in the worker** (`PythonException … worker.py`). That's lazy evaluation.
- **`distinct()`** (a shuffle) to count stations per country.
- **Broadcast vs join to filter by a set:** `good` is about 15,000 `(station, year)` pairs, small enough to broadcast. A join would shuffle the 11.9 million-row base.
- **Several `reduceByKey` on the same cached base.** No CSV is re-read.

### Demo talking points / live edits
- Show the "before/after" of the 300-day rule: India at 3,600 mm/yr is a wet-days-only average.
- Live edits: `MIN_REPORTED_DAYS_YEAR = 0` (the bias comes back). `PRCP_UNREPORTED_FLAGS = ()` (I-days count as 0 mm, so Brazil and India become very dry). `TOP_N = 5`.

### Likely questions
- *Why not count missing days as 0 mm?* Missing doesn't mean dry. It would make countries with poor reporting look like deserts.
- *Why 300 days?* We tested several thresholds. Only 300 made countries with known climates match their averages, and it's consistent with the temperature rule.
- *Why is a station with 4 reported days a problem if we sum days and not averages?* Its 4 days are all wet, so it adds high values without adding the dry days that would balance them.
- *What is flag I?* "No precipitation report for that day". It's stored as 0.00 but means "unknown".

---

## Analysis 3.C: Extreme events (`analysis_extremes.py`)

### What we built
- **`analysis_extremes.py`:** thresholds (`HEAT_MAX_C`, `WIND_GUST_KN`, `HEAVY_RAIN_MM`), `EVENTS`, `event_flags`, `add_tuples`, `extremes_by_country_year`, `gust_plausible`, `gust_records` and `run(sc, base)` (writes `extremes_by_country.csv` and returns the highest-gust summary line).
- **`pipeline.py`:** `wdsp_kn` added to `clean_row` and `KEEP` (19 fields now).
- **`run.sh`** now ships **all modules** with `--py-files pipeline.py,analysis_temp.py,analysis_precip.py,analysis_extremes.py`. 3.C calls `unconfirmed_hot_readings` from `analysis_temp.py` inside its lambdas, so the **workers** must be able to import it too. In local mode it might work by accident, but on the E4 standalone cluster it wouldn't.
- Run: `./run.sh analysis_extremes.py ["data/gsod/*/*.csv"]`. The full run takes about 10 minutes; the log is in `logs/full_3C.log`. The call tree is in **Function trace §4c**.

### Thresholds (documented as the plan requires)
| Event | Rule | Notes |
|---|---|---|
| Heat day | `MAX > 40 °C` | readings rejected by 3.A's **neighbour check** don't count (630) |
| High-wind day | `GUST ≥ 34 kn` (≈ 63 km/h, gale force 8) | compared **in knots**, so there's no conversion rounding |
| Heavy-rain day | `PRCP ≥ 50 mm` | flags I/H and SYNOP 3.90–3.93 in are already `None`, so the fake 99 mm days don't count |
| Thunder / snow / hail / tornado | FRSHTT positions 5 / 3 / 4 / 6 | `True` → 1. Snow = "snow or ice pellets", tornado = "tornado or funnel cloud" |

### How the code works: a tuple of 7 counts
1. **`event_flags(r, rejected)`** turns one station-day into a tuple of seven 0/1 values: `(heat, wind, heavy_rain, thunder, snow, hail, tornado)`. A missing value (`None`) is **never** an event.
2. **Key `(country, year)`**, then **`reduceByKey(add_tuples)`**. `add_tuples` adds element by element: `(1,0,1,…) + (0,1,1,…) = (1,1,2,…)`. **Seven counters in one shuffle** instead of 7 separate jobs.
3. **The order of `EVENTS` = the order in the tuple = the order of the CSV columns.** To add an event, add the condition in `event_flags` **and** the name in `EVENTS` at the same position.

### Counts are **station-days**
If 3 stations in a country each have a heat day on the same date, the count goes up by 3. **The US dominates every raw count** because it has by far the most stations (US 2022: 51,569 wind days, 74,853 snow days). For a fair comparison between countries you'd divide by the number of stations. Say this in the report.

### Results (full data, 2022–2024)
```
Station-day totals:  heat 132,037 | wind 289,812 | heavy rain 49,133 | thunder 549,215
                     snow 791,264 | hail 13,362  | tornado 752
Top heat (country, year):  US 2023 8,231 | US 2024 6,518 | US 2022 5,851 | Algeria 2022 3,790 | India 2022 3,765
Top tornado:               US 2022 50 | US 2023 42 | US 2024 36 | Cayman Islands 2023 30 | Japan 2022 25
```
On the dev subset: **Portugal 2022 = 29 heat days** (the July 2022 heatwave, also in 3.A's top MAX), and **Australia 2022 had the most heavy-rain days** (the 2022 eastern Australia floods).

**Something to check if asked:** Australia 2022 shows 2,155 snow days and 944 hail days, which is high for Australia. FRSHTT flags are whatever the station reported, and some automatic stations may report ice pellets or small hail generously. We take the flags as given.

### Highest gust and the gust-factor check
**First full run:** #2 and #3 were **St George Island, Alaska: 106.1 kn** (the same station as the 3.A temperature glitches) and **Rio Gallegos, Argentina: 103.0 kn**.

**Checking the raw data:**
| Station, date | Mean wind (WDSP) | Gust | Gust ÷ mean | |
|---|---|---|---|---|
| Snyder Rocks, Antarctica, 29 Sep 2022 | **60.5 kn** | 107.2 | **1.8** | real blizzard: the whole day was a storm |
| St George Island, 25 Jan 2023 | 26.2 kn | 106.1 | **4.1** | not credible; max-sustained also missing |
| Rio Gallegos, 29 Dec 2022 | 30.1 kn | 103.0 | **3.4** | not credible; max-sustained also missing |

**Rule (`gust_plausible`):** a gust **≥ 75 kn** (`GUST_CHECK_KN`, above hurricane force) only counts if it's **≤ 3× the day's mean wind** (`MAX_GUST_FACTOR`). In real storms the gust factor is about 1.3–2. The check applies **only to very strong gusts**: thunderstorm gusts of 40–50 kn on calm days are real and still count as wind days (34 kn < 75 kn).

**Result:** **146 gusts rejected.** **Highest gust = 107.2 kn = 198.5 km/h at Snyder Rocks, Antarctica, on 29 Sep 2022.** Next is Mount Washington, NH (a summit famous for extreme winds) with several days at 99.1 kn on 58–70 kn mean winds.

**Limitations to mention:**
- 99.1 kn appears several times as the maximum at Mount Washington and Heidrun. It may be a cap of the instrument or the encoding, so the real gust could have been higher.
- Piggs Peak (Swaziland) at 97.9 kn with a 54 kn mean passes the check, but a 54 kn *daily mean* is itself unusual.

### Spark concepts
- **Tuples as values in `reduceByKey`:** several aggregations in **one pass and one shuffle**.
- **`reduce(max)`** is an **action** (returns one value to the driver). Compare `reduceByKey`, a **transformation** that returns an RDD with one value per key.
- **Deterministic tie-breaking with tuples:** Python compares tuples element by element, `(gust, date, station, …)`, so equal gusts are always resolved the same way. Important for E4.
- **`takeOrdered(5, key)`** per event column: top-n without sorting the whole RDD.
- **Reusing code from another module inside a lambda** requires that module on the workers (`--py-files`).

### Demo talking points / live edits
- **The plan's example: "change the heat-day threshold from 40 to 35 °C"**: `HEAT_MAX_C = 35.0`, rerun, and `heat_days` goes up. One constant, nothing else to change.
- Show the gust table above: the same "check the raw data" approach as for temperature.
- Live edits: `GUST_CHECK_KN = 999` (check off, so St George 106.1 kn comes back as #2). `TOP_N = 5`.

### Likely questions
- *Why count in knots and not km/h?* The threshold is defined in knots (34 kn). Comparing in the original unit avoids conversion rounding at the boundary.
- *Why does the US have the most of everything?* The counts are station-days, and the US has the most stations.
- *Why do heat days use the 3.A glitch filter?* Otherwise a 56 °C sensor spike in Maine would count as a heat day. The filter is applied consistently across analyses.
- *Is the highest gust reliable?* Its gust factor is 1.8 with a 60 kn mean wind. A whole-day storm is consistent with a 107 kn peak, and Antarctica's coast has some of the strongest winds on Earth.

---

## Phase 4: All outputs + validation (`main.py`, `validation.py`)

### What we built
- **`main.py`:** builds the base **once**, runs `analysis_temp.run`, `analysis_precip.run`, `analysis_extremes.run` and `validation.run` on it, writes `summary.txt` and `validation_report.txt`, and prints **timings per part**.
- **`validation.py`:** one function per check in the plan, `check_ranges`, `check_coverage`, `check_hemisphere`, `check_known_stations`, `check_mapping` and `check_counters`, collected into a list of report lines.
- **`pipeline.choose_output_dir`:** sample runs write to **`output/dev/`**, full runs to **`output/`**. I added this after a sample run overwrote the full-data CSVs.
- **`run.sh`** also ships `validation.py` to the workers.
- Full run: `./run.sh main.py "data/gsod/*/*.csv"` takes **12.8 min**; the log is in `logs/full_main.log`. Call trees: **Function trace §0 and §4d**.

### The 6 required files (`output/`)
| File | Rows | Produced by |
|---|---|---|
| `temp_monthly.csv` | 393,835 | 3.A |
| `temp_yearly_trend.csv` | 9,116 | 3.A |
| `top_max_temp_stations.csv` | 10 | 3.A |
| `precip_seasonal.csv` | 560 | 3.B |
| `extremes_by_country.csv` | 687 | 3.C |
| `summary.txt` | 3 results | all three |

**`summary.txt`:**
```
Warmest year (2022-2024, 9116 stations present all years): 2024 with mean 13.79 C
Wettest country (...): MICRONESIA, FEDERATED STATES OF with 13.02 mm/day (4617 days, 5 stations)
Highest wind gust (2022-2024): 107.2 kn = 198.5 km/h at SNYDER ROCKS, AY (ANTARCTICA) on 2022-09-29
```
`summary.txt` is written with **plain Python** (`write_lines`): the 3 lines are already on the driver, so building an RDD just to `coalesce(1)` it would be pointless. The CSVs go through `save_csv` because their rows live in RDDs on the workers.

### Validation results (full data): the plan's checklist
**1. Plausible ranges**
```
TEMP  min -81.28  max 43.33 C   |  MAX min -80.61 max 56.00 C  |  MIN min -82.00 max 42.00 C
PRCP  min 0.00    max 503.68 mm |  GUST min 9.70  max 107.20 kn
All temperatures within -90..57 C → no 9999.9-derived values: YES
MIN <= TEMP <= MAX (0.5 C tolerance): 0 of 11,913,356 rows violate it
```
- The minimum of −81 °C is Antarctica (record −89.2 °C), so it's plausible.
- **MAX = 56.00 here is the Maine glitch.** The range check runs on the raw base, while the 3.A neighbour check removes such readings **from the rankings**. Both views are worth showing: the range check proves there are no sentinel leftovers, and the neighbour check handles the plausible-looking glitches.
- PRCP max 503.7 mm in one day is extreme but possible (typhoons and tropical cyclones have exceeded 1,000 mm/day).

**2. Coverage:** 2022 has 365/365 dates and 2023 365/365. **2024 has 366/366 dates, but 11 are under-reported** (about 20–30% of the usual stations; see the data finding above). Minimum-days thresholds are listed in the report.

**3. Hemisphere: all 8 countries pass.**
| Southern (warmest must be Dec–Feb) | | Northern (Jun–Aug) | |
|---|---|---|---|
| Australia | Summer 23.2 °C ✅ | France | Summer 21.1 °C ✅ |
| Argentina | Summer 23.3 °C ✅ | Canada | Summer 16.2 °C ✅ |
| South Africa | Summer 22.4 °C ✅ | Japan | Summer 25.5 °C ✅ |
| New Zealand | Summer 17.1 °C ✅ | | |
| Chile | Summer 16.9 °C ✅ | | |

**4. Known stations vs 1991–2020 normals** (approximate; cite a source such as Météo-France, IPMA or MET Norway in the report):
| Station | 2022 | 2023 | 2024 | Normal |
|---|---|---|---|---|
| Lisbon | 17.31 | 17.42 | 17.29 | ~17.4 |
| Paris Montsouris | **14.01** | 13.93 | 13.32 | ~12.5 |
| Oslo Blindern | *(< 300 days)* | 6.97 | 7.71 | ~6.9 |

Paris is **+1.5 °C above normal in 2022**, which matches **2022 being France's hottest year on record**. Lisbon is within 0.1 °C.

**5. Country mapping:** 12,892 stations, **25 unmapped** (17,007 rows). The codes are: AE ×9, TR ×4, JP ×3, no code ×2, and EH, NN, OM, PY, RU, UC, XK ×1 each. These look like ISO codes mixed into the data (e.g. AE = UAE, where FIPS uses TC). **5 random mappings** (fixed seed 42, so the same 5 every run), to check by hand against `country-list.txt`:
```
ESPERANCE AERO, AS -> AUSTRALIA | HA TINH, VM -> VIETNAM | KING COVE, AK US -> UNITED STATES
ROTVAER, NO -> NORWAY           | TRAGEN, LY -> LIBYA
```
Plus 37,699 rows from **38 stations with no latitude or name** (`no_location`).

**6. Data-quality counters** (counted once, thanks to persist):
```
malformed 0 | missing_TEMP 0 | missing_MAX 7,987 | missing_MIN 9,447 | missing_PRCP 951,031
missing_WDSP 425,502 | missing_GUST 8,755,510 | unreported_PRCP 3,926,783 | synop_PRCP 2,517
no_location 37,699 | unmapped_rows 17,007
```

**Ranking sanity** (the plan's last check) was done inside each analysis: the minimum-station thresholds (`MIN_STATIONS_COUNTRY`), the neighbour check (630 heat readings), the gust-factor check (146 gusts), and the precipitation coverage rule (wet-day bias). Each is documented in its analysis section above.

### Timings of the full run (input for E1 and the caching comparison)
```
build_base (read + clean + cache)   337.5 s   ← reading/parsing 2.7 GB, about 36,800 files
3.A temperature                     167.1 s
3.B precipitation                    46.1 s
3.C extremes                         87.6 s
validation                          125.9 s
TOTAL                               769.3 s   (12.8 min, local[*] = 4 cores)
```
**44% of the time is building the base**, and everything after it reads from the cache. Without persist, each analysis would pay those ~5.6 minutes again. We'll measure that in the caching comparison.

### Spark concepts
- **One `SparkContext`, one cached base, many jobs.** Each action in each analysis is a separate **job** in the Spark UI (Jobs tab), and all of them read the same cached RDD.
- **`RDD.stats()`:** count, mean, stdev, min and max in **one pass** (a single aggregate), instead of 5 separate jobs.
- **`takeSample(False, 5, seed=42)`:** random but **reproducible**. Same seed, same sample.
- **Python modules on the workers:** `main.py` imports the analyses on the driver, but their lambdas run on the workers, which is why `--py-files` lists all five files.

### Demo talking points / live edits
- Run `./run.sh main.py` (sample, about 35 s) live: all 6 files appear in `output/dev/` with a summary and a validation report.
- Show `summary.txt` and the hemisphere table.
- The 2024 correction is a good story for the defence: a claim based on 3 stations was wrong, and checking it on the full data showed the truth.

### Likely questions
- *Why not run the three analysis scripts separately?* Each would rebuild the base (5.6 min). One application with one cache does it once.
- *Why is MAX 56 °C in the range check if you filter glitches?* The range check is on the raw cleaned data and confirms there are no sentinel leftovers. Glitches are filtered where they matter: rankings and heat days.
- *Are the normals exact?* They're approximate 1991–2020 values; the report must cite a source. The check is about the order of magnitude and sign, not 0.1 °C.
- *What does "0 violations of MIN ≤ TEMP ≤ MAX" tell you?* That our conversions and sentinel handling didn't corrupt any value, for example a °F/°C mix-up or a sentinel converted by mistake.

---

## Phase 5 – E1: Scalability (`e1_scalability.py`, `e1.sh`)

### What we built
- **`e1_scalability.py <label> <input>`:** one run = `build_base` + Analysis 3.A, then **reads the metrics from Spark's REST API** (`http://localhost:4040/api/v1/applications/<id>/stages`, the same numbers as the Stages tab) and appends one row to `output/e1/e1_results.csv`. Outputs go to `output/e1/`.
- **`e1.sh`:** the plan's 5 runs **one after the other** (never in parallel: they would compete for the cores), with `MASTER=local[N]`. Each run writes a log `logs/e1_<label>.log` and an **event log** in `logs/spark-events/`.
- **`history.sh`:** starts Spark's **History Server** (http://localhost:18080), which replays finished runs from their event logs: Jobs, Stages, DAG, Storage tabs, exactly like the live UI. **Use it for the E1 screenshots.**
- **3.A change:** the years are no longer hard-coded (`YEARS` removed). `run` asks the data which years exist (`n_years`), so 3.A also runs on 1 or 2 years. With 1 year a trend can't exist: `ols_slope` returns `None`.

### Machine (say this in the report!)
Intel **i5-7360U: 2 physical cores, 4 logical threads** (Hyper-Threading), 8 GB RAM, SSD. So `local[4]` = 4 threads on **2 real cores**.

### Results (`output/e1/e1_results.csv`)
E1 was run **twice** (the first run's event logs were deleted by mistake, see below). The table uses the **second run**, which has event logs for the History Server. The first run is kept in `output/e1/e1_results_first.csv`.

| Run | Data | Master | Rows | build_base | 3.A | **Total** | Speed-up | 1st run total | Tasks | Shuffle read / write |
|---|---|---|---|---|---|---|---|---|---|---|
| R1 | 2022 | local[1] | 3.98 M | 197.0 s | 109.0 s | **306.0 s** | 1.00× | 308.4 s | 835 | 17.8 / 12.9 MB |
| R2 | 2022 | local[2] | 3.98 M | 120.3 s | 63.7 s | **184.0 s** | 1.66× | *261.3 s* | 835 | 17.8 / 12.9 MB |
| R3 | 2022 | local[4] | 3.98 M | 106.0 s | 64.5 s | **170.5 s** | 1.79× | 173.7 s | 835 | 17.8 / 12.9 MB |
| R4 | 2022–23 | local[*]=4 | 8.01 M | 202.9 s | 112.9 s | **315.8 s** | | 316.5 s | 835 | 31.6 / 23.4 MB |
| R5 | 2022–24 | local[*]=4 | 11.93 M | 300.4 s | 162.1 s | **462.6 s** | | 464.6 s | 835 | 45.2 / 34.1 MB |

(16 jobs, 38 completed stages in every run.)

**Repeatability:** R1, R3, R4 and R5 agree within 2% between the two runs. **R2 does not** (261 s, then 184 s). In the first R2 the build stage's summed task time was 361 s against 226 s the second time: something else was using the CPU or disk then. **Lesson: repeat timing measurements and report the outlier rather than trusting one run.** My first interpretation ("2 cores barely help") was based on that outlier and was wrong.

### Interpretation
**1. Strong scaling (same data, more cores: R1 → R2 → R3)**
- **1 → 2 cores: 1.66×.** Good: the machine has **2 physical cores**, so `local[2]` puts one task on each.
- **2 → 4 "cores": only 1.79× in total** (+8%). The 4 are **hyper-threads on the same 2 cores**: they share the execution units, so they add very little. The real limit of this machine is ~2×.
- Efficiency: 1.66 / 2 = **83%** on 2 cores; 1.79 / 4 = **45%** if you count threads.
- **Why not exactly 2× on 2 cores?**
  - **Small-files I/O:** the build stage opens **~12,300 files per year**. Opening a file costs the same whatever its size, and all tasks share one disk.
  - **PySpark uses 2 processes per task:** a JVM thread reads the files and a **Python worker** parses them, so even `local[1]` already keeps a bit more than one core busy.
  - **Serial parts (Amdahl's law):** the driver (collect, sorting the top-10, writing CSVs with `coalesce(1)`), JVM/Python start-up, and many small jobs don't get faster with more cores.
- **3.A alone** (data cached, no file I/O): 109 → 64 → 65 s. Same picture: 2 cores help, hyper-threads don't.

**2. Data scaling (same 4 cores, more data: R3 → R4 → R5)**
- Data ×2 → time ×1.85; data ×3 → time ×2.71. **Slightly better than linear**, because fixed costs (start-up, driver work, small jobs) are paid once.
- **Shuffle grows linearly** with the data (17.8 → 31.6 → 45.2 MB read) but stays **tiny compared with the input** (2.7 GB of CSV for 3 years): `reduceByKey` combines on the map side, so only one partial (sum, count) per key and partition crosses the shuffle.

**3. The number of tasks is constant: 835 in every run**
- `coalesce(16)` in `build_base` fixes **16 partitions**, so every stage has 16 tasks whether we read 1 or 3 years. **More data = bigger tasks, not more tasks.**
- Consequence: with 16 tasks and 4 cores there are 4 "waves" of tasks; on a bigger cluster (e.g. 64 cores) 16 partitions would leave cores idle → you'd increase `BASE_PARTITIONS` (rule of thumb: 2–4 tasks per core).

### Screenshots for the report (History Server)
1. `./history.sh` → http://localhost:18080 → click an application (e.g. `E1-R5_3y_localall`).
2. **Jobs tab:** the list of 16 jobs with durations. **Stages tab:** tasks, input, shuffle read/write per stage. Click a job → **DAG Visualization** (the shuffle boundaries between stages).
3. **Executors tab:** with `local[N]` there is one executor (the driver) with N cores.
4. `./history.sh stop` when done.

### Mistakes made (and lessons)
- **3.A had the years hard-coded** → runs R1–R4 crashed with `IndexError` on 1–2 years. Fixed with `n_years` read from the data.
- **I tested that fix while R5 was still running**: both competed for the 4 threads, so R5's timing was invalid, and the test **overwrote 3 files in `output/`**. → Rule: **no other Spark job during a timing experiment**, and `choose_output_dir` now sends **every input except the full one** to `output/dev/`. All 5 runs were redone from scratch; the 3 overwritten files are regenerated by the next full `main.py` run.
- **Paths with spaces:** Spark's `file://` URIs and `sbin/*.sh` scripts break on `DISTRIBUTED ARCH & PROGRAMMING ISEP`. Fix: relative event-log path, and symlinks without spaces (`~/spark-lab5`, `~/spark-lab5-run/events`) for the History Server.
- **Spark 4 event logs are folders** (`eventlog_v2_<app>/`, compressed with zstd), not single files.
- **I deleted the first E1 event logs by mistake.** A cleanup loop was meant to keep logs whose app name started with "E1-", but it read only the first 4,000 bytes, where the name isn't, so every name came out empty and everything was deleted. Lesson: never delete based on a match that can come out empty. E1 was rerun (which exposed the R2 outlier).

### Likely questions
- *Why not 4× faster with 4 cores?* Only 2 physical cores (the other 2 are hyper-threads), a shared disk for 12k small files, Python + JVM per task, and serial driver parts (Amdahl).
- *Why did you run E1 twice?* The event logs were lost, and the repeat exposed an outlier (R2 261 s vs 184 s). One measurement isn't enough.
- *Why exactly the same number of tasks with 3× the data?* `coalesce(16)`: the partition count is fixed by us, not by the data size.
- *How would you scale this further?* More partitions on a bigger cluster, fewer/larger input files (e.g. one Parquet file per year), and DataFrames (no Python serialization).

---

## Phase 5 – Caching comparison + DAG (`main.py --no-persist`)

### What we did
- `pipeline.PERSIST` (set by `main.py --no-persist`): when False, `build_base` returns the **plain lazy RDD**, with no `persist` and no `count`.
- Same pipeline, all 3 analyses, on **2022** (3.98 M rows), `local[*]`, `--no-validation`, outputs to `output/caching/persist/` and `output/caching/nopersist/`. Logs: `logs/caching_*.log`.
- Why 2022 and not 3 years: without persist, the full data would take an estimated **~2 h**. One year shows the same effect.

### Results
| | build_base | 3.A | 3.B | 3.C | **Total** |
|---|---|---|---|---|---|
| **WITH** `persist(MEMORY_AND_DISK)` | 105.3 s | 66.1 s | 16.7 s | 29.0 s | **219.0 s** |
| **WITHOUT** persist | 0.8 s *(lazy, nothing read)* | 1,313.8 s | 389.9 s | 804.6 s | **2,509.2 s** |

- **11.5× slower without persist** (42 min vs 3.7 min). **Outputs identical** (`diff -r`): caching changes the speed, never the result.
- **Storage tab** (with persist): `gsod_base`, **16/16 partitions cached, 119 MB in memory, 0 MB on disk**. (Full 3 years: 356 MB, `logs/full_main.log`.) MEMORY_AND_DISK would spill to disk if RAM ran out; here everything fit.
- **Why so slow:** without persist, **every action** walks the lineage back to `textFile`: re-read 12,300 files, re-parse, re-clean, re-enrich. The build stage takes ~100 s, and 3.A alone has ~12 actions that need the base.

### Proof from the accumulators: the base was rebuilt 25 times
| Counter | With persist | Without persist | Ratio |
|---|---|---|---|
| missing_MAX | 3,222 | 80,550 | **25.0×** |
| unreported_PRCP | 1,274,581 | 31,864,525 | **25.0×** |
| no_location | 12,310 | 307,750 | **25.0×** |

Accumulators updated **inside transformations** are incremented each time the transformation **re-runs**. Without persist, the cleaning ran 25 times, once per action that read the base, so every counter is exactly 25× too high. This is why `build_base` persists and then calls `count()` **once**: counters are correct and computed once. (Spark only guarantees exactly-once accumulator updates inside **actions**, like `foreach`.)

### DAG breakdown (one job of 3.B, `country_totals`)
In the History Server: app `gsod-main data/gsod/2022/*.csv --no-validation --out=output/caching/persist` → **Jobs** → job 21 (`collect at analysis_precip.py:102`) → **DAG Visualization**.
```
Stage 65 (16 tasks)  gsod_base [green dot = read from CACHE] → filter (reported_precip) → map (country, (mm, 1))
                     → reduceByKey: map-side combine, writes shuffle files        ⇄ STAGE BOUNDARY
Stage 66 (16 tasks)  gsod_base [cache] → filter → map (country, station) → distinct  ⇄ boundary
Stage 67 (16 tasks)  after distinct → map (country, 1) → reduceByKey               ⇄ boundary
Stage 68 (16 tasks)  read both shuffles → join (cogroup) → mapValues → collect to the driver
```
- **Narrow transformations** (`filter`, `map`, `mapValues`, and also `coalesce`) stay **inside** a stage: each output partition depends on one input partition, so Spark **pipelines** them: one task does filter → map → … per record, with no data movement.
- **Wide transformations** (`reduceByKey`, `distinct`, `join`, `groupByKey`, `sortBy`, `subtractByKey`) need records with the same key **together**, so they **shuffle**: the stage writes shuffle files and the next stage reads them. That's a **stage boundary**.
- **Number of tasks per stage = number of partitions:**
  - **16:** stages that read `gsod_base` (`coalesce(16)`), and shuffle stages, which keep 16 partitions (by default `reduceByKey` uses the parent's partition count).
  - **32 or 48:** a `join` or `subtractByKey` of 2 or 3 RDDs with **different partitioners**: Spark takes the union of the parents' partitions (16 + 16, or 16 + 16 + 16).
  - **1:** `coalesce(1)` before writing a CSV.
  - Without `coalesce` the first stage would have **one task per file (~12,300)**.
- **Skipped stages** (grey in the DAG): when a later job needs a shuffle that an earlier job already wrote, Spark **reuses the shuffle files** instead of recomputing. That's why stage IDs jump (5 → 9 → 13).
- **Our sortBy creates 2 jobs:** one to **sample** keys (to choose the range-partition boundaries) and one to actually sort.

### Likely questions
- *Why MEMORY_AND_DISK and not cache()?* `cache()` = MEMORY_ONLY: partitions that don't fit are **recomputed** from the CSVs; MEMORY_AND_DISK **spills them to disk**, and reading local disk is much cheaper than re-parsing 12k files.
- *Why does no-persist take only 0.8 s for build_base?* **Lazy evaluation**: without the `count()` nothing runs; the cost moves to the analyses' actions.
- *Is the result different without persist?* No: transformations are deterministic, so recomputing gives the same data. Only the accumulators differ, as shown above.

---

## Phase 5 – E4: Fault tolerance (`e4.sh`)

### Setup
- **Spark Standalone cluster:** 1 master (`spark://localhost:7077`, UI http://localhost:8080) + **2 workers**, each **2 cores and 2 GB**. Executors 1 GB, driver 2 GB (the machine has 8 GB).
- `./e4.sh all` = `start` → **normal run** → **fault run** → `compare` → `stop`. Input: **2022–2023** (8 M rows), `main.py --no-validation --out=output/e4/<normal|fault>`.
- **The kill is automatic and timed.** `killer()` polls the driver's REST API every 3 s. When **≥ 3 jobs have finished** (so the base is cached) **and a stage has running tasks**, it runs `kill -9` on worker 2 (pid from `~/spark-lab5-run/pids/…Worker-2.pid`) and saves the Master's JSON before and after (`output/e4/master_*_kill.json`).

### Results (`logs/phase5.log`, `logs/e4_*.log`)
```
E4 KILL 23:49:42: 4 jobs done, stage 13 running 5 tasks -> kill -9 worker 2 (pid 25637)
  after kill: worker ...53397 DEAD      after kill: worker ...53394 ALIVE
normal run 445.3 s     fault run 573.5 s   (+128 s = recomputation on half the cores)
extremes_by_country.csv  IDENTICAL   precip_seasonal.csv  IDENTICAL   summary.txt  IDENTICAL
temp_monthly.csv         IDENTICAL   temp_yearly_trend.csv IDENTICAL  top_max_temp_stations.csv IDENTICAL
E4 RESULT: all outputs 100% identical
```
From the event log (`python3 eventlog_summary.py e4/fault`):
```
executor removed -> 0: worker lost: 192.168.1.163:53397 got disassociated
failed tasks {'ExecutorLostFailure': 2, 'FetchFailed': 3, 'Resubmitted': 4}    stage re-attempts 2
```

### What happened, step by step (say this in the defence)
1. **Worker 2 dies** → its executor (which ran tasks and held **half of the cached `gsod_base` partitions** and **shuffle files**) dies with it. The Master marks the worker **DEAD**; the driver removes **executor 0**.
2. **ExecutorLostFailure (2):** the tasks running on that executor at that moment failed → the scheduler **re-schedules them on the surviving executor**.
3. **FetchFailed (3):** tasks of the next stage tried to read shuffle files that were on the dead executor → Spark marks that **parent stage as needing recomputation** and **re-runs it (stage re-attempt)**, but only for the **lost map outputs**.
4. **Resubmitted (4):** finished tasks whose outputs were lost with the executor are resubmitted.
5. **Lost cached partitions** of `gsod_base` are **recomputed from lineage**: Spark knows how each partition was built (`textFile` → `filter` → `map(parse)` → … → `coalesce`) and re-runs exactly that chain for the missing partitions only, on worker 1.
6. Because every transformation is **deterministic**, the recomputed partitions are identical → **identical outputs** (same MD5).

**Why identical byte for byte, not just "same numbers":** we made the outputs deterministic: `sortBy` before writing, rounding, tie-breaks in rankings (sorting by value **then** name), and `max` for names. Without the sorting, the row order could depend on which executor finished first.

**Accumulators are the exception:** retried tasks add to the counters again, so after a failure they can be **over-counted**. That's why they are diagnostics, not results.

### Screenshots (History Server, app `gsod-main … --out=output/e4/fault`)
- **Executors tab:** executor 0 **Dead**, with the reason "worker lost"; executor 1 Active, with the higher task count.
- **Stages tab:** the stage with **failed tasks** (ExecutorLostFailure / FetchFailed) and its **retry** ("attempt 1").
- **Jobs tab → the job containing it → DAG:** the re-attempted stage.
- *Live only* (not in the History Server): the Master UI http://localhost:8080 showing worker 2 **DEAD**. To capture it: `./e4.sh start`, then `./e4.sh fault` in a second terminal while you watch :8080, then `./e4.sh stop`. Otherwise use `output/e4/master_after_kill.json`.

### Likely questions
- *What if the driver dies?* The application fails: the driver holds the DAG and scheduler. Lineage protects against **executor/worker** loss, not driver loss (that needs cluster-mode supervision or checkpointing).
- *Why not replicate data like HDFS?* Lineage is cheaper: no copies in normal operation, recompute only on failure. For very long lineages you can `checkpoint()` to cut them.
- *Why the FetchFailed?* Shuffle files live on the executor that wrote them; when it dies they're gone, so the parent stage must recompute them.

---

## Phase 5 – Bonus: 3.B with DataFrames / Spark SQL (`bonus_precip.py`)

### What we built
- **Same rules as the RDD version** (no LATITUDE → drop; PRCP 99.99 / flag I,H / 3.90–3.93 in → missing; inches → mm; season flipped south; country = last 2 letters of NAME; station-years ≥ 300 reported days), but written with **built-in column functions only** (`F.trim`, `F.when`, `F.substring`, `F.split`, `isin`, `between`, `groupBy().agg(avg, count)`, `join`).
- The seasonal averages use the **DataFrame API**; the wettest country uses **Spark SQL** (`createOrReplaceTempView("reported")` + `spark.sql(WETTEST_SQL)`).
- 3 modes: `rdd` (build_base + `analysis_precip.run`), `df` (nothing cached), `dfcache` (the cleaned rows with a precipitation value cached once, like the RDD version's base).
- `explain(True)` is saved to `output/bonus/explain_df.txt` and `explain_dfcache.txt`.

### Results (full data, 3 years, `output/bonus/bonus_results.csv`)
| Version | Time | Jobs | Tasks | Input read | Shuffle read |
|---|---|---|---|---|---|
| RDD (build_base + 3.B) | **351.2 s** | 7 | 193 | 4.2 GB | 0.7 MB |
| DataFrame, nothing cached | 667.9 s | 26 | 24,650 | 11.1 GB | 137.5 MB |
| **DataFrame, cached once** | **264.5 s** | 20 | 22,370 | 3.1 GB | 102.1 MB |

**All three `precip_seasonal.csv` files are identical** to each other and to `output/precip_seasonal.csv`. All three find Micronesia, 13.02 mm/day.

### Interpretation
- **Cached DataFrame is 25% faster than RDD** (264 s vs 351 s) **while doing the same work**. Why:
  - **No Python per row.** In the RDD version every row goes JVM → (serialize/pickle) → Python worker → `csv.reader`, `float()`, dicts → pickle back. In the DataFrame version **the whole pipeline runs in the JVM**: no Python worker, no serialization.
  - **Catalyst optimizer:** **column pruning.** The plan's `FileScan csv [STATION, DATE, LATITUDE, NAME, PRCP, PRCP_ATTRIBUTES]` parses only **6 of the 28 columns**. Filters are combined and pushed down, before the projection.
  - **Tungsten:** rows in a compact **binary format** (not Python objects), and **whole-stage code generation**: the `*(1)`, `*(2)` in the plan mean several operators are compiled into **one Java function** (like our pipelining, but compiled).
  - **Partial aggregation:** `HashAggregate(partial_avg, partial_count)` → `Exchange` → `HashAggregate(avg)`, the same map-side combine as our `reduceByKey` with (sum, count).
  - **Adaptive Query Execution (AQE):** the initial plan had a **SortMergeJoin** with the country list; **at runtime** AQE saw the list is tiny and switched to a **BroadcastHashJoin** (`isFinalPlan=true`). That's what we did by hand with `sc.broadcast`.
- **The naive DataFrame version was 2× slower than RDD.** No cache → **every query re-reads all the CSVs** (11.1 GB read = the CSVs ~4 times: seasonal query, the station-year subquery on both sides of the join, the SQL query). **Catalyst optimizes each query, but it does not reuse work between queries:** you still have to `cache()` what you reuse, exactly like with RDDs.
- **More shuffle in the DataFrame version** (102 MB vs 0.7 MB): the station-year filter is a **join** (SortMergeJoin, which shuffles the 7 M rows), while the RDD version **broadcast a set** of good station-years and filtered locally. The RDD approach is smarter here, because we know the set is small. A `F.broadcast(good)` hint would make Spark do the same.
- **More tasks** (22–24k vs 193): the CSV reader packs files by size (`maxPartitionBytes`), and AQE/shuffle default to 200 partitions. Our RDD version forces 16 with `coalesce`.

### Likely questions
- *Why are DataFrames faster than Python RDDs?* No Python ↔ JVM serialization per row, column pruning, code generation, binary rows, and an optimizer that rewrites the plan (AQE broadcast).
- *Then why was your first DataFrame version slower?* No caching: 4 re-reads of 2.7 GB of CSV. With caching it's faster.
- *Would you use DataFrames in practice?* Yes, for this kind of aggregation. RDDs remain useful for custom logic (our neighbour check and the parsing with accumulators), but a UDF in a DataFrame brings back the Python cost.

---

## Screenshot checklist for the report
Start: `./history.sh` → http://localhost:18080. Each run is listed by app name. Stop: `./history.sh stop`.

| # | For | App (History Server) | Tab / what to show |
|---|---|---|---|
| 1 | E1 | `E1-R1_2022_local1` and `E1-R5_3y_localall` | **Jobs** (16 jobs + durations), **Stages** (tasks, input, shuffle read/write) |
| 2 | E1 | `E1-R3_2022_local4` | **Executors** (1 executor = driver, 4 cores) and Event Timeline (4 tasks in parallel) |
| 3 | Caching | `gsod-main data/gsod/2022/*.csv --no-validation --out=output/caching/persist` | **Storage**: `gsod_base` 16/16 cached, 119 MB memory |
| 4 | Caching | the same app and `…--no-persist…` | **Jobs**: compare durations (each job re-reads the CSVs without persist) |
| 5 | DAG | persist app → job 21 (`collect at analysis_precip.py:102`) | **DAG Visualization**: green cache dot, stage boundaries at reduceByKey/distinct/join |
| 6 | E4 | `gsod-main data/gsod/2022/*.csv,data/gsod/2023/*.csv --no-validation --out=output/e4/fault` | **Executors**: executor 0 Dead "worker lost"; **Stages**: failed tasks + retried stage attempt |
| 7 | E4 | `…--out=output/e4/normal` | **Executors**: both executors alive, for comparison |
| 8 | E4 | *(live)* Master UI :8080 | Worker DEAD (optional, see the E4 section) |
| 9 | Bonus | `bonus-3B-dfcache` | **SQL / DataFrame** tab: query plan graph; + `output/bonus/explain_dfcache.txt` |
| 10 | Bonus | `bonus-3B-rdd` vs `bonus-3B-df*` | **Stages**: shuffle read/write per stage |

---

<!-- Next: Phase 6: PDF report (all tables are in these notes), team contribution section, rehearsal of live edits -->




