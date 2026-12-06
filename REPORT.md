# II.3502 – Distributed Architectures and Programming
# Lab 5: Climate analysis of NOAA GSOD 2022–2024 with Apache Spark (PySpark RDD API)

**Team:** _[name 1 (number)]_, _[name 2 (number)]_, _[name 3 (number)]_
**Date:** _[submission date]_
**Repository:** https://github.com/anshuman-krishna/ii.3502-spark-lab

> Draft. Items in _[brackets]_ must be completed, and each **[Figure]** marks where a screenshot goes (see the checklist in the appendix).

---

## 1. Introduction
We analyse three years (2022–2024) of the NOAA **Global Surface Summary of the Day** (GSOD): one CSV file per weather station and year, **36,789 files, 2.7 GB, 11.9 million daily observations** from about 12,900 stations. All processing uses the **PySpark RDD API**. Spark SQL/DataFrames are used only in the bonus comparison.

We produce the six required outputs (temperature, precipitation and extreme-event analyses, plus a summary), validate them, and study Spark's distributed execution: scalability (E1), caching and the DAG, fault tolerance on a standalone cluster (E4), and an RDD vs DataFrame comparison (bonus).

## 2. Environment
| | |
|---|---|
| Machine | MacBook Pro, Intel Core i5-7360U @ 2.3 GHz: **2 physical cores, 4 hardware threads**, **8 GB RAM**, SSD |
| OS | macOS 13 (Darwin 22.6) |
| Spark | **Apache Spark 4.3.0** (pre-built for Hadoop 3), local mode and Standalone mode |
| Java / Python | OpenJDK 21 / Python 3.10 |
| Memory settings | `--driver-memory 3g` (local mode); E4 cluster: driver 2 GB, 2 workers × (2 cores, 2 GB), executors 1 GB |

Background applications were closed during timed runs, and all timed runs were executed **sequentially**, never two at once.

## 3. Architecture

### 3.1 One shared pipeline, one cached base RDD
All analyses import one module, `pipeline.py`. `main.py` builds the cleaned base RDD **once**, persists it, and runs the three analyses and the validation on it.

```
sc.textFile("data/gsod/*/*.csv")             one partition per file (~36,800)
 → filter(not header)                         the header line appears once per file
 → map(parse_line)                            csv.reader (names contain quoted commas)
 → map(clean_row) → filter(not None)          sentinels, flags, unit conversion, accumulators
 → map(enrich_row)                            year, month, season (hemisphere-aware), country (broadcast)
 → map(project)                               dict → 19-field tuple
 → coalesce(16)                               narrow: 36,800 tiny partitions → 16 tasks
 → persist(StorageLevel.MEMORY_AND_DISK) → count()
        ├─ analysis_temp.run      (3.A)  → temp_monthly.csv, temp_yearly_trend.csv, top_max_temp_stations.csv
        ├─ analysis_precip.run    (3.B)  → precip_seasonal.csv
        ├─ analysis_extremes.run  (3.C)  → extremes_by_country.csv
        ├─ summary.txt
        └─ validation.run                → validation_report.txt
```

Design decisions:
- **Parsing with `csv.reader`, never `split(",")`:** station names contain commas inside quotes (`"LISBOA GEOFISICA, PO"`). Lines with a wrong column count are dropped and counted.
- **Projection to tuples:** each record keeps only the 19 fields the analyses need, in a tuple, not a dict. A dict repeats every key name in every record. Index constants (`r[TEMP_C]`) keep the code readable.
- **`coalesce(16)` before persisting:** `textFile` creates one partition per file. With 12,000+ tiny tasks per action, scheduling overhead dominated: **57 s per action on one year, down to 2.6 s after `coalesce`**. `coalesce` is a narrow transformation (no shuffle), so it is pipelined into the reading stage.
- **`persist(MEMORY_AND_DISK)` followed by one `count()`:** this materialises the cache and makes the accumulators final, counted exactly once (see §8.1). The full base takes **356 MB in memory** (Storage tab), for 16/16 partitions.
- **Broadcast variables:** the FIPS → country map, the set of "complete" stations (≈9,000 IDs), the rejected glitch readings, and the set of valid precipitation station-years (≈15,000). Small lookup sets are broadcast instead of joined, so the 11.9 M-row base is never shuffled for them.
- **Means are always computed from `(sum, count)`** with `reduceByKey`. We never average averages.
- **Deterministic outputs:** rows are sorted (`sortBy`) before writing, values are rounded, and rankings break ties with tuples (value, then name). Two runs therefore give byte-identical files, which E4 relies on.
- **Output writing:** `save_csv` prepends the header as a 1-partition RDD (`union`), uses `coalesce(1)` and `saveAsTextFile`, then moves `part-00000` to the final file name.

### 3.2 Code organisation
| File | Content |
|---|---|
| `pipeline.py` | Parsing, cleaning, accumulators, enrichment, projection, `build_base`, `save_csv` |
| `analysis_temp.py` / `analysis_precip.py` / `analysis_extremes.py` | Analyses 3.A / 3.B / 3.C |
| `validation.py` | Validation checks |
| `main.py` | Complete job (flags `--no-validation`, `--no-persist`, `--out=DIR`) |
| `e1_scalability.py`, `e1.sh`, `e4.sh`, `bonus_precip.py` | Experiments |
| `eventlog_summary.py`, `history.sh` | Event-log analysis and Spark History Server |

## 4. Data cleaning decisions
| Issue | Decision | Rows affected (full data) |
|---|---|---|
| Missing-value sentinels: `9999.9` (TEMP/MAX/MIN, °F), `99.99` (PRCP, in), `999.9` (WDSP/GUST, kn) | → `None` **before** any conversion (otherwise 9999.9 °F would become a plausible-looking 5,537.7 °C). The row is kept: a missing gust doesn't remove the day from the temperature analysis | MAX 7,987 · MIN 9,447 · PRCP 951,031 · WDSP 425,502 · GUST 8,755,510 |
| PRCP flag **I** (no report) or **H** (incomplete), stored as `0.00` | Treated as **missing, not 0 mm** (NOAA documentation). Counting them as dry days would make Brazil (98% I-flags) and India (63%) look like deserts | **3,926,783 (33%)** |
| PRCP **3.90–3.93 in** (99.0–99.9 mm) | Mis-decoded WMO SYNOP codes (990 = trace, 991–999 = 0.1–0.9 mm), found as a spike in the value histogram (3.90 in: 1,064×; 3.95 in: 15×). Treated as missing | 2,517 |
| 38 stations with no LATITUDE/NAME | Dropped (no season or country can be derived), counted separately | 37,699 rows |
| Country code not in `country-list.txt` (25 stations, mostly ISO codes such as `AE`) | Kept for station-level outputs, excluded from country aggregates | 17,007 rows |
| Units | °F → °C, inches → mm, knots kept for thresholds (34 kn) and converted to km/h for display | – |
| Seasons | Meteorological seasons (DJF/MAM/JJA/SON), **swapped for latitude < 0**: January is summer in Sydney | – |
| FRSHTT | Kept as a 6-character string (as an integer, `"010000"` would lose its leading zeros); one boolean per event | – |
| Malformed lines | Dropped and counted | 0 |

**Minimum coverage rules:**
- **Temperature:** a month needs **≥ 20 valid days**, a year **≥ 300**.
- **Precipitation:** a station-year is used only if it has **≥ 300 reported days**. Without this rule many stations report only wet days (dry days flagged I), so their "average" is a wet-day average. India came out at 3,600 mm/yr (real ~1,100) and Nigeria at 4,200 (real ~1,150). We tested thresholds of 0/60/120/180/240/300; only 300 brought countries with known climates back to their normals (Portugal 843 mm vs ~850, UK 1,114 vs ~1,150, USA 853 vs ~750–850).

## 5. Results

### 5.1 Analysis 3.A – Temperature
- `temp_monthly.csv`: **393,835** station-months (≥ 20 valid days).
- `temp_yearly_trend.csv`: OLS slope of the yearly means for the **9,116 stations** with ≥ 300 valid days in all three years.

**Methodological note.** With three equally spaced years the OLS slope equals **(T₂₀₂₄ − T₂₀₂₂) / 2**: the middle year has no influence. Three points describe a **short-term tendency, not a climate trend**. One unusual year changes the sign, as France and Spain show below: 2022 was their record-hot year.

Country trends use only the complete stations (the same station set every year), daily values summed per country, and countries with ≥ 3 complete stations (137 countries).

| Largest warming | °C/yr | Largest cooling | °C/yr |
|---|---|---|---|
| Syria (3 stations) | +0.896 | Angola (4) | −0.510 |
| North Korea (27) | +0.847 | Antarctica (34) | −0.433 |
| Belarus (16) | +0.838 | Iceland (18) | −0.304 |
| Lithuania (10) | +0.810 | France (160) | −0.277 |
| Ukraine (4) | +0.796 | Uruguay (8) | −0.268 |
| North Macedonia (15) | +0.770 | New Zealand (49) | −0.229 |
| South Korea (61) | +0.754 | New Caledonia (4) | −0.216 |
| Canada (707) | +0.750 | Kyrgyzstan (9) | −0.181 |
| Latvia (25) | +0.719 | Turkmenistan (23) | −0.109 |
| Egypt (20) | +0.711 | Spain (78) | −0.109 |

Countries with few stations (Syria 3, Angola 4, Ukraine 4) are sensitive to a single station; raising the minimum to 10 stations removes them.

**Warmest year** (same 9,116 stations every year): **2024, 13.79 °C** (2023: 13.49 °C, 2022: 13.03 °C). This is consistent with 2024 being the warmest year on record globally. The absolute value is a mean over mostly Northern-Hemisphere land stations, not a global temperature.

**Top-10 daily maximum (one row per station) and glitch removal.** The first ranking contained impossible values, such as 56 °C in Maine and 54.4 °C on an Alaskan island. A fixed cutoff cannot separate these from real extremes (Agadir, Morocco reached ~50 °C on 11 Aug 2023). We therefore check **spatial consistency**:
- Every reading ≥ 45 °C must be confirmed by **another station within the same or a neighbouring 2° × 2° cell (~220 km) on the same date**, at ≥ (value − 5 °C).
- This is implemented with `flatMap` (9 neighbour keys), `join` on (date, cell) and `subtractByKey`.
- **630 of 20,764 readings (3%) were unconfirmed** and excluded, including all the glitches found by hand.

| # | Station | Country | Date | MAX °C |
|---|---|---|---|---|
| 1 | Abadan | Iran | 2022-08-05 | 53.0 |
| 2 | Basrah International | Iraq | 2022-08-04 | 52.6 |
| 3 | Abdaly | Kuwait | 2022-08-05 | 52.3 |
| 4 | Jahra | Kuwait | 2022-06-06 | 52.1 |
| 5 | Sulaibiya | Kuwait | 2022-08-07 | 52.1 |
| 6 | Basrah Airport | Iraq | 2023-08-24 | 52.0 |
| 7 | Aghajari | Iran | 2023-08-02 | 52.0 |
| 8 | Shahbaz AB | Pakistan | 2024-05-26 | 52.0 |
| 9 | Amarah | Iraq | 2022-08-05 | 51.8 |
| 10 | Sabriyah | Kuwait | 2022-08-05 | 51.6 |

Limitation: an isolated real extreme with no station within ~300 km would be rejected.

### 5.2 Analysis 3.B – Precipitation
`precip_seasonal.csv`: mean daily precipitation per (country, season), **560 rows (140 countries × 4 seasons)**, averaged **over reported days only** (§4).

| Wettest (≥ 3 stations, ≥ 1,000 days) | mm/day | ≈ mm/yr | Driest | mm/day |
|---|---|---|---|---|
| **Micronesia (5 stations)** | **13.02** | 4,754 | Azerbaijan* | 0.29 |
| Philippines (15) | 11.16 | 4,074 | Iraq | 0.46 |
| Marshall Islands (4) | 9.56 | 3,489 | Morocco | 0.58 |
| Malaysia (20) | 8.15 | 2,974 | Chile | 0.61 |
| Solomon Islands (4) | 7.76 | 2,831 | Tunisia | 0.62 |

- **Wettest country: Micronesia.** Pohnpei is among the wettest inhabited places on Earth.
- **Seasonal patterns are consistent:** Portugal has a dry summer (0.99 mm/day vs 4.06 in autumn), and Australia's wettest season is its (DJF) summer.
- \*Azerbaijan's remaining data is implausibly dry once the SYNOP artefacts are removed. We consider its precipitation reporting unreliable.

### 5.3 Analysis 3.C – Extreme events
Counts are **station-days** per (country, year), so countries with many stations, the US above all, dominate the raw counts. A per-station rate would be needed for cross-country comparison.

| Event | Definition | Total 2022–2024 |
|---|---|---|
| Heat day | MAX > 40 °C (glitches from §5.1 excluded) | 132,037 |
| High-wind day | GUST ≥ 34 kn (gale force 8) | 289,812 |
| Heavy-rain day | PRCP ≥ 50 mm | 49,133 |
| Thunder / snow / hail / tornado | FRSHTT flags | 549,215 / 791,264 / 13,362 / 752 |

All seven counts are computed in **one `reduceByKey`** with 7-element tuples (one shuffle instead of seven).

**Highest wind gust.** Two implausible gusts (106.1 kn at St George Island, Alaska; 103 kn at Rio Gallegos) had a gust/mean-wind ratio above 3, while real storms show 1.3–2. Gusts ≥ 75 kn are therefore kept only if they are ≤ 3 × the daily mean wind (146 rejected).
**Result: 107.2 kn = 198.5 km/h at Snyder Rocks, Antarctica, on 2022-09-29**, with a mean wind of 60.5 kn that day (ratio 1.8, a whole-day blizzard).

### 5.4 summary.txt
```
Warmest year (2022-2024, 9116 stations present all years): 2024 with mean 13.79 C
Wettest country (2022-2024, ...): MICRONESIA, FEDERATED STATES OF with 13.02 mm/day (4617 days, 5 stations)
Highest wind gust (2022-2024): 107.2 kn = 198.5 km/h at SNYDER ROCKS, AY (ANTARCTICA) on 2022-09-29
```

## 6. Validation
Results of `validation.py` (`output/validation_report.txt`):

1. **Plausible ranges.**
   - TEMP −81.3 … 43.3 °C, MIN −82.0 … 42.0 °C, MAX −80.6 … 56.0 °C. All are within −90 … 57 °C, so **no sentinel leaked through**.
   - The 56.0 °C MAX is one of the glitches handled in §5.1. The range check runs on the raw cleaned data.
   - PRCP max 503.7 mm/day (plausible for tropical cyclones); GUST max 107.2 kn.
   - **MIN ≤ TEMP ≤ MAX holds for all 11.9 M rows** (0.5 °C tolerance, 0 violations).
2. **Coverage.**
   - All dates are present (365/365/366).
   - **On 11 dates in 2024** (28–31 Mar, 1 May, 12 Aug, 18–21 Nov, 1 Dec) only **2,213–3,416 stations reported, against a median of ~11,000**. This is a gap in NOAA's archive.
   - Our minimum-day rules still hold: the most affected month, March, keeps ≥ 27 days.
3. **Hemisphere check.** Warmest season = Summer for Australia (23.2 °C), Argentina, South Africa, New Zealand and Chile (i.e. Dec–Feb), and for France, Canada and Japan (Jun–Aug). **8/8 correct.**
4. **Known stations vs 1991–2020 normals** _[cite the source: IPMA / Météo-France / MET Norway]_:

   | Station | 2022 | 2023 | 2024 | Normal |
   |---|---|---|---|---|
   | Lisbon | 17.31 | 17.42 | 17.29 | ~17.4 |
   | Paris Montsouris | 14.01 | 13.93 | 13.32 | ~12.5 |
   | Oslo Blindern | (< 300 days) | 6.97 | 7.71 | ~6.9 |

   Lisbon is within 0.1 °C. Paris is +1.5 °C in 2022, France's hottest year on record.
5. **Country mapping.**
   - 12,892 stations; 25 unmapped (17,007 rows).
   - Five random mappings (fixed seed) were checked by hand against `country-list.txt`: Esperance → Australia, Ha Tinh → Vietnam, King Cove → United States, Rotvaer → Norway, Tragen → Libya.
6. **Data-quality counters** are listed in §4.

## 7. Experiment E1 – Scalability
Analysis 3.A (including building the base) was run with 1, 2 and 4 cores on 2022, then with all cores on 2 and 3 years. Metrics come from the Spark REST API (the same values as the Stages tab).

| Run | Data | Master | Rows | build_base | 3.A | **Total** | Speed-up | Tasks | Shuffle R / W |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 2022 | local[1] | 3.98 M | 197.0 s | 109.0 s | **306.0 s** | 1.00× | 835 | 17.8 / 12.9 MB |
| 2 | 2022 | local[2] | 3.98 M | 120.3 s | 63.7 s | **184.0 s** | 1.66× | 835 | 17.8 / 12.9 MB |
| 3 | 2022 | local[4] | 3.98 M | 106.0 s | 64.5 s | **170.5 s** | 1.79× | 835 | 17.8 / 12.9 MB |
| 4 | 2022–23 | local[*] (4) | 8.01 M | 202.9 s | 112.9 s | **315.8 s** | – | 835 | 31.6 / 23.4 MB |
| 5 | 2022–24 | local[*] (4) | 11.93 M | 300.4 s | 162.1 s | **462.6 s** | – | 835 | 45.2 / 34.1 MB |

**[Figure E1-a]** Jobs tab, run 5. **[Figure E1-b]** Stages tab, run 1 vs run 3.

**Repeatability.** The experiment was run twice. Runs 1, 3, 4 and 5 agreed within 2%. Run 2 took 261 s the first time (the build stage's summed task time was 361 s instead of 226 s), so we attribute it to interference and report the second measurement.

**Interpretation.**
- **Strong scaling.**
  - **1 → 2 cores gives 1.66× (83% efficiency):** the CPU has 2 physical cores.
  - **2 → 4 threads adds only 8%:** the extra "cores" are hyper-threads sharing the same execution units.
  - What keeps the speed-up below the ideal:
    - **I/O on many small files:** ~12,300 files per year, each opened separately on one shared SSD.
    - **The PySpark process model:** each task uses a JVM thread *and* a Python worker, with pickling between them.
    - **Serial driver work (Amdahl's law):** `collect`, small result sorting, `coalesce(1)` writes, JVM/Python start-up.
    - **Fixed-cost small jobs and shuffles.**
- **Data scaling.** 2× the data takes 1.85× the time and 3× takes 2.71×: slightly sub-linear, because fixed costs are paid once.
- **Shuffle** grows linearly with the data but stays tiny (45 MB for 2.7 GB of input), because `reduceByKey` combines values on the map side.
- **Tasks:** the number is **constant (835)** because `coalesce(16)` fixes the number of partitions: more data means larger tasks, not more tasks. On a larger cluster `BASE_PARTITIONS` should be raised to 2–4 tasks per core.

## 8. Caching and DAG analysis

### 8.1 Persistence comparison
The full pipeline (all three analyses, validation skipped) was run on 2022 with and without `persist(MEMORY_AND_DISK)` (`main.py --no-persist`). Without persist the full three years would take an estimated two hours.

| | build_base | 3.A | 3.B | 3.C | **Total** |
|---|---|---|---|---|---|
| With persist | 105.3 s | 66.1 s | 16.7 s | 29.0 s | **219.0 s** |
| Without persist | 0.8 s (lazy) | 1,313.8 s | 389.9 s | 804.6 s | **2,509.2 s** |

- **11.5× faster with persist; identical outputs** (`diff -r`).
- **[Figure C-1] Storage tab:** `gsod_base`, 16/16 partitions cached, **119 MB in memory, 0 on disk** (356 MB for 3 years).
- Without persist, **every action re-executes the whole lineage from `textFile`**: re-reading 12,300 files, parsing, cleaning.
- The accumulators prove it. Every data-quality counter is **exactly 25× higher** without persist (e.g. `missing_MAX` 80,550 vs 3,222): the cleaning transformations ran 25 times. Accumulators updated inside transformations are re-applied on every recomputation. This is why `build_base` persists and counts once.
- `MEMORY_AND_DISK` was chosen over `cache()` (MEMORY_ONLY): if memory runs out, partitions spill to local disk instead of being recomputed from the CSV files.

### 8.2 DAG breakdown
**[Figure C-2]** DAG of job 21 (3.B `country_totals`, `collect` at `analysis_precip.py`):
```
Stage 65 (16 tasks)  gsod_base [cached] → filter → map(country, (mm,1)) → reduceByKey (map side)   ⇄ shuffle
Stage 66 (16 tasks)  gsod_base [cached] → filter → map(country, station) → distinct (map side)      ⇄ shuffle
Stage 67 (16 tasks)  distinct (reduce side) → map(country, 1) → reduceByKey (map side)             ⇄ shuffle
Stage 68 (16 tasks)  reduceByKey results joined (cogroup) → mapValues → collect
```
- **Narrow transformations** (`filter`, `map`, `mapValues`, `coalesce`): each output partition depends on one input partition. They are **pipelined inside one stage**, with one task applying them all record by record.
- **Wide transformations** (`reduceByKey`, `distinct`, `join`, `groupByKey`, `sortBy`, `subtractByKey`) need all records with the same key together. They **shuffle** and create a **stage boundary**.
- **Tasks per stage = partitions:**
  - **16** for stages reading the base (`coalesce(16)`), and for shuffles, which inherit the parent's partition count;
  - **32 or 48** for `join`/`subtractByKey` of 2–3 RDDs with different partitioners;
  - **1** for `coalesce(1)` output writing;
  - without `coalesce`, the first stage would have one task per file (~36,800).
- **Skipped stages** (grey) reuse shuffle files written by earlier jobs.
- `sortBy` launches an extra sampling job to compute range-partition boundaries.

## 9. Experiment E4 – Fault tolerance
**Setup.**
- Spark Standalone: 1 master (`spark://localhost:7077`) and **2 workers × 2 cores × 2 GB** on the same machine.
- `main.py` (all three analyses) on **2022–2023**, executors of 1 GB.
- First a normal run, then an identical run in which a monitor script polled the driver's REST API. Once the base was cached and a stage had running tasks, it ran **`kill -9` on worker 2**: 4 jobs had completed and stage 13 was running 5 tasks (`e4.sh`).

**Results.**
| | Normal run | Run with worker killed |
|---|---|---|
| Duration | 445.3 s | 573.5 s (+29%) |
| Executors | 2 alive | executor 0 **removed: "worker lost … disassociated"**; the Master marks worker 2 **DEAD** |
| Failed tasks | none | ExecutorLostFailure 2, FetchFailed 3, Resubmitted 4; 2 stage re-attempts |
| Outputs | reference | **all 6 files byte-identical** (`cmp` + MD5) |

**[Figure E4-a]** Executors tab (executor 0 dead). **[Figure E4-b]** Stages tab with failed tasks and the retried stage attempt. **[Figure E4-c]** Master UI showing the DEAD worker, or `output/e4/master_after_kill.json`.

**How Spark recovered: RDD lineage.**
- Killing the worker also killed its executor, which held running tasks, **half of the cached base partitions**, and **shuffle files**.
  - Running tasks failed with *ExecutorLostFailure* and were rescheduled on the surviving executor.
  - Tasks reading the lost shuffle files failed with *FetchFailed*. The DAG scheduler resubmitted the parent stage (a new **stage attempt**) to recompute **only the missing map outputs**.
  - Lost cached partitions were rebuilt from their **lineage** (`textFile → filter → parse → clean → enrich → project → coalesce`): Spark knows the deterministic chain of transformations behind every partition and replays it for the missing partitions only.
- No data had to be replicated in advance.
- Because all transformations are deterministic, and outputs are sorted and rounded, the recomputed results are **identical to the normal run**.
- Two caveats:
  - Accumulators may be over-counted after retries, so they are diagnostics, not results.
  - Lineage protects against executor/worker loss, not driver loss.

## 10. Bonus – DataFrames / Spark SQL vs RDD (Analysis 3.B)
3.B was re-implemented with DataFrames:
- **The same cleaning rules**, expressed only with built-in functions (`trim`, `when`, `substring`, `split`, `isin`, `between`).
- **The seasonal averages** use the DataFrame API.
- **The wettest-country query** is **Spark SQL** on a temporary view.

| Version (full data) | Time | Jobs | Tasks | Input read | Shuffle R/W |
|---|---|---|---|---|---|
| RDD (build_base + 3.B) | 351.2 s | 7 | 193 | 4.2 GB | 0.7 MB |
| DataFrame, no cache | 667.9 s | 26 | 24,650 | 11.1 GB | 137.5 MB |
| **DataFrame, cleaned data cached once** | **264.5 s** | 20 | 22,370 | 3.1 GB | 102.1 MB |

All three produce **identical** `precip_seasonal.csv` files and the same wettest country.

**Physical plan** (`explain(True)`, `output/bonus/explain_dfcache.txt`, **[Figure B-1]**), abridged:
```
HashAggregate(keys=[country, season], functions=[avg(prcp_mm), count(1)])
+- Exchange hashpartitioning(country, season, 200)
   +- HashAggregate(keys=[country, season], functions=[partial_avg(prcp_mm), partial_count(1)])
      +- SortMergeJoin [station, year], [station, year]          (station-years with >= 300 days)
         +- InMemoryTableScan ... InMemoryRelation (cached)
              +- BroadcastHashJoin [fips], [fips], LeftOuter    (AQE: was SortMergeJoin in the initial plan)
                 +- FileScan csv [STATION, DATE, LATITUDE, NAME, PRCP, PRCP_ATTRIBUTES]
```

**Why the cached DataFrame version is 25% faster:**
- **No Python per row.** The RDD version sends every row JVM → pickle → Python worker → `csv.reader`/`float`/dict → pickle → JVM. With built-in functions, the DataFrame version runs entirely in the JVM.
- **Catalyst:** *column pruning* (the CSV scan parses only **6 of 28 columns**) and filter push-down/combination.
- **Tungsten:** compact binary rows instead of Python objects, and *whole-stage code generation* (`*(n)` in the plan), which fuses operators into one compiled function.
- **Adaptive Query Execution** replaced the initial SortMergeJoin with the country list by a **BroadcastHashJoin** at runtime, the optimisation we coded by hand with `sc.broadcast` in the RDD version.
- `partial_avg` / `partial_count` is the same map-side combine as `reduceByKey` with (sum, count).

**Why the uncached DataFrame version is 2× slower:**
- Each query (seasonal aggregate, station-year subquery on both sides of the join, SQL query) **re-reads the CSV files**: 11.1 GB read for 2.7 GB of data.
- Catalyst optimises each query but does not reuse work between queries; caching is still the programmer's job.
- The DataFrame version also shuffles more:
  - the station-year filter is a SortMergeJoin, whereas the RDD version broadcasts a 15,000-element set;
  - a `broadcast()` hint would remove that shuffle;
  - the CSV source and the 200 default shuffle partitions produce many more tasks than our `coalesce(16)`.

## 11. Problems encountered and lessons learned
- **Small-files problem:** 12,000+ partitions per year made every action cost ~57 s; `coalesce(16)` brought it down to 2.6 s.
- **Accumulators counted three times** before persisting: they must be read after a single action on a persisted RDD.
- **Errors in lambdas surface only at the action, on the worker** (lazy evaluation): a missing import appeared as a `PythonException` at `collect()`. Modules used inside lambdas must be shipped with `--py-files`.
- **Hidden data issues found by inspecting raw values:** PRCP flags I/H (33% of rows), SYNOP code artefacts, wet-days-only reporting, sensor glitches in MAX and GUST. Each was fixed with a documented, testable rule rather than ad-hoc removal.
- **Experiment hygiene:** a test run during a timed run invalidated one E1 measurement and overwrote outputs. Since then, timed runs are strictly sequential, and only the full input writes to `output/`. Repeating E1 exposed an outlier.
- **Paths with spaces** break Spark's `sbin` scripts and `file://` URIs; we used symlinks.

## 12. Conclusion
_[2–4 sentences: main climate results, the most important cleaning findings, what the experiments showed about Spark (lineage-based fault tolerance, the value of persisting, the limits of local scaling, DataFrames vs Python RDDs).]_

## 13. Team contribution
_[Mandatory. For each member: which modules/functions they implemented, which experiments they ran, which report sections they wrote. Example layout:]_

| Member | Implementation | Experiments | Report |
|---|---|---|---|
| _[name 1]_ | _[e.g. pipeline.py, Analysis 3.A]_ | _[e.g. E1]_ | _[sections]_ |
| _[name 2]_ | _[e.g. Analysis 3.B, bonus]_ | _[e.g. bonus]_ | _[sections]_ |
| _[name 3]_ | _[e.g. Analysis 3.C, validation]_ | _[e.g. E4, caching]_ | _[sections]_ |

All members reviewed each other's code and rehearsed explaining every analysis for the oral defence.

---

## Appendix A – How to reproduce
Requirements: Spark 4.3.0 next to the project folder, Java 21, Python 3.10. Data: NOAA GSOD `<year>.tar.gz` from https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/ unpacked into `data/gsod/<year>/`, plus `data/country-list.txt`. `run.sh` wraps `spark-submit --master ${MASTER:-local[*]} --driver-memory 3g --py-files <all modules> <script>`.
```bash
./run.sh main.py "data/gsod/*/*.csv"        # the 6 outputs + validation report (~12 min)
./e1.sh                                     # E1
./e4.sh all                                 # E4
./run.sh main.py "data/gsod/2022/*.csv" --no-validation [--no-persist] --out=output/caching/<persist|nopersist>
./run.sh bonus_precip.py <rdd|df|dfcache> "data/gsod/*/*.csv"
./history.sh                                # History Server for the screenshots (http://localhost:18080)
```

## Appendix B – Screenshot checklist
| Figure | Application in the History Server | Tab |
|---|---|---|
| E1-a | `E1-R5_3y_localall` | Jobs |
| E1-b | `E1-R1_2022_local1`, `E1-R3_2022_local4` | Stages (tasks, input, shuffle) |
| C-1 | `gsod-main data/gsod/2022/*.csv --no-validation --out=output/caching/persist` | Storage |
| C-2 | same application, job 21 | Job details → DAG Visualization |
| E4-a / E4-b | `gsod-main … --out=output/e4/fault` | Executors / Stages |
| E4-c | live Master UI http://localhost:8080 | Workers (DEAD) |
| B-1 | `bonus-3B-dfcache` | SQL / DataFrame (query plan) |
