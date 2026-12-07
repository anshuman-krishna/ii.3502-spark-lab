## ii.3502 lab 5: noaa gsod climate analysis with spark (pyspark, rdd api)

cleans the noaa global surface summary of the day (gsod) data for 2022-2024, converts it to metric units, adds country names, and computes temperature (3.a), precipitation (3.b) and extreme-event (3.c) statistics, with validation checks and the distributed execution study (e1 scalability, caching and dag, e4 fault tolerance, bonus dataframes vs rdd).

### requirements

- apache spark 4.3.0 (pre-built for hadoop 3), unpacked next to this folder as `../spark-4.3.0-bin-hadoop3`
- java 21 (17+ works), python 3.10
- data: `<year>.tar.gz` from https://www.ncei.noaa.gov/data/global-summary-of-the-day/archive/ unpacked into `data/gsod/<year>/`. `data/country-list.txt` is included.
- `run.sh` sets `JAVA_HOME` with the macos helper `/usr/libexec/java_home`. on linux or wsl, set `JAVA_HOME` yourself and call `spark-submit` with the same arguments as `run.sh`.

### run

```bash
./run.sh main.py "data/gsod/*/*.csv"          # all 6 outputs + validation report, written to output/
./run.sh main.py                              # dev subset (norway, portugal, sydney), written to output/dev/
./run.sh analysis_temp.py                     # one analysis alone (also analysis_precip.py, analysis_extremes.py)
./run.sh pipeline.py --step 3                 # demo of one pipeline step (2, 3, 4 or 5)
```

### experiments

```bash
./e1.sh                                       # e1 scalability: 5 timed runs -> output/e1/e1_results.csv
./run.sh main.py "data/gsod/2022/*.csv" --no-validation --out=output/caching/persist
./run.sh main.py "data/gsod/2022/*.csv" --no-validation --no-persist --out=output/caching/nopersist
./e4.sh all                                   # e4 fault tolerance on a 2-worker standalone cluster
./run.sh bonus_precip.py rdd|df|dfcache "data/gsod/*/*.csv"   # bonus: 3.b as rdd vs dataframe/sql
./history.sh                                  # history server for finished runs (http://localhost:18080)
python3 eventlog_summary.py e4                # text summary of event logs (needs the zstd command)
```

### files

| file | content |
|---|---|
| `pipeline.py` | shared pipeline: parse, clean, accumulators, enrich, project, `build_base`, `save_csv` |
| `analysis_temp.py`, `analysis_precip.py`, `analysis_extremes.py` | analyses 3.a, 3.b, 3.c |
| `validation.py` | validation checks (`output/validation_report.txt`) |
| `main.py` | the complete job (flags `--no-validation`, `--no-persist`, `--out=DIR`) |
| `e1_scalability.py`, `e1.sh`, `e4.sh`, `bonus_precip.py` | experiments |
| `eventlog_summary.py`, `history.sh`, `phase5.sh` | event logs, history server, the chain of long runs |
| `output/` | results of the full run, plus `e1/`, `e4/`, `caching/`, `bonus/` evidence |
