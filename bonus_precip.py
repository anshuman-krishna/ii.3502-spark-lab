"""
bonus: analysis 3.b with dataframes / spark sql, compared with the rdd version.
    ./run.sh bonus_precip.py df      "data/gsod/*/*.csv"   # dataframe + sql, nothing cached
    ./run.sh bonus_precip.py dfcache "data/gsod/*/*.csv"   # same, cleaned dataframe cached once
    ./run.sh bonus_precip.py rdd     "data/gsod/*/*.csv"   # rdd version (build_base + 3.b)
each run appends time + shuffle metrics to output/bonus/bonus_results.csv and writes
output/bonus/<mode>/precip_seasonal.csv. same cleaning rules as the rdd code, built-in functions only.
"""
import contextlib
import csv
import io
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F

import pipeline
from analysis_precip import (MIN_REPORTED_DAYS_YEAR, MIN_STATIONS_COUNTRY,
                             MIN_DAYS_COUNTRY, SEASON_ORDER)
from e1_scalability import spark_metrics

OUT = "output/bonus"                  # set by main(): output/dev/bonus for any input but the full data
RESULTS = f"{OUT}/bonus_results.csv"


def load_precip_df(spark, path):
    """csv -> dataframe (station, year, season, fips, prcp_mm, country) with prcp cleaned like pipeline.py.
    every column is read as a string, then trimmed and cast."""
    raw = (spark.read
                .option("header", True)          # skips the header of every file
                .option("mode", "DROPMALFORMED")
                .csv(path.split(",")))           # same comma-separated globs as the rdd version
    countries = spark.createDataFrame(list(pipeline.load_country_map().items()),
                                      ["fips", "country"])
    t = lambda c: F.trim(F.col(c))
    prcp_in = t("PRCP").cast("double")
    month = F.substring("DATE", 6, 2).cast("int")
    north = (F.when(month.isin(12, 1, 2), "Winter").when(month.isin(3, 4, 5), "Spring")
              .when(month.isin(6, 7, 8), "Summer").otherwise("Autumn"))
    flipped = (F.when(north == "Winter", "Summer").when(north == "Summer", "Winter")
                .when(north == "Spring", "Autumn").otherwise("Spring"))
    last_word = F.element_at(F.split(t("NAME"), r"\s+"), -1)
    prcp_ok = (prcp_in.isNotNull() & (prcp_in != pipeline.SENTINELS["PRCP"])
               & ~t("PRCP_ATTRIBUTES").isin(*pipeline.PRCP_UNREPORTED_FLAGS)
               & ~prcp_in.between(*pipeline.PRCP_SYNOP_ARTEFACT_IN))
    df = (raw.filter(t("LATITUDE") != "")
             .select(F.col("STATION").alias("station"),
                     F.substring("DATE", 1, 4).cast("int").alias("year"),
                     F.when(t("LATITUDE").cast("double") >= 0, north).otherwise(flipped)
                      .alias("season"),
                     F.when(last_word.rlike("^[A-Z]{2}$"), last_word).alias("fips"),
                     F.when(prcp_ok, prcp_in * 25.4).alias("prcp_mm")))
    # countries is tiny -> catalyst picks a broadcast hash join (like our broadcast dict)
    return df.join(countries, "fips", "left")


def seasonal_df(df):
    """dataframe api version of analysis_precip.seasonal_averages; also registers the "reported" view."""
    reported = df.filter(F.col("prcp_mm").isNotNull())
    good = (reported.groupBy("station", "year").count()
                    .filter(F.col("count") >= MIN_REPORTED_DAYS_YEAR)
                    .select("station", "year"))
    rep = reported.join(good, ["station", "year"]).filter(F.col("country").isNotNull())
    rep.createOrReplaceTempView("reported")
    seasonal = (rep.groupBy("country", "season")
                   .agg(F.avg("prcp_mm").alias("avg"), F.count("*").alias("n_days")))
    return rep, seasonal


# wettest country in spark sql, same thresholds as the rdd version
WETTEST_SQL = f"""
    SELECT country, AVG(prcp_mm) AS avg_mm, COUNT(*) AS n_days,
           COUNT(DISTINCT station) AS n_stations
    FROM reported
    GROUP BY country
    HAVING n_stations >= {MIN_STATIONS_COUNTRY} AND n_days >= {MIN_DAYS_COUNTRY}
    ORDER BY avg_mm DESC, country
    LIMIT 1"""


def write_csv(rows, folder):
    """write precip_seasonal.csv with plain python (the result is small)."""
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/precip_seasonal.csv", "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(("country_name", "season", "avg_daily_precip_mm", "n_days"))
        w.writerows(rows)


def run_df(spark, path, cache=False):
    """dataframe run. cache=False re-reads the csvs for every query; cache=True caches the cleaned rows once.
    saves the explain(True) plan to output/bonus/explain_<mode>.txt."""
    df = load_precip_df(spark, path)
    if cache:
        df = df.filter(F.col("prcp_mm").isNotNull()).cache()
        print(f"   cached rows with precipitation: {df.count()}")
    rep, seasonal = seasonal_df(df)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):     # explain() prints: capture it into a file
        seasonal.explain(True)
    os.makedirs(OUT, exist_ok=True)
    mode = "dfcache" if cache else "df"
    with open(f"{OUT}/explain_{mode}.txt", "w") as f:
        f.write(buf.getvalue())
    rows = sorted(((r["country"], r["season"], round(r["avg"], 3), r["n_days"])
                   for r in seasonal.collect()), key=lambda t: (t[0], SEASON_ORDER[t[1]]))
    write_csv(rows, f"{OUT}/{mode}")
    w = spark.sql(WETTEST_SQL).first()
    return (f"{len(rows)} rows; wettest (Spark SQL): {w['country']} {w['avg_mm']:.2f} mm/day "
            f"({w['n_days']} days, {w['n_stations']} stations)")


def run_rdd(spark, path):
    """rdd run: build_base + analysis_precip.run, output to output/bonus/rdd/."""
    import analysis_precip
    sc = spark.sparkContext
    base, _ = pipeline.build_base(sc, path)
    pipeline.OUTPUT_DIR = f"{OUT}/rdd"
    return analysis_precip.run(sc, base)[0]


def main():
    """run one mode (df, dfcache or rdd), time it, append the metrics row."""
    global OUT, RESULTS
    mode, path = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else pipeline.DEV_INPUT
    OUT = "output/bonus" if path == pipeline.FULL_INPUT else "output/dev/bonus"   # dev runs never touch the real results
    RESULTS = f"{OUT}/bonus_results.csv"
    spark = SparkSession.builder.appName(f"bonus-3B-{mode}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    t0 = time.time()
    if mode == "rdd":
        result = run_rdd(spark, path)
    else:
        result = run_df(spark, path, cache=(mode == "dfcache"))
    seconds = round(time.time() - t0, 1)
    row = {"mode": mode, "input": path, "seconds": seconds, **spark_metrics(spark.sparkContext)}
    os.makedirs(OUT, exist_ok=True)
    new = not os.path.exists(RESULTS)
    with open(RESULTS, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
    print(f"\nBONUS RESULT ({mode}): {result}\nBONUS METRICS: {row}")
    spark.stop()


if __name__ == "__main__":
    main()
