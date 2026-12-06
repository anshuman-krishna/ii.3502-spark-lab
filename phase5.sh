#!/usr/bin/env bash
# Phase 5 chain: all long runs ONE AFTER THE OTHER (never in parallel: the timings
# would be distorted). Keep the Mac idle. Progress: logs/phase5.log
cd "$(dirname "$0")"
EV="--conf spark.eventLog.enabled=true --conf spark.eventLog.dir=logs/spark-events"
BLOCKS="--conf spark.eventLog.logBlockUpdates.enabled=true"   # Storage tab in the History Server
step() { echo "=== $1 ($(date +%H:%M:%S))"; }

step "1/7 full main.py with persist (regenerates output/ + validation_report.txt)"
./run.sh $EV $BLOCKS main.py "data/gsod/*/*.csv" > logs/full_main.log 2>&1
grep -E "TIMING_TOTAL|Traceback" logs/full_main.log

step "2/7 bonus: 3.B as RDD (full data)"
./run.sh $EV bonus_precip.py rdd "data/gsod/*/*.csv" > logs/bonus_rdd.log 2>&1
grep -E "BONUS METRICS|Traceback" logs/bonus_rdd.log
step "3/7 bonus: 3.B as DataFrame / SQL (full data)"
./run.sh $EV bonus_precip.py df "data/gsod/*/*.csv" > logs/bonus_df.log 2>&1
grep -E "BONUS METRICS|Traceback" logs/bonus_df.log

step "4/7 E4 fault tolerance (2022-2023, standalone 1 master + 2 workers)"
./e4.sh all > logs/e4_all.log 2>&1
grep -E "KILL|after kill|TIMING|IDENTICAL|DIFFERENT|E4 RESULT|Traceback" logs/e4_all.log

step "5/7 caching: 2022 WITH persist"
./run.sh $EV $BLOCKS main.py "data/gsod/2022/*.csv" --no-validation --out=output/caching/persist > logs/caching_persist.log 2>&1
grep -E "TIMING_TOTAL|Traceback" logs/caching_persist.log
step "6/7 caching: 2022 WITHOUT persist (slow: every action re-reads the CSVs)"
./run.sh $EV main.py "data/gsod/2022/*.csv" --no-validation --no-persist --out=output/caching/nopersist > logs/caching_nopersist.log 2>&1
grep -E "TIMING_TOTAL|Traceback" logs/caching_nopersist.log
diff -r output/caching/persist output/caching/nopersist > /dev/null \
  && echo "caching: outputs identical with and without persist" || echo "caching: outputs DIFFER"
step "7/7 E1 again (the first run's event logs were deleted by mistake; also shows repeatability)"
./e1.sh > logs/e1_all.log 2>&1
grep -c "E1 RESULT" logs/e1_all.log
step "done"
