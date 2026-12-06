#!/usr/bin/env bash
# Experiment E1: the plan's 5 runs, one after the other (never in parallel,
# so they don't compete for the 4 cores). Close other apps while it runs.
#   ./e1.sh            -> appends 5 rows to output/e1/e1_results.csv (~30-40 min)
# Each run also writes a Spark event log to logs/spark-events/, so it can be
# replayed later in the History Server for screenshots (see STUDY_NOTES.md).
cd "$(dirname "$0")"
mkdir -p logs/spark-events output/e1
# Relative path on purpose: the project path contains spaces, which a file:// URI rejects.
EVENTS="--conf spark.eventLog.enabled=true --conf spark.eventLog.dir=logs/spark-events"

run() {  # run <label> <master> <input>
  echo "=== $1  master=$2  input=$3  ($(date +%H:%M:%S))"
  MASTER="$2" ./run.sh $EVENTS e1_scalability.py "$1" "$3" > "logs/e1_$1.log" 2>&1
  grep "E1 RESULT" "logs/e1_$1.log" || { echo "   FAILED - see logs/e1_$1.log"; tail -5 "logs/e1_$1.log"; }
}

run R1_2022_local1  "local[1]" "data/gsod/2022/*.csv"
run R2_2022_local2  "local[2]" "data/gsod/2022/*.csv"
run R3_2022_local4  "local[4]" "data/gsod/2022/*.csv"
run R4_2y_localall  "local[*]" "data/gsod/2022/*.csv,data/gsod/2023/*.csv"
run R5_3y_localall  "local[*]" "data/gsod/*/*.csv"
echo "=== done ($(date +%H:%M:%S))"; cat output/e1/e1_results.csv
