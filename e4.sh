#!/usr/bin/env bash
# Experiment E4 - Fault tolerance on a Spark Standalone cluster (1 master + 2 workers).
#
#   ./e4.sh start                 start the cluster  (Master UI: http://localhost:8080)
#   ./e4.sh normal [input]        normal run         -> output/e4/normal/
#   ./e4.sh fault  [input]        run + kill -9 worker 2 during a running stage -> output/e4/fault/
#   ./e4.sh compare               prove the two outputs are byte-for-byte identical
#   ./e4.sh stop                  stop the cluster
#   ./e4.sh all [input]           all of the above (input default: 2022-2023)
#
# Machine: 2 physical cores / 4 threads, 8 GB -> each worker gets 2 cores and 2 GB,
# each executor 1 GB, the driver 2 GB.
# Spark's sbin scripts break on paths with spaces, so they run through the symlink
# ~/spark-lab5 (see history.sh). Event logs -> logs/spark-events (History Server).
cd "$(dirname "$0")"
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
export SPARK_HOME="$HOME/spark-lab5"
export SPARK_LOG_DIR="$HOME/spark-lab5-run/logs" SPARK_PID_DIR="$HOME/spark-lab5-run/pids"
export SPARK_WORKER_DIR="$HOME/spark-lab5-run/work"
export SPARK_MASTER_HOST=localhost
MASTER_URL="spark://localhost:7077"
INPUT_DEFAULT="data/gsod/2022/*.csv,data/gsod/2023/*.csv"
mkdir -p "$SPARK_LOG_DIR" "$SPARK_PID_DIR" "$SPARK_WORKER_DIR" logs/spark-events output/e4

start() {
  "$SPARK_HOME/sbin/start-master.sh"
  sleep 5
  SPARK_WORKER_INSTANCES=2 SPARK_WORKER_CORES=2 SPARK_WORKER_MEMORY=2g \
    "$SPARK_HOME/sbin/start-worker.sh" "$MASTER_URL"
  sleep 10
  curl -s http://localhost:8080/json/ | python3 -I -c 'import json,sys; m=json.load(sys.stdin)
print("Master", m["url"], "-", m["status"]); [print("  worker", w["id"], w["state"], w["cores"], "cores", w["memory"], "MB") for w in m["workers"]]'
}

stop() {
  SPARK_WORKER_INSTANCES=2 "$SPARK_HOME/sbin/stop-worker.sh"
  "$SPARK_HOME/sbin/stop-master.sh"
}

submit() {  # submit <out_dir> <input>
  MASTER="$MASTER_URL" ./run.sh --driver-memory 2g --executor-memory 1g \
    --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=logs/spark-events \
    main.py "$2" --no-validation "--out=$1"
}

killer() {
  # Wait until the base is cached and a later job has a stage with RUNNING tasks
  # (i.e. "while a stage is actively running"), then kill -9 worker 2.
  local pidfile="$SPARK_PID_DIR/spark-$USER-org.apache.spark.deploy.worker.Worker-2.pid"
  while :; do
    sleep 3
    state=$(curl -s http://localhost:4040/api/v1/applications 2>/dev/null | python3 -I -c '
import json,sys,urllib.request
try:
    app=json.load(sys.stdin)[0]["id"]
    api="http://localhost:4040/api/v1/applications/"+app
    jobs=json.load(urllib.request.urlopen(api+"/jobs"))
    done=sum(j["status"]=="SUCCEEDED" for j in jobs)
    active=[s for s in json.load(urllib.request.urlopen(api+"/stages?status=active")) if s["numActiveTasks"]>0]
    print(done, active[0]["stageId"] if active else -1, active[0]["numActiveTasks"] if active else 0)
except Exception: print("0 -1 0")')
    set -- $state
    if [ "$1" -ge 3 ] && [ "$2" -ge 0 ]; then
      echo "E4 KILL $(date +%H:%M:%S): $1 jobs done, stage $2 running $3 tasks -> kill -9 worker 2 (pid $(cat "$pidfile"))"
      curl -s http://localhost:8080/json/ > output/e4/master_before_kill.json
      kill -9 "$(cat "$pidfile")"
      sleep 20
      curl -s http://localhost:8080/json/ > output/e4/master_after_kill.json
      python3 -I -c 'import json; m=json.load(open("output/e4/master_after_kill.json"))
[print("  after kill: worker", w["id"], w["state"]) for w in m["workers"]]'
      return
    fi
  done
}

compare() {
  echo "Comparing output/e4/normal and output/e4/fault:"
  for f in output/e4/normal/*; do
    g="output/e4/fault/$(basename "$f")"
    if cmp -s "$f" "$g"; then r=IDENTICAL; else r=DIFFERENT; fi
    printf "  %-30s %s  md5 %s\n" "$(basename "$f")" "$r" "$(md5 -q "$f")"
  done
  diff -r output/e4/normal output/e4/fault > /dev/null && echo "E4 RESULT: all outputs 100% identical" \
    || echo "E4 RESULT: outputs DIFFER"
}

case "$1" in
  start) start ;;
  stop) stop ;;
  normal) submit output/e4/normal "${2:-$INPUT_DEFAULT}" ;;
  fault) killer & submit output/e4/fault "${2:-$INPUT_DEFAULT}"; wait ;;
  compare) compare ;;
  all)
    rm -rf output/e4/normal output/e4/fault
    start
    echo "=== normal run ($(date +%H:%M:%S))"; submit output/e4/normal "${2:-$INPUT_DEFAULT}" > logs/e4_normal.log 2>&1
    grep -E "TIMING_TOTAL|Traceback" logs/e4_normal.log
    echo "=== fault run ($(date +%H:%M:%S))"; killer & submit output/e4/fault "${2:-$INPUT_DEFAULT}" > logs/e4_fault.log 2>&1; wait
    grep -E "TIMING_TOTAL|Traceback" logs/e4_fault.log
    compare
    stop ;;
  *) sed -n 2,12p "$0" ;;
esac
