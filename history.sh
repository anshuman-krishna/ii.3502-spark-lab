#!/usr/bin/env bash
# Spark History Server: replay FINISHED runs (E1, caching, E4...) from their event
# logs in logs/spark-events/, with the same Jobs / Stages / DAG / Storage tabs as
# the live UI. Use it to take the report screenshots at your own pace.
#   ./history.sh         -> start, then open http://localhost:18080
#   ./history.sh stop    -> stop
#
# Spark's sbin/*.sh scripts break on paths with spaces ("ambiguous redirect"),
# and ours has "DISTRIBUTED ARCH & PROGRAMMING ISEP". So they are run through the
# symlink ~/spark-lab5 (no spaces), with their logs/pids in ~/spark-lab5-run.
cd "$(dirname "$0")"
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
export SPARK_HOME="$HOME/spark-lab5"
export SPARK_LOG_DIR="$HOME/spark-lab5-run/logs" SPARK_PID_DIR="$HOME/spark-lab5-run/pids"
mkdir -p "$SPARK_LOG_DIR" "$SPARK_PID_DIR"
if [ "$1" = "stop" ]; then "$SPARK_HOME/sbin/stop-history-server.sh"; exit; fi
# The event-log folder is inside the project (path with spaces, and Spark does not
# decode %20), so the History Server reads it through a second symlink.
ln -sfn "$PWD/logs/spark-events" "$HOME/spark-lab5-run/events"
LOGDIR="file://$HOME/spark-lab5-run/events"
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=$LOGDIR"
"$SPARK_HOME/sbin/start-history-server.sh"
echo "History Server: http://localhost:18080"
