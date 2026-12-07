#!/usr/bin/env bash
# spark history server: replay finished runs from logs/spark-events/ (same tabs as the live ui)
#   ./history.sh         -> start, then open http://localhost:18080
#   ./history.sh stop    -> stop
# spark's sbin scripts break on paths with spaces, so they run through the symlink ~/spark-lab5
cd "$(dirname "$0")"
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
export SPARK_HOME="$HOME/spark-lab5"
export SPARK_LOG_DIR="$HOME/spark-lab5-run/logs" SPARK_PID_DIR="$HOME/spark-lab5-run/pids"
mkdir -p "$SPARK_LOG_DIR" "$SPARK_PID_DIR"
if [ "$1" = "stop" ]; then "$SPARK_HOME/sbin/stop-history-server.sh"; exit; fi
# the event-log folder path has spaces (spark does not decode %20), so read it through a symlink
ln -sfn "$PWD/logs/spark-events" "$HOME/spark-lab5-run/events"
LOGDIR="file://$HOME/spark-lab5-run/events"
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=$LOGDIR"
"$SPARK_HOME/sbin/start-history-server.sh"
echo "History Server: http://localhost:18080"
