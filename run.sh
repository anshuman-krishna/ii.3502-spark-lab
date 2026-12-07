#!/usr/bin/env bash
# usage: ./run.sh <script.py> [args...]     e.g.  ./run.sh pipeline.py
# change cores with MASTER, e.g.  MASTER="local[1]" ./run.sh pipeline.py
cd "$(dirname "$0")"
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"   # spark 4 needs java 17+
export PYSPARK_PYTHON=python3.10                     # python 3.14 is too new
SPARK_HOME="../spark-4.3.0-bin-hadoop3"
# --py-files ships our modules to the workers, so code inside lambdas can import them
# (analysis_extremes.py uses a function from analysis_temp.py inside its lambdas)
exec "$SPARK_HOME/bin/spark-submit" --master "${MASTER:-local[*]}" --driver-memory 3g \
  --conf spark.log.level=WARN --py-files pipeline.py,analysis_temp.py,analysis_precip.py,analysis_extremes.py,validation.py,e1_scalability.py,bonus_precip.py "$@"
