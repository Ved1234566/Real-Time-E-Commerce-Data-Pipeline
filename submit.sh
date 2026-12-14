
#!/usr/bin/env bash

# Usage:
# bash /opt/jobs/submit.sh PART-1.py [job args]

set -euo pipefail

JOB="$1"
shift

mkdir -p /tmp/spark-events /tmp/.ivy

exec /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 \
    --conf spark.jars.ivy=/tmp/.ivy \
    --conf spark.driver.host=spark-master \
    --driver-memory 512m \
    --conf spark.executor.memory=512m \
    --conf spark.cores.max=2 \
    --conf spark.eventLog.enabled=true \
    --conf spark.eventLog.dir=/tmp/spark-events \
    "/opt/jobs/${JOB}" "$@"
