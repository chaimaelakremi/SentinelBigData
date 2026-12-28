#!/bin/bash
# Lance un job de streaming en mode client sur le cluster Spark.
set -euo pipefail
JOB=$1
case $JOB in
  bronze) CORES=2; MEM=1200m; PART=2 ;;
  speed)  CORES=${SPEED_CORES:-4}; MEM=1500m; PART=${SPEED_PARTITIONS:-2} ;;
  *) echo "job inconnu : $JOB" >&2; exit 2 ;;
esac
exec spark-submit --master spark://spark-master:7077 --name "stream-$JOB" \
  --total-executor-cores $CORES --executor-cores $CORES --executor-memory $MEM --driver-memory 900m \
  --conf spark.driver.host="$(hostname)" --conf spark.sql.shuffle.partitions=$PART \
  --conf spark.sql.streaming.minBatchesToRetain=20 --conf spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider --conf spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true --conf spark.sql.streaming.metricsEnabled=true \
  --conf spark.sql.adaptive.enabled=false --conf spark.scheduler.mode=FAIR \
  /app/spark/streaming/$JOB.py
