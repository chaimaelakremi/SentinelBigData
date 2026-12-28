"""Kafka -> Bronze Iceberg, en continu.

Exactly-once : le checkpoint fige la plage d'offsets du micro-lot et Iceberg enregistre son numéro dans le même
commit atomique. Un micro-lot rejoué après une panne est reconnu et ignoré.
La file dead-letter est au moins une fois : un message illisible peut y apparaître deux fois après une reprise.
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F

from common.config import HDFS_CHECKPOINTS, KAFKA, SOURCES, SUFFIX, TOPIC_PREFIX, TOPICS, table
from common.lake import create_tables
from common.session import get_spark, log
from streaming.health import HealthReporter

TRIGGER = os.environ.get("BRONZE_TRIGGER", "15 seconds")


def readable():
    return F.get_json_object("raw", "$.event_id").isNotNull() & F.get_json_object("raw", "$.event_time").isNotNull()


def main() -> None:
    spark = get_spark("stream-bronze")
    create_tables(spark)
    queries = []
    for source in SOURCES:
        src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
               .option("subscribe", TOPIC_PREFIX + TOPICS[source]).option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", 200000).load()
               .withColumn("raw", F.col("value").cast("string")))
        good = src.where(readable()).select(
            F.concat_ws("-", "topic", "partition", "offset").alias("bronze_id"), "raw", F.lit("kafka").alias("origin"),
            F.lit(None).cast("string").alias("source_file"), F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"), F.current_timestamp().alias("ingested_at"),
            F.lit("stream").alias("batch_id"))
        queries.append(good.writeStream.queryName(f"bronze_{source}").format("iceberg").outputMode("append")
                       .trigger(processingTime=TRIGGER).option("fanout-enabled", "true")
                       .option("checkpointLocation", f"{HDFS_CHECKPOINTS}{SUFFIX}/bronze_{source}")
                       .toTable(table("bronze", source)))
    dead = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", ",".join(TOPIC_PREFIX + t for t in TOPICS.values())).option("startingOffsets", "earliest")
            .load().withColumn("raw", F.col("value").cast("string")).where(~F.coalesce(readable(), F.lit(False))))
    dead = dead.select("key", F.to_json(F.struct(F.col("topic"), F.col("partition"), F.col("offset"), F.lit("illisible").alias("motif"),
                                                 F.col("raw"))).alias("value"))
    queries.append(dead.writeStream.queryName("dead_letter").format("kafka").option("kafka.bootstrap.servers", KAFKA)
                   .option("topic", TOPIC_PREFIX + "dead-letter").trigger(processingTime=TRIGGER)
                   .option("checkpointLocation", f"{HDFS_CHECKPOINTS}{SUFFIX}/dead_letter").start())
    log("streaming_demarre", requetes=[q.name for q in queries])
    HealthReporter(queries).start()
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
