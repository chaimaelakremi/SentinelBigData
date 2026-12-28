"""Accès aux tables Iceberg : schémas, état du pipeline, lecture incrémentale."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F

from .config import CATALOG, SOURCES, SUFFIX, table
from .parsing import UNIFIED
from .session import log

BRONZE_COLS = """bronze_id STRING, raw STRING, origin STRING, source_file STRING, kafka_topic STRING, kafka_partition INT,
  kafka_offset BIGINT, kafka_timestamp TIMESTAMP, ingested_at TIMESTAMP, batch_id STRING"""
PROPS = "'format-version'='2', 'write.parquet.compression-codec'='zstd', 'engine.hive.enabled'='true'"

GOLD = {
    "traffic_minute": ("minute TIMESTAMP, service STRING, events BIGINT, errors BIGINT, auth_failures BIGINT, bytes_out BIGINT, "
                       "latency_p50 DOUBLE, latency_p95 DOUBLE, latency_p99 DOUBLE", "days(minute)"),
    "traffic_hourly": ("hour TIMESTAMP, service STRING, events BIGINT, errors BIGINT, auth_failures BIGINT, bytes_out BIGINT, "
                       "latency_p50 DOUBLE, latency_p95 DOUBLE, latency_p99 DOUBLE", "days(hour)"),
    "activity_baseline": ("service STRING, dow INT, hour INT, metric STRING, median DOUBLE, mad DOUBLE, q75 DOUBLE, sigma DOUBLE, "
                          "minutes BIGINT, computed_at TIMESTAMP", None),
    "detections": ("alert_id STRING, window_start TIMESTAMP, rule STRING, key STRING, severity STRING, source STRING, "
                   "target STRING, service STRING, observed DOUBLE, threshold DOUBLE, expected DOUBLE, deviation DOUBLE, "
                   "events BIGINT, error_rate DOUBLE, first_event TIMESTAMP, last_event TIMESTAMP, day DATE", "day"),
    "source_risk_daily": ("day DATE, src_ip STRING, events BIGINT, failures BIGINT, accounts BIGINT, alert_windows BIGINT, "
                          "techniques STRING, threat_score INT, score DOUBLE", "day"),
    "account_risk_daily": ("day DATE, account STRING, role STRING, failures BIGINT, sources BIGINT, successes BIGINT, "
                           "score DOUBLE", "day"),
    "asset_exposure_daily": ("day DATE, asset_id STRING, service STRING, criticality INT, events BIGINT, hostile_events BIGINT, "
                             "hostile_sources BIGINT, score DOUBLE", "day"),
    "attack_summary": ("attack_key STRING, rule STRING, severity STRING, source STRING, target STRING, service STRING, "
                       "started_at TIMESTAMP, ended_at TIMESTAMP, duration_min INT, windows BIGINT, peak DOUBLE, "
                       "events BIGINT", None),
}


def create_tables(spark: SparkSession) -> None:
    for ns in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{ns}{SUFFIX}")
    for s in SOURCES:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table('bronze', s)} ({BRONZE_COLS}) USING iceberg "
                  f"PARTITIONED BY (days(ingested_at)) TBLPROPERTIES ({PROPS})")
    cols = ", ".join(f"{c} {t}" for c, t in UNIFIED.items() if c != "country")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table('silver', 'security_events')} (event_time TIMESTAMP, ingest_time TIMESTAMP,
        {cols}, criticality INT, account_role STRING, threat_category STRING, threat_score INT, origin STRING, bronze_id STRING,
        batch_id STRING) USING iceberg PARTITIONED BY (days(event_time)) TBLPROPERTIES ({PROPS})""")
    # Évolution de schéma réelle : la version 2 des événements d'authentification apporte le pays.
    # Seules les métadonnées changent ; les fichiers déjà écrits rendent null pour cette colonne.
    if "country" not in spark.table(table("silver", "security_events")).columns:
        spark.sql(f"ALTER TABLE {table('silver', 'security_events')} ADD COLUMN country STRING")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table('silver', 'quarantine')} (bronze_id STRING, source_type STRING, reason STRING,
        raw STRING, origin STRING, batch_id STRING, rejected_at TIMESTAMP) USING iceberg PARTITIONED BY (source_type)
        TBLPROPERTIES ({PROPS})""")
    for name, (cols, part) in GOLD.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table('gold', name)} ({cols}) USING iceberg "
                  + (f"PARTITIONED BY ({part}) " if part else "") + f"TBLPROPERTIES ({PROPS})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table('ops', 'pipeline_state')} (name STRING, value STRING, updated_at TIMESTAMP) "
              f"USING iceberg TBLPROPERTIES ({PROPS})")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table('ops', 'quality_results')} (run_at TIMESTAMP, batch_id STRING, layer STRING,
        rule STRING, dimension STRING, table_name STRING, observed DOUBLE, threshold STRING, passed BOOLEAN, critical BOOLEAN,
        detail STRING) USING iceberg TBLPROPERTIES ({PROPS})""")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table('ops', 'batch_runs')} (batch_id STRING, step STRING, finished_at TIMESTAMP, "
              f"seconds DOUBLE, metrics MAP<STRING, STRING>) USING iceberg TBLPROPERTIES ({PROPS})")


def get_state(spark: SparkSession, name: str) -> str | None:
    r = spark.table(table("ops", "pipeline_state")).where(F.col("name") == name).select("value").first()
    return r[0] if r else None


def set_state(spark: SparkSession, **values) -> None:
    rows = [(k, str(v)) for k, v in values.items()]
    spark.createDataFrame(rows, "name string, value string").createOrReplaceTempView("_state")
    spark.sql(f"""MERGE INTO {table('ops', 'pipeline_state')} t USING _state s ON t.name = s.name
        WHEN MATCHED THEN UPDATE SET value = s.value, updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (name, value, updated_at) VALUES (s.name, s.value, current_timestamp())""")


def record_run(spark: SparkSession, batch_id: str, step: str, seconds: float, metrics: dict) -> None:
    m = {k: str(v) for k, v in metrics.items()}
    spark.createDataFrame([(batch_id, step, seconds, m)], "batch_id string, step string, seconds double, metrics map<string,string>") \
        .withColumn("finished_at", F.current_timestamp()).select("batch_id", "step", "finished_at", "seconds", "metrics") \
        .writeTo(table("ops", "batch_runs")).append()
    log("etape_terminee", step=step, batch_id=batch_id, seconds=round(seconds, 1), **m)


def current_snapshot(spark: SparkSession, name: str) -> int | None:
    r = spark.sql(f"SELECT snapshot_id FROM {name}.refs WHERE name = 'main'").first()
    return r[0] if r else None


def read_increment(spark: SparkSession, name: str, since: str | None, until: int | None) -> DataFrame | None:
    """Lignes ajoutées après l'instantané `since`. Si celui-ci a expiré, relit tout : le MERGE reste idempotent."""
    if until is None or str(until) == since:
        return None
    if since:
        known = spark.sql(f"SELECT 1 FROM {name}.snapshots WHERE snapshot_id = {since}").first()
        if known:
            return (spark.read.format("iceberg").option("start-snapshot-id", since)
                    .option("end-snapshot-id", str(until)).load(name))
        log("instantane_expire_relecture_complete", table=name, since=since)
    return spark.read.format("iceberg").option("snapshot-id", str(until)).load(name)
