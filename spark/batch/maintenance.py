"""Maintenance Iceberg : compaction des petits fichiers du streaming, expiration des anciens instantanés."""
from __future__ import annotations

import datetime as dt
import sys
import time

from common.config import CATALOG, SOURCES, SUFFIX, table
from common.lake import record_run
from common.session import get_spark

KEEP_DAYS, KEEP_LAST = 7, 60     # assez d'historique pour le Time Travel de la démonstration


def files(spark, name: str) -> int:
    return spark.sql(f"SELECT count(*) FROM {name}.files").first()[0]


def main(batch_id: str) -> None:
    spark, t0, metrics = get_spark("batch-maintenance"), time.time(), {}
    limit = (dt.datetime.utcnow() - dt.timedelta(days=KEEP_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    for layer, name in [("bronze", s) for s in SOURCES] + [("silver", "security_events"), ("ops", "quality_results"), ("ops", "batch_runs")]:
        full, short = table(layer, name), f"{layer}{SUFFIX}.{name}"
        before = files(spark, full)
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{short}', options => map('min-input-files','5'))")
        spark.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{short}', older_than => TIMESTAMP '{limit}', retain_last => {KEEP_LAST})")
        metrics[name] = f"{before} -> {files(spark, full)} fichiers"
    record_run(spark, batch_id, "maintenance", time.time() - t0, metrics)


if __name__ == "__main__":
    main(sys.argv[1])
