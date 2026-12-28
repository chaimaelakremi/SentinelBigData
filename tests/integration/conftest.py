"""Spark local et espaces Iceberg isolés (suffixe _test) dans un entrepôt temporaire : aucune donnée réelle touchée."""
import os
import tempfile

os.environ["SENTINEL_SUFFIX"] = "_test"
# Trois suites tournent en même temps dans la passerelle : chaque JVM doit rester petite.
os.environ["PYSPARK_SUBMIT_ARGS"] = "--driver-memory 700m pyspark-shell"
os.environ["SENTINEL_RAW"] = tempfile.mkdtemp()

import pytest  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    wh = tempfile.mkdtemp()
    s = (SparkSession.builder.master("local[4]").appName("tests").config("spark.sql.shuffle.partitions", 4).config("spark.ui.enabled", "false")
         .config("spark.sql.catalog.lake.type", "hadoop").config("spark.sql.catalog.lake.warehouse", f"file://{wh}")
         .config("spark.sql.catalog.lake.uri", "").config("spark.sql.adaptive.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
