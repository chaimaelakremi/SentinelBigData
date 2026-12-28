"""Compte dans Bronze les événements d'un traceur."""
import json
import sys

from pyspark.sql import functions as F

from common.config import table
from common.session import get_spark

tag = sys.argv[1].lower()
spark = get_spark("tracer")      # avant toute fonction Spark : elles exigent une session
lignes = spark.table(table("bronze", "auth_events")).where("origin='kafka'").where(F.col("raw").contains(f"traceur-{tag}"))
r = lignes.agg(F.count("*"), F.countDistinct(F.get_json_object("raw", "$.event_id"))).first()
print(json.dumps({"lignes": r[0], "distincts": r[1]}))
