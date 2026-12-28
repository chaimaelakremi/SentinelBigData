"""Compte dans Bronze les événements d'un traceur."""
import json
import sys

from pyspark.sql import functions as F

from common.config import table
from common.session import get_spark

tag = sys.argv[1].lower()
i = F.get_json_object("raw", "$.event_id")
r = get_spark("tracer").table(table("bronze", "auth_events")).where("origin='kafka'").where(F.col("raw").contains(f"traceur-{tag}")).agg(F.count("*"), F.countDistinct(i)).first()
print(json.dumps({"lignes": r[0], "distincts": r[1]}))
