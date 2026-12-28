"""Exécute les contrôles d'une couche, historise les résultats, bloque la suite si une règle critique échoue."""
from __future__ import annotations

import datetime as dt
import operator
import os
import re
import sys

import yaml

from common.config import APP, CATALOG, SUFFIX, table
from common.lake import create_tables, get_state
from common.session import get_spark, log

OPS = {"==": operator.eq, "<=": operator.le, ">=": operator.ge, "<": operator.lt, ">": operator.gt}


def check(value: float | None, threshold: str) -> bool:
    op, limit = re.fullmatch(r"\s*(==|<=|>=|<|>)\s*(\S+)\s*", threshold).groups()
    return value is not None and OPS[op](float(value), float(limit))


def run(spark, layer: str, batch_id: str, rules: dict | None = None) -> list[dict]:
    rules = rules or yaml.safe_load((APP / os.environ.get("QUALITY_RULES", "spark/quality/rules.yml")).read_text())
    names = {n: f"{CATALOG}.{n}{SUFFIX}" for n in ("bronze", "silver", "gold")}
    names["covered_until"] = (get_state(spark, "covered_until") or "1970-01-01").replace("T", " ")
    now, out = dt.datetime.utcnow(), []
    for r in rules[layer]:
        value = spark.sql(r["sql"].format(**names)).first()[0]
        value = None if value is None else float(value)
        out.append(dict(run_at=now, batch_id=batch_id, layer=layer, rule=r["nom"], dimension=r["dimension"],
                        table_name=r["table"], observed=value, threshold=r["seuil"], passed=check(value, r["seuil"]),
                        critical=r["critique"], detail=""))
    return out


def save_results(spark, results: list[dict]) -> None:
    schema = spark.table(table("ops", "quality_results")).schema
    spark.createDataFrame([tuple(r[f.name] for f in schema) for r in results], schema).coalesce(1) \
        .writeTo(table("ops", "quality_results")).append()
    try:   # Copie pour le tableau de bord ; son absence ne doit pas bloquer le batch.
        from common.cassandra_io import connect
        s = connect()
        for r in results:
            s.execute("INSERT INTO quality_by_layer (layer, run_at, rule, dimension, table_name, observed, threshold, passed, "
                      "critical, detail) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                      tuple(r[k] for k in ("layer", "run_at", "rule", "dimension", "table_name", "observed", "threshold",
                                           "passed", "critical", "detail")))
        s.cluster.shutdown()
    except Exception as e:  # noqa: BLE001
        log("qualite_non_publiee", erreur=str(e)[:200])


def main(batch_id: str, layer: str) -> int:
    spark = get_spark(f"quality-{layer}")
    create_tables(spark)
    results = run(spark, layer, batch_id)
    save_results(spark, results)
    for r in results:
        log("controle", couche=layer, regle=r["rule"], observe=r["observed"], seuil=r["threshold"], ok=r["passed"], critique=r["critical"])
    blocking = [r["rule"] for r in results if r["critical"] and not r["passed"]]
    if blocking:
        log("promotion_bloquee", couche=layer, regles=blocking)
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
