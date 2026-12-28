from __future__ import annotations

import json
import os
import sys
import time

from pyspark.sql import SparkSession


def get_spark(app: str, **conf: str) -> SparkSession:
    b = SparkSession.builder.appName(app)
    for k, v in conf.items():
        b = b.config(k.replace("__", "."), v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def log(event: str, **fields) -> None:
    """Journal structuré : une ligne JSON par événement, exploitable par un outil."""
    print(json.dumps({"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "event": event, **fields},
                     default=str, ensure_ascii=False), file=sys.stdout, flush=True)


def write_evidence(path: str, data) -> None:
    """Écrit une preuve et la rend à l'utilisateur de l'hôte (le conteneur tourne en root)."""
    from .config import APP
    p = APP / "evidence" / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(data if isinstance(data, str) else json.dumps(data, indent=2, default=str, ensure_ascii=False))
    uid, gid = int(os.environ.get("HOST_UID", 0)), int(os.environ.get("HOST_GID", 0))
    for q in (p, p.parent):
        try:
            os.chown(q, uid, gid)
        except PermissionError:
            pass
