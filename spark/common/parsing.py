"""Du brut au modèle unifié. Ces fonctions servent au batch et au streaming : une seule définition des champs."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F, types as T

WEB_RE = (r'^(\S+) - (\S+) \[([^\]]*)\] "(\S+) (\S+) HTTP/1\.1" (\d{3}) (\d+) "([^"]*)" "([^"]*)" '
          r'host=(\S+) asset=(\S+) latency_ms=(\S+) req_id=(\S+) ingest=(\S+) v=(\d+)$')
_WEB = {"src_ip": 1, "account": 2, "time_text": 3, "action": 4, "target": 5, "status_code": 6, "bytes": 7,
        "user_agent": 9, "service": 10, "asset_id": 11, "latency_ms": 12, "event_id": 13, "ingest_text": 14,
        "schema_version": 15}
_FLOW = ["event_id", "time_text", "ingest_text", "src_ip", "src_port", "dst_ip", "dst_port", "protocol", "bytes",
         "packets", "duration_ms", "outcome", "schema_version"]

JSON_SCHEMA = T.StructType([T.StructField(n, T.StringType()) for n in (
    "event_id", "event_time", "ingest_time", "source_type", "schema_version", "service", "asset_id", "src_ip",
    "account", "method", "path", "status", "bytes", "latency_ms", "user_agent", "result", "auth_method", "country",
    "src_port", "dst_ip", "dst_port", "protocol", "packets", "duration_ms", "state")])

# Colonnes du modèle unifié security_events, avec leur type.
UNIFIED = {
    "event_id": "string", "source_type": "string", "schema_version": "int", "service": "string", "asset_id": "string",
    "src_ip": "string", "src_port": "int", "dst_ip": "string", "dst_port": "int", "protocol": "string",
    "account": "string", "action": "string", "target": "string", "status_code": "int", "outcome": "string",
    "bytes": "bigint", "packets": "bigint", "latency_ms": "double", "duration_ms": "bigint", "user_agent": "string",
    "country": "string",
}
# Colonnes de provenance conservées telles quelles.
CARRIED = ("bronze_id", "raw", "origin", "batch_id")
ISO_RE = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"


def _blank_to_null(c: Column) -> Column:
    return F.when(F.trim(c).isin("", "-"), None).otherwise(c)


def _iso_ts(c: Column) -> Column:
    return F.when(c.rlike(ISO_RE), F.to_timestamp(c))


def _finish(df: DataFrame) -> DataFrame:
    """Ajoute les colonnes absentes, normalise la casse et type. `_ok` indique une ligne bien formée."""
    for c in UNIFIED:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    web, flow = F.col("source_type") == "web_access", F.col("source_type") == "network_flows"
    code = F.col("status_code").cast("int")
    df = (df.withColumn("action", F.when(web, F.upper("action")).otherwise(F.lower("action")))
          .withColumn("protocol", F.upper("protocol")).withColumn("service", F.lower("service"))
          .withColumn("outcome", F.when(web, F.when(code >= 400, "failure").when(code.isNotNull(), "success"))
                      .when(flow, F.upper("outcome")).otherwise(F.lower("outcome"))))
    return df.select("_ok", "event_time", "ingest_time",
                     *[_blank_to_null(F.col(c)).cast(t).alias(c) for c, t in UNIFIED.items()],
                     *[c for c in CARRIED if c in df.columns])


def parse_file_lines(df: DataFrame, source: str) -> DataFrame:
    """Lignes des fichiers historiques (colonne `raw`)."""
    if source == "web_access":
        out = df.withColumn("_ok", F.col("raw").rlike(WEB_RE))
        for name, g in _WEB.items():
            out = out.withColumn(name, F.regexp_extract("raw", WEB_RE, g))
        # try : une date comme 32/Foo/2026 doit donner null, pas une erreur.
        web_ts = F.when(F.col("time_text").rlike(r"^\d{2}/[A-Z][a-z]{2}/\d{4}:\d{2}:\d{2}:\d{2} \+0000$"),
                        F.to_timestamp("time_text", "dd/MMM/yyyy:HH:mm:ss Z"))
        out = out.withColumn("event_time", web_ts)
    elif source == "network_flows":
        parts = F.split("raw", ",", -1)
        out = df.withColumn("_p", parts).withColumn("_ok", F.size("_p") == len(_FLOW))
        for i, name in enumerate(_FLOW):
            out = out.withColumn(name, F.col("_p")[i])
        out = out.withColumn("action", F.lit("flow")).withColumn("event_time", _iso_ts(F.col("time_text")))
    else:
        return parse_json(df, source)
    return _finish(out.withColumn("ingest_time", _iso_ts(F.col("ingest_text"))).withColumn("source_type", F.lit(source)))


def parse_json(df: DataFrame, source: str | None = None) -> DataFrame:
    """Messages Kafka des trois sources, et fichiers JSON Lines d'authentification.

    `source` ne sert qu'à étiqueter une ligne illisible, dont le type ne peut pas être lu.
    """
    keep = [c for c in CARRIED if c in df.columns]
    out = df.withColumn("j", F.from_json("raw", JSON_SCHEMA)).select(*keep, "j.*")
    st = F.col("source_type")
    web, auth = st == "web_access", st == "auth_events"
    out = (out.withColumn("_ok", F.col("event_id").isNotNull() & st.isNotNull())
           .withColumn("event_time", _iso_ts(F.col("event_time"))).withColumn("ingest_time", _iso_ts(F.col("ingest_time")))
           .withColumn("action", F.when(web, F.col("method")).when(auth, "login").otherwise("flow"))
           .withColumn("target", F.when(web, F.col("path")).when(auth, F.col("auth_method")))
           .withColumn("status_code", F.col("status"))
           .withColumn("outcome", F.when(auth, F.col("result")).otherwise(F.col("state"))))
    if source:
        out = out.withColumn("source_type", F.coalesce(st, F.lit(source)))
    return _finish(out)


def reject_reason() -> Column:
    """Motif de quarantaine, ou null si la ligne est acceptée. L'ordre fixe le motif retenu."""
    return (F.when(~F.coalesce(F.col("_ok"), F.lit(False)), "malformee")
            .when(F.col("event_time").isNull(), "horodatage_invalide")
            .when(F.col("ingest_time").isNull(), "horodatage_invalide")
            # Un événement daté de plus d'une heure après sa réception trahit une horloge fausse.
            .when(F.col("event_time") > F.col("ingest_time") + F.expr("INTERVAL 1 HOUR"), "horodatage_invalide")
            .when(F.col("event_id").isNull() | F.col("src_ip").isNull(), "champ_manquant")
            .when(~F.col("src_ip").rlike(r"^\d{1,3}(\.\d{1,3}){3}$"), "adresse_invalide")
            .when((F.col("source_type") == "web_access") & F.col("status_code").isNull(), "champ_manquant")
            .when((F.col("source_type") == "auth_events") & ~F.col("outcome").isin("success", "failure"),
                  "valeur_hors_domaine"))


def add_flow_service(df: DataFrame, assets: DataFrame) -> DataFrame:
    """Rattache un flux réseau à un serveur : la destination si elle est interne, sinon la source."""
    a = F.broadcast(assets.select(F.col("ip").alias("_dip"), F.col("asset_id").alias("_da"), F.col("service").alias("_ds")))
    b = F.broadcast(assets.select(F.col("ip").alias("_sip"), F.col("asset_id").alias("_sa"), F.col("service").alias("_ss")))
    return (df.join(a, df.dst_ip == a._dip, "left").join(b, df.src_ip == b._sip, "left")
            .withColumn("asset_id", F.coalesce("asset_id", "_da", "_sa"))
            .withColumn("service", F.coalesce("service", "_ds", "_ss"))
            .drop("_dip", "_da", "_ds", "_sip", "_sa", "_ss"))
