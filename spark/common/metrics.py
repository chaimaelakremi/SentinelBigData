"""Agrégats et détection, partagés par le batch et le streaming.

C'est le point faible classique de l'architecture Lambda : deux couches qui calculent la même chose avec deux codes.
Ici une seule définition est appliquée par les deux moteurs.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F

INJECTION_RE = r"(?i)(%27|union%20select|\.\./|%3cscript|or%201%3d1)"


def is_error() -> Column:
    return ((F.col("source_type") == "web_access") & (F.col("status_code") >= 400)
            | (F.col("source_type") == "auth_events") & (F.col("outcome") == "failure")
            | (F.col("source_type") == "network_flows") & F.col("outcome").isin("REJ", "S0"))


def is_auth_failure() -> Column:
    return (F.col("source_type") == "auth_events") & (F.col("outcome") == "failure")


def is_outbound() -> Column:
    """Flux initié par un serveur interne vers une adresse externe."""
    return ((F.col("source_type") == "network_flows") & F.col("src_ip").startswith("10.20.")
            & ~F.col("dst_ip").startswith("10."))


def traffic_aggs() -> list[Column]:
    lat = F.when(F.col("source_type") == "web_access", F.col("latency_ms"))
    pct = F.percentile_approx(lat, [0.5, 0.95, 0.99], 1000)
    one = lambda c: F.sum(F.when(c, 1).otherwise(0)).cast("bigint")  # noqa: E731
    return [F.count(F.lit(1)).alias("events"), one(is_error()).alias("errors"),
            one(is_auth_failure()).alias("auth_failures"),
            F.sum(F.when(is_outbound(), F.col("bytes")).otherwise(0)).cast("bigint").alias("bytes_out"),
            pct.alias("_p")]


def spread_percentiles(df: DataFrame) -> DataFrame:
    return (df.withColumn("latency_p50", F.col("_p")[0]).withColumn("latency_p95", F.col("_p")[1])
            .withColumn("latency_p99", F.col("_p")[2]).drop("_p"))


def signals(df: DataFrame) -> DataFrame:
    """Transforme chaque événement en zéro à plusieurs signaux (règle, clé, valeurs).

    Une seule agrégation à état suffit alors pour toutes les règles, au lieu d'une requête par règle.
    """
    t, null = F.col("source_type"), F.lit(None).cast("string")

    def sig(cond, rule, key, value, d1=null, d2=null, flag=F.lit(0), target=null):
        return F.when(cond, F.struct(F.lit(rule).alias("rule"), key.alias("key"), value.cast("double").alias("value"),
                                     d1.alias("d1"), d2.alias("d2"), flag.cast("int").alias("flag"),
                                     target.alias("target")))

    web4 = (t == "web_access") & F.col("status_code").between(400, 499)
    inj = (t == "web_access") & F.col("target").rlike(INJECTION_RE)
    refused = (t == "network_flows") & F.col("outcome").isin("REJ", "S0")
    one = F.lit(1.0)
    arr = F.array(
        sig(is_auth_failure(), "force_brute", F.concat_ws("|", "src_ip", "account"), one, target=F.col("account")),
        sig(is_auth_failure(), "credential_stuffing", F.col("service"), one, F.col("account"), F.col("src_ip"),
            target=F.col("service")),
        sig(refused, "scan_ports", F.col("src_ip"), one, F.concat_ws(":", "dst_ip", "dst_port"), target=F.col("asset_id")),
        sig(web4 | inj, "balayage_web", F.col("src_ip"), F.when(web4, 1.0).otherwise(0.0), F.col("target"),
            flag=F.when(inj, 1).otherwise(0), target=F.col("service")),
        sig(is_outbound(), "exfiltration", F.concat_ws("|", "asset_id", "dst_ip"), F.col("bytes"), target=F.col("asset_id")),
        sig(F.col("service").isNotNull(), "ecart_normale", F.col("service"), one,
            flag=F.when(is_error(), 1).otherwise(0), target=F.col("service")),
    )
    s = F.explode(F.filter(arr, lambda x: x.isNotNull())).alias("s")
    return df.select("event_time", "ingest_time", F.col("service").alias("ev_service"), F.col("src_ip").alias("ev_src"), s) \
        .select("event_time", "ingest_time", "ev_service", "ev_src", "s.*")


def signal_aggs() -> list[Column]:
    return [F.count(F.lit(1)).alias("n"), F.sum("value").alias("total"), F.sum("flag").alias("flags"),
            F.approx_count_distinct("d1", 0.03).alias("distinct1"), F.approx_count_distinct("d2", 0.03).alias("distinct2"),
            F.max("target").alias("target"), F.max("ev_service").alias("service"), F.max("ev_src").alias("src_ip"),
            F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"),
            F.max("ingest_time").alias("last_ingest")]


# Métrique de référence comparée par chaque règle.
BASELINE_METRIC = {"credential_stuffing": "auth_failures", "exfiltration": "bytes_out", "ecart_normale": "events"}


def evaluate(agg: DataFrame, baseline: DataFrame, rules: dict) -> DataFrame:
    """Applique les règles aux signaux agrégés (colonne window_start). Rend uniquement les fenêtres en alerte."""
    r = rules["regles"]
    # approx_count_distinct se trompe de 3 % environ : une estimation ne doit jamais dépasser le nombre d'événements.
    agg = agg.withColumn("distinct1", F.least("distinct1", "n")).withColumn("distinct2", F.least("distinct2", "n"))
    metric = F.create_map(*[x for k, v in BASELINE_METRIC.items() for x in (F.lit(k), F.lit(v))])
    b = F.broadcast(baseline.select(F.col("service").alias("b_service"), F.col("dow").alias("b_dow"),
                                    F.col("hour").alias("b_hour"), F.col("metric").alias("b_metric"),
                                    F.col("median").alias("expected"), "sigma"))
    d = (agg.withColumn("dow", F.weekday("window_start") + 1).withColumn("hour", F.hour("window_start"))
         .withColumn("m", metric[F.col("rule")]))
    d = d.join(b, (d.service == b.b_service) & (d.dow == b.b_dow) & (d.hour == b.b_hour) & (d.m == b.b_metric), "left")
    z = (F.col("total") - F.coalesce("expected", F.lit(0.0))) / F.coalesce("sigma", F.lit(1.0))
    d = d.withColumn("deviation", F.when(F.col("m").isNotNull(), F.round(z, 2)))
    d = d.withColumn("error_rate", F.col("flags") / F.col("n"))
    rule = F.col("rule")
    hit = (((rule == "force_brute") & (F.col("total") >= r["force_brute"]["min_echecs"]))
           | ((rule == "credential_stuffing") & (F.col("distinct1") >= r["credential_stuffing"]["min_comptes"])
              & (F.col("distinct2") >= r["credential_stuffing"]["min_sources"])
              & (F.col("deviation") >= r["credential_stuffing"]["ecart_min"]))
           | ((rule == "scan_ports") & (F.col("distinct1") >= r["scan_ports"]["min_ports"]))
           | ((rule == "balayage_web") & ((F.col("total") >= r["balayage_web"]["min_erreurs"])
                                          | (F.col("flags") >= r["balayage_web"]["min_injections"])))
           | ((rule == "exfiltration") & (F.col("total") >= r["exfiltration"]["min_octets"])
              & (F.col("deviation") >= r["exfiltration"]["ecart_min"]))
           | ((rule == "ecart_normale") & (F.col("deviation") >= r["ecart_normale"]["ecart_min"])
              & (F.col("error_rate") >= r["ecart_normale"]["min_taux_erreur"])))
    threshold = F.create_map(*[x for k, v in {
        "force_brute": r["force_brute"]["min_echecs"], "credential_stuffing": r["credential_stuffing"]["min_comptes"],
        "scan_ports": r["scan_ports"]["min_ports"], "balayage_web": r["balayage_web"]["min_erreurs"],
        "exfiltration": r["exfiltration"]["min_octets"]}.items() for x in (F.lit(k), F.lit(float(v)))])
    severity = F.create_map(*[x for k, v in r.items() for x in (F.lit(k), F.lit(v["gravite"]))])
    observed = F.when(rule.isin("scan_ports", "credential_stuffing"), F.col("distinct1").cast("double")).otherwise(F.col("total"))
    # Sans volume suffisant de 4xx, ce sont les motifs d'injection qui ont déclenché.
    by_inj = (rule == "balayage_web") & (F.col("total") < r["balayage_web"]["min_erreurs"])
    observed = F.when(by_inj, F.col("flags").cast("double")).otherwise(observed)
    limit = F.when(by_inj, F.lit(float(r["balayage_web"]["min_injections"]))) \
        .when(rule == "ecart_normale", F.col("expected") + r["ecart_normale"]["ecart_min"] * F.col("sigma")) \
        .otherwise(threshold[rule])
    source = F.when(rule.isin("credential_stuffing", "ecart_normale"),
                    F.concat(F.col("distinct2").cast("string"), F.lit(" sources"))).otherwise(F.col("src_ip"))
    source = F.when(rule == "ecart_normale", F.lit("ensemble du trafic")).otherwise(source)
    return d.where(hit).select(
        F.sha1(F.concat_ws("|", "rule", "key", F.date_format("window_start", "yyyyMMddHHmm"))).alias("alert_id"),
        "window_start", "rule", "key", severity[rule].alias("severity"), source.alias("source"),
        "target", "service", F.round(observed, 2).alias("observed"), F.round(limit, 2).alias("threshold"),
        F.round("expected", 2).alias("expected"), "deviation", F.col("n").alias("events"),
        F.round("error_rate", 4).alias("error_rate"), "first_event", "last_event", "last_ingest")
