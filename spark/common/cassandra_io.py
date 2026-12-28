"""Écritures Cassandra. Toutes sont des upserts de valeurs absolues : les rejouer ne change pas le résultat."""
from __future__ import annotations

from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy
from pyspark.sql import DataFrame

from .config import CASSANDRA_HOST, KEYSPACE


def connect():
    profile = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy("dc1"), request_timeout=15)
    cluster = Cluster([CASSANDRA_HOST], execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=5,
                      reconnection_policy=ExponentialReconnectionPolicy(1, 10, max_attempts=None))
    return cluster.connect(KEYSPACE)


def save(df: DataFrame, table: str) -> None:
    df.write.format("org.apache.spark.sql.cassandra").options(keyspace=KEYSPACE, table=table).mode("append").save()
