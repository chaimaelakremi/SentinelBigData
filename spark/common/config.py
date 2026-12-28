"""Configuration externalisée : chaque valeur peut être surchargée par une variable d'environnement."""
from __future__ import annotations

import os
from pathlib import Path

import yaml

APP = Path(os.environ.get("SENTINEL_HOME", "/app"))
CATALOG = os.environ.get("SENTINEL_CATALOG", "lake")
# Suffixe vide en production ; les tests d'intégration et les bancs travaillent dans des espaces séparés.
SUFFIX = os.environ.get("SENTINEL_SUFFIX", "")
HDFS_RAW = os.environ.get("SENTINEL_RAW", "hdfs://namenode:9000/sentinel/raw")
HDFS_CHECKPOINTS = os.environ.get("SENTINEL_CHECKPOINTS", "hdfs://namenode:9000/sentinel/checkpoints")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092")
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", "cassandra")
KEYSPACE = os.environ.get("SENTINEL_KEYSPACE", "sentinel")
TOPIC_PREFIX = os.environ.get("SENTINEL_TOPIC_PREFIX", "")
SOURCES = ("web_access", "auth_events", "network_flows")
TOPICS = {"web_access": "web-access", "auth_events": "auth-events", "network_flows": "network-flows"}


def table(layer: str, name: str) -> str:
    return f"{CATALOG}.{layer}{SUFFIX}.{name}"


def detection_rules() -> dict:
    return yaml.safe_load((APP / "spark/common/detection.yml").read_text())
