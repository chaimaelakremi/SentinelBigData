"""Sérialisation : trois formats bruts pour l'historique, une enveloppe JSON commune pour Kafka."""
from __future__ import annotations

import datetime as dt
import json

from .model import UTC, iso

_MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
_AUTH_FIELDS = ("service", "asset_id", "src_ip", "account", "result", "auth_method", "user_agent")
_FLOW_FIELDS = ("src_ip", "src_port", "dst_ip", "dst_port", "protocol", "bytes", "packets", "duration_ms", "state")
_WEB_FIELDS = ("service", "asset_id", "src_ip", "account", "method", "path", "status", "bytes", "latency_ms", "user_agent")


def _clf(ms: int) -> str:
    t = dt.datetime.fromtimestamp(ms // 1000, UTC)
    return f"{t.day:02d}/{_MONTHS[t.month - 1]}/{t.year}:{t:%H:%M:%S} +0000"


def raw_line(e: dict) -> str:
    """Ligne brute du fichier historique. `time_text` remplace l'horodatage quand le défaut l'exige."""
    src, bad = e["source_type"], e.get("time_text")
    if src == "web_access":
        return (f'{e["src_ip"] or "-"} - {e["account"] or "-"} [{bad if bad is not None else _clf(e["event_time"])}] '
                f'"{e["method"]} {e["path"]} HTTP/1.1" {e["status"]} {e["bytes"]} "-" "{e["user_agent"]}" '
                f'host={e["service"]} asset={e["asset_id"]} latency_ms={e["latency_ms"]} req_id={e["event_id"]} '
                f'ingest={iso(e["ingest_time"])} v=1')
    when = bad if bad is not None else iso(e["event_time"])
    if src == "auth_events":
        d = {"event_id": e["event_id"], "event_time": when, "ingest_time": iso(e["ingest_time"]),
             "source_type": src, "schema_version": 1}
        d.update({k: e[k] for k in _AUTH_FIELDS})
        return json.dumps(d, separators=(",", ":"))
    return ",".join([e["event_id"], when, iso(e["ingest_time"])]
                    + ["" if e[k] is None else str(e[k]) for k in _FLOW_FIELDS] + ["1"])


def kafka_value(e: dict) -> bytes:
    """Message Kafka. La version 2 du schéma ajoute le pays aux événements d'authentification."""
    src = e["source_type"]
    fields = {"web_access": _WEB_FIELDS, "auth_events": _AUTH_FIELDS + ("country",), "network_flows": _FLOW_FIELDS}[src]
    d = {"event_id": e["event_id"], "event_time": e.get("time_text") or iso(e["event_time"]),
         "ingest_time": iso(e["ingest_time"]), "source_type": src, "schema_version": 2 if src == "auth_events" else 1}
    d.update({k: e[k] for k in fields})
    return json.dumps(d, separators=(",", ":")).encode()
