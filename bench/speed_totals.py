"""Totaux de la vue speed et des alertes jusqu'à une minute donnée. Usage : speed_totals.py ISO_FIN [ISO_DEBUT]"""
import datetime as dt
import json
import sys

sys.path.insert(0, "/app")
from serving.api.store import SERVICES, Store  # noqa: E402

U = dt.timezone.utc
end = dt.datetime.fromisoformat(sys.argv[1]).replace(tzinfo=U)
start = dt.datetime.fromisoformat(sys.argv[2]).replace(tzinfo=U) if len(sys.argv) > 2 else end - dt.timedelta(hours=12)
s = Store()
rows = s.minutes("speed", SERVICES, (start, end))
al = s.alerts(start, end)
print(json.dumps({"fin": sys.argv[1], "lignes": len(rows), **{c: sum(r[c] or 0 for r in rows) for c in ("events", "errors", "auth_failures", "bytes_out")},
                  "alertes": len(al), "premieres_detections": sorted(str(a["first_detected_at"]) for a in al)}))
