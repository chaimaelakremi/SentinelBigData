"""Événements en retard : envoie N événements datés d'une minute passée, au-delà du watermark. late.py envoyer|lire MINUTE [N]"""
import datetime as dt
import json
import sys

sys.path.insert(0, "/app")
from generator.live import make_producer, send  # noqa: E402
from generator.model import epoch_ms  # noqa: E402
from serving.api import fusion  # noqa: E402
from serving.api.store import Store  # noqa: E402

U = dt.timezone.utc
minute = dt.datetime.fromisoformat(sys.argv[2]).replace(tzinfo=U)
if sys.argv[1] == "envoyer":
    p, n = make_producer(), int(sys.argv[3])
    for i in range(n):
        ms = epoch_ms(minute) + i * 1000
        send(p, dict(event_id=f"wlate{epoch_ms(dt.datetime.now(U)):x}{i:04d}", event_time=ms, ingest_time=epoch_ms(dt.datetime.now(U)),
                     source_type="web_access", service="site-web", asset_id="site-web-01", src_ip="198.18.1.1", account=None, method="GET",
                     path="/", status=200, bytes=100, latency_ms=10.0, user_agent="mobile hors ligne"))
    p.flush(20)
    print(f"{n} événements en retard envoyés pour {minute}")
else:
    s = Store()
    span = (minute, minute + fusion.MINUTE)
    st = s.state()["covered_until"]
    v = {k: sum(r["events"] for r in s.minutes(k, ["site-web"], span)) for k in ("speed", "batch")}
    pl = fusion.plan(*span, st)
    m = fusion.merge(pl, [], s.minutes("batch", ["site-web"], span), s.minutes("speed", ["site-web"], span))
    print(json.dumps({"minute": str(minute), "covered_until": str(st), "vue_speed": v["speed"], "vue_batch": v["batch"],
                      "resultat_api": m[0]["events"] if m else 0, "origine": m[0]["origin"] if m else None}))
