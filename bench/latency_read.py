import datetime as dt
import json
import sys

sys.path.insert(0, "/app")
from serving.api.store import Store  # noqa: E402

U, t0 = dt.timezone.utc, float(sys.argv[1])
t1 = float(sys.argv[2]) if len(sys.argv) > 2 else dt.datetime.now(dt.timezone.utc).timestamp()
s, start = Store(), dt.datetime.fromtimestamp(t0, dt.timezone.utc)
al = [a for a in s.alerts(start - dt.timedelta(minutes=1), dt.datetime.now(U)) if a["first_detected_at"] and start <= a["first_detected_at"] and a["first_detected_at"].timestamp() <= t1]
truth = [json.loads(l) for l in open("/app/data/ground_truth/live_attacks.jsonl")]
truth = [a for a in truth if t0 * 1000 <= a["start_ms"] <= t1 * 1000]
q = lambda v, p: round(sorted(v)[min(len(v) - 1, int(p * len(v)))], 2) if v else None  # noqa: E731
lat = [(a["first_detected_at"] - a["trigger_ingest"]).total_seconds() for a in al]
delay, missed = {}, []
for t in truth:
    hits = [a for a in al if a["rule"] == t["scenario"] and (a["source"] in t["src_ips"] or a["target"] == t["target"]) and a["first_event"].timestamp() * 1000 >= t["start_ms"] - 60000]
    if hits:
        delay.setdefault(t["scenario"], []).append(max(0, min(a["first_detected_at"] for a in hits).timestamp() - t["start_ms"] / 1000))
    else:
        missed.append(t["attack_id"])
# Les credential stuffing rapprochés partagent la même clé (le service) : le premier déclenche pour les suivants, dont le délai
# n'a alors pas de sens. Ils sont écartés de cette mesure-là, pas du comptage des détections.
shared = len(delay.pop("credential_stuffing", []))
alld = [d for v in delay.values() for d in v]
print(json.dumps({"alertes": len(al), "evenement_vers_alerte_s": {"p50": q(lat, .5), "p95": q(lat, .95), "p99": q(lat, .99), "max": q(lat, 1)},
                  "attaques": len(truth), "attaques_detectees": len(truth) - len(missed), "manquees": missed,
                  "debut_attaque_vers_alerte_s": {"attaques": len(alld), "ecartees_cle_partagee": shared, "p50": q(alld, .5), "p95": q(alld, .95)}, "par_scenario_median_s": {k: q(v, .5) for k, v in delay.items()}, "valeurs_s": [round(x, 2) for x in lat]}))
