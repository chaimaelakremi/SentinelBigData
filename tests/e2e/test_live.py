"""Bout en bout, sur la plateforme en marche : une attaque simulée doit apparaître dans l'API."""
import json
import os
import subprocess
import sys
import time
import urllib.request

API = os.environ.get("API_URL", "http://api:8000")


def get(path):
    return json.load(urllib.request.urlopen(API + path, timeout=15))


def test_attaque_visible_dans_l_api():
    out = subprocess.run([sys.executable, "-m", "generator.attack", "scan_ports", "--duration", "12", "--rate", "300"], capture_output=True, text=True, check=True).stdout
    ip = next(l.split(":")[1].strip() for l in out.splitlines() if "source" in l)
    for _ in range(20):
        hit = [a for a in get("/api/alerts?hours=1&rule=scan_ports") if a["source"] == ip]
        if hit:
            assert "ports refusés" in hit[0]["explication"]
            return
        time.sleep(1.5)
    raise AssertionError(f"aucune alerte pour {ip}")


def test_flux_ecrit_dans_les_deux_mondes():
    p = {j["job"]: j for j in get("/api/platform")["jobs"]}
    for job in ("agregats", "detection", "bronze_web_access", "bronze_auth_events", "bronze_network_flows"):
        assert p[job]["age_s"] is not None and p[job]["age_s"] < 60, job


def test_total_identique_a_la_minute_et_a_l_heure():
    """Même période, deux chemins de lecture différents (tables horaire et minute, batch et speed)."""
    import datetime as dt
    u = dt.timezone.utc
    end = dt.datetime.now(u).replace(second=0, microsecond=0) - dt.timedelta(minutes=5)
    start = end.replace(minute=0) - dt.timedelta(hours=30)
    q = f"start={start:%Y-%m-%dT%H:%M:%S}&end={end:%Y-%m-%dT%H:%M:%S}"
    a, b = (sum(p["events"] for p in get(f"/api/traffic?grain={g}&{q}")["points"]) for g in ("minute", "hour"))
    assert a == b > 1000
