"""Voyage dans le temps, version courte pour la démonstration : une erreur, la version d'avant, le retour en arrière."""
from common.session import get_spark

s = get_spark("voyage")
T, N = "lake.lab.attaques_demo", "lab.attaques_demo"
s.sql("CREATE NAMESPACE IF NOT EXISTS lake.lab")
s.sql(f"DROP TABLE IF EXISTS {T} PURGE")
s.sql(f"CREATE TABLE {T} USING iceberg AS SELECT rule, severity, source, target, started_at, duration_min FROM lake.gold.attack_summary")
good = s.sql(f"SELECT snapshot_id FROM {T}.snapshots").first()[0]


def show(title: str, version: str = "") -> list:
    rows = s.sql(f"SELECT severity, count(*) AS n FROM {T} {version} GROUP BY 1 ORDER BY 1").collect()
    print(f"\n>> {title}\n   " + "   ".join(f"{r.severity.replace('elevee', 'élevée')} : {r.n}" for r in rows), flush=True)
    return rows


a = show("1. Attaques par gravité, table saine")
s.sql(f"UPDATE {T} SET severity = 'faible' WHERE severity IS NOT NULL")
show("2. Erreur humaine : une mise à jour sans filtre")
show(f"3. La version précédente est toujours lisible (VERSION AS OF {good})", f"VERSION AS OF {good}")
s.sql(f"CALL lake.system.rollback_to_snapshot('{N}', {good})")
assert show("4. Après le retour en arrière") == a
