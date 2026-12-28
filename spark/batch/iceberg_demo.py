"""Démonstration des fonctions Iceberg, sur des copies dans lake.lab. Écrit evidence/iceberg/demonstration.txt."""
from __future__ import annotations

from common.session import get_spark, write_evidence

spark = get_spark("iceberg-demo")
OUT: list[str] = []


def show(title: str, sql: str, n: int = 20) -> None:
    df = spark.sql(sql)
    text = df._jdf.showString(n, 60, False) if df.columns else "OK"
    OUT.append(f"-- {title}\n{sql}\n{text}")
    print(OUT[-1], flush=True)


def one(sql: str):
    return spark.sql(sql).first()[0]


S, L, LAB = "lake.silver.security_events", "lake.lab.evenements", "lab.evenements"
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.lab")
spark.sql(f"DROP TABLE IF EXISTS {L} PURGE")
last = one(f"SELECT to_date(max(event_time)) FROM {S}")
d = lambda n: f"date_sub(DATE'{last}', {n})"  # noqa: E731

show("1. Partitionnement caché : la table est découpée par jour, personne ne filtre sur une colonne de partition",
     f"CREATE TABLE {L} USING iceberg PARTITIONED BY (days(event_time)) TBLPROPERTIES ('engine.hive.enabled'='true') AS "
     f"SELECT event_id, event_time, source_type, service, src_ip, outcome, bytes FROM {S} WHERE to_date(event_time) BETWEEN {d(5)} AND {d(3)}")
show("Un filtre sur event_time suffit à écarter les fichiers des autres jours",
     f"SELECT (SELECT count(*) FROM {L}.files) AS fichiers_table, count(DISTINCT _file) AS fichiers_lus FROM {L} "
     f"WHERE event_time >= CAST({d(3)} AS TIMESTAMP)")

show("2. Évolution de schéma : ajout et renommage, sans réécrire un seul fichier", f"ALTER TABLE {L} ADD COLUMN pays STRING")
spark.sql(f"ALTER TABLE {L} RENAME COLUMN bytes TO octets")
show("Les anciennes lignes restent lisibles", f"SELECT event_id, octets, pays FROM {L} LIMIT 3")
show("Colonne réellement ajoutée en production quand le producteur est passé en version 2",
     f"SELECT schema_version, count(*) AS lignes, count(country) AS avec_pays FROM {S} WHERE source_type = 'auth_events' GROUP BY 1 ORDER BY 1")

show("3. Évolution de partition : les nouvelles données sont aussi réparties par source", f"ALTER TABLE {L} ADD PARTITION FIELD bucket(4, src_ip)")
spark.sql(f"INSERT INTO {L} SELECT event_id, event_time, source_type, service, src_ip, outcome, bytes, country FROM {S} WHERE to_date(event_time) = {d(2)}")
show("Deux plans de partition cohabitent dans la même table", f"SELECT spec_id, count(*) AS fichiers, sum(record_count) AS lignes FROM {L}.files GROUP BY spec_id ORDER BY spec_id")

good = one(f"SELECT snapshot_id FROM {L}.refs WHERE name = 'main'")
n_good = one(f"SELECT count(*) FROM {L}")
show("4. Écriture erronée : une mise à jour sans le bon filtre efface l'issue de tous les événements", f"UPDATE {L} SET outcome = 'success' WHERE outcome IS NOT NULL")
show("Les échecs ont disparu", f"SELECT outcome, count(*) AS n FROM {L} GROUP BY 1 ORDER BY 1")
show("Time Travel : l'état d'avant est toujours là", f"SELECT outcome, count(*) AS n FROM {L} VERSION AS OF {good} GROUP BY 1 ORDER BY 1")
show("Rollback", f"CALL lake.system.rollback_to_snapshot('{LAB}', {good})")
show("Table réparée", f"SELECT outcome, count(*) AS n FROM {L} GROUP BY 1 ORDER BY 1")
assert one(f"SELECT count(*) FROM {L}") == n_good

show("5. Historique des instantanés", f"SELECT committed_at, snapshot_id, operation, summary['added-records'] AS ajoutes, summary['deleted-records'] AS retires FROM {L}.snapshots ORDER BY committed_at")
show("6. Compaction des fichiers du streaming dans la table de production", "SELECT count(*) AS fichiers, round(avg(file_size_in_bytes) / 1024) AS ko_moyen FROM lake.bronze.web_access.files")
show("", "CALL lake.system.rewrite_data_files(table => 'bronze.web_access', options => map('min-input-files', '5'))")
show("Après compaction", "SELECT count(*) AS fichiers, round(avg(file_size_in_bytes) / 1024) AS ko_moyen FROM lake.bronze.web_access.files")
show("7. Expiration : on garde les deux derniers instantanés de la copie", f"CALL lake.system.expire_snapshots(table => '{LAB}', older_than => TIMESTAMP '{one('SELECT current_timestamp()')}', retain_last => 2)")
show("", f"SELECT count(*) AS instantanes_restants FROM {L}.snapshots")

g = "lake.gold.attack_summary"
snaps = [r[0] for r in spark.sql(f"SELECT snapshot_id FROM {g}.snapshots WHERE summary['total-records'] > '0' ORDER BY committed_at").collect()]
show("8. Time Travel sur Gold : la même question posée à deux batches différents",
     f"SELECT 'premier batch' AS version, count(*) AS attaques, max(started_at) AS derniere FROM {g} VERSION AS OF {snaps[0]} UNION ALL SELECT 'actuel', count(*), max(started_at) FROM {g}")
write_evidence("iceberg/demonstration.txt", "\n\n".join(OUT))
