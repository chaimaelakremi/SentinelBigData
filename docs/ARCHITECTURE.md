# Architecture

```
PostgreSQL --Sqoop/YARN--+
Fichiers bruts ----------+--> HDFS brut --> BRONZE --> SILVER --> GOLD ----+   vues batch
                                              ^      (Iceberg, HMS)  |     v
Producteur --> Kafka --+-- stream-bronze -----+                      |  CASSANDRA --> API --> Tableau de bord
                       +-- stream-speed ------ vues speed, alertes --|-----^
                                 ^------------ référence du normal --+
```

| Élément | Fichiers |
|---|---|
| Génération | `generator/model.py` (trafic normal), `attacks.py`, `defects.py`, `history.py`, `live.py`, `attack.py` |
| Ingestion | `ingestion/load_hdfs.sh`, `ingestion/sqoop/import.sh` |
| Batch | `spark/batch/` : `bronze`, `reference`, `silver`, `gold`, `publish`, `maintenance` |
| Qualité | `spark/quality/rules.yml`, `run.py` |
| Streaming | `spark/streaming/bronze.py`, `speed.py`, `health.py` |
| Code partagé | `spark/common/parsing.py`, `metrics.py`, `detection.yml` |
| Fusion | `serving/api/fusion.py` |

## Garanties

| Trajet | Garantie | Mécanisme |
|---|---|---|
| Producteur vers Kafka | pas de doublon au sein d'une session | `acks=all`, idempotence. Un producteur relancé peut renvoyer : `event_id` tranche |
| Kafka vers Bronze | exactly-once | offsets du checkpoint et commit Iceberg atomique portant le numéro du micro-lot |
| Kafka vers Cassandra | au moins une fois, résultat idempotent | valeurs absolues, clé déterministe |
| Kafka vers dead-letter | au moins une fois | un message illisible peut y figurer deux fois après une reprise |
| Bronze vers Silver | idempotent | `MERGE` sur `event_id` |
| Fusion | chaque minute dans une seule vue | `covered_until`, publié après l'écriture complète |

## Tables Cassandra

| Table | Question servie | Clé de partition | Clé de tri | Taille d'une partition |
|---|---|---|---|---|
| `batch_traffic_minute`, `speed_traffic_minute` | volume d'un service, un jour | `(day, service)` | `minute` | 1 440 lignes, environ 150 Ko |
| `batch_traffic_hourly` | tendance d'un service | `(month, service)` | `hour` | 744 lignes |
| `baseline_by_service` | normale d'un service | `service` | `dow, hour, metric` | 672 lignes |
| `alerts_by_day` | alertes d'un jour, récentes d'abord | `day` | `window_start DESC, alert_id` | quelques centaines de lignes ; bornée par une ligne par règle, clé et minute |
| `batch_attacks` | attaques d'un mois | `month` | `started_at DESC` | une centaine de lignes |
| `risk_ranking` | classement | `(kind, period)` | `rank` | 50 lignes |
| `stream_health` | santé d'un job | `(job, day)` | `ts DESC` | jusqu'à 43 200 lignes, TTL 3 jours |
| `quality_by_layer` | derniers contrôles | `layer` | `run_at DESC, rule` | une dizaine de lignes par batch |
| `serving_state` | frontière | `name` | aucune | 1 ligne |

TTL : 7 jours pour les agrégats speed, 14 jours pour les alertes.
