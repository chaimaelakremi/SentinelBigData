# Dictionnaire de données

## Formats bruts
- `web_access` (`.log`) : `IP - compte [date] "METHODE chemin HTTP/1.1" statut octets "référent" "agent" host= asset= latency_ms= req_id= ingest= v=`
- `auth_events` (`.jsonl`) : `event_id, event_time, ingest_time, source_type, schema_version, service, asset_id, src_ip, account, result, auth_method, user_agent`
- `network_flows` (`.csv`, sans en-tête) : `event_id, event_time, ingest_time, src_ip, src_port, dst_ip, dst_port, protocol, bytes, packets, duration_ms, state, schema_version`

Répertoires : `/sentinel/raw/<source>/dt=<jour de réception>/`. Les retards arrivent dans un fichier `<source>-retards-<jour d'origine>`.

## Kafka
Trois topics de 6 partitions, réplication 3, clé `src_ip`. Enveloppe JSON commune : `event_id`, `event_time`, `ingest_time`, `source_type`, `schema_version`. La version 2 de `auth_events` ajoute `country`. Topic `dead-letter` : `topic, partition, offset, motif, raw`.

## Bronze (`web_access`, `auth_events`, `network_flows`)
`bronze_id`, `raw` (ligne exacte), `origin` (`fichier` ou `kafka`), `source_file`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingested_at`, `batch_id`. Partition : `days(ingested_at)`.

## Silver
`security_events`, partition `days(event_time)` :

| Colonne | Sens |
|---|---|
| `event_id` | identifiant unique, clé de déduplication |
| `event_time`, `ingest_time` | instant de l'événement, instant d'émission (UTC) |
| `source_type`, `schema_version` | source et version du format |
| `service`, `asset_id`, `criticality` | service et serveur visés, criticité de 1 à 5 |
| `src_ip`, `src_port`, `dst_ip`, `dst_port`, `protocol` | réseau |
| `account`, `account_role`, `country` | compte, rôle, pays (version 2 seulement) |
| `action`, `target` | méthode HTTP, `login` ou `flow` ; chemin ou méthode d'authentification |
| `status_code`, `outcome` | statut HTTP ; `success`/`failure`, ou état du flux `SF`/`REJ`/`S0` |
| `bytes`, `packets`, `latency_ms`, `duration_ms` | mesures |
| `threat_category`, `threat_score` | renseignement sur l'adresse source |
| `origin`, `bronze_id`, `batch_id` | provenance |

`quarantine` : `bronze_id, source_type, reason, raw, origin, batch_id, rejected_at`. Motifs : `malformee`, `horodatage_invalide`, `champ_manquant`, `adresse_invalide`, `valeur_hors_domaine`.

`dim_services`, `dim_assets`, `dim_users`, `dim_threat_intel` : copies des tables PostgreSQL.

## Gold
| Table | Grain | Contenu |
|---|---|---|
| `traffic_minute`, `traffic_hourly` | service × minute ou heure | événements, erreurs, échecs, octets sortants, latence p50/p95/p99 |
| `activity_baseline` | service × jour × heure × métrique | médiane, MAD, troisième quartile, `sigma` |
| `detections` | règle × clé × fenêtre | valeur observée, seuil, attendu, écart |
| `attack_summary` | attaque | technique, source, cible, début, fin, durée, pic |
| `source_risk_daily`, `account_risk_daily`, `asset_exposure_daily` | jour × entité | score de 0 à 100 |

`sigma = max(1,4826 × MAD, (Q3 − médiane) / 0,6745, plancher)`, plancher `max(√médiane, 1)` pour un comptage, `max(10 % de la médiane, 5 Mo)` pour un volume.

## Ops
`pipeline_state` (instantanés traités, `covered_until`), `batch_runs` (durées et compteurs), `quality_results`.
