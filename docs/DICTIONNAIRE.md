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

`ref_services`, `ref_assets`, `ref_users`, `ref_threat_intel` : chaque import Sqoop, conservé avec son `batch_id` et son `ingested_at`.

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
| `user_agent` | navigateur ou programme annoncé, vide pour les flux réseau |
| `status_code`, `outcome` | statut HTTP ; `success`/`failure`, ou état du flux `SF`/`REJ`/`S0` |
| `bytes`, `packets`, `latency_ms`, `duration_ms` | mesures |
| `threat_category`, `threat_score` | renseignement sur l'adresse source |
| `origin`, `bronze_id`, `batch_id` | provenance |

`quarantine` : `bronze_id, source_type, reason, raw, origin, batch_id, rejected_at`. Motifs : `malformee`, `horodatage_invalide`, `champ_manquant`, `adresse_invalide`, `valeur_hors_domaine`.

Copies des tables PostgreSQL, refaites à chaque batch :

| Table | Colonnes |
|---|---|
| `dim_services` | `service`, `criticality` (1 à 5), `owner`, `port` |
| `dim_assets` | `asset_id`, `ip`, `service`, `criticality`, `owner` |
| `dim_users` | `account`, `role` (`client`, `marchand`, `agent`, `admin`), `usual_country` |
| `dim_threat_intel` | `id`, `network`, `ip_from` et `ip_to` (bornes de la plage, en entiers), `category`, `score` |

## Gold
Les instants sont en UTC.

`traffic_minute` et `traffic_hourly`, une ligne par service et par minute, ou par heure, dès qu'il y a eu un événement :

| Colonne | Sens |
|---|---|
| `minute` ou `hour` | début de l'intervalle, inclus ; sa fin est exclue |
| `service` | service visé |
| `events` | événements, toutes sources confondues |
| `errors` | réponses HTTP à partir de 400, connexions échouées, flux refusés ou sans réponse |
| `auth_failures` | connexions échouées |
| `bytes_out` | octets envoyés par un serveur interne vers une adresse externe |
| `latency_p50`, `latency_p95`, `latency_p99` | temps de réponse des requêtes web en millisecondes, centiles approchés |

`activity_baseline`, une ligne par service, jour de la semaine, heure et mesure, soit 7 × 7 × 24 × 4 = 4 704 lignes :

| Colonne | Sens |
|---|---|
| `service`, `dow`, `hour` | service, jour (1 = lundi), heure UTC |
| `metric` | `events`, `errors`, `auth_failures` ou `bytes_out` |
| `median`, `mad`, `q75` | médiane, écart absolu médian et troisième quartile de la valeur par minute |
| `sigma` | dispersion retenue, voir la formule ci-dessous |
| `minutes` | minutes observées dans ce créneau, y compris celles sans trafic |
| `computed_at` | instant du calcul |

`sigma = max(1,4826 × MAD, (Q3 − médiane) / 0,6745, plancher)`, plancher `max(√médiane, 1)` pour un comptage, `max(10 % de la médiane, 5 Mo)` pour un volume.

`detections`, une ligne par règle, clé et fenêtre en alerte :

| Colonne | Sens |
|---|---|
| `alert_id` | empreinte SHA-1 de la règle, de la clé et de la fenêtre ; la même dans les deux couches |
| `window_start`, `day` | début de la fenêtre (une minute, six heures pour l'attaque lente), jour de partition |
| `rule`, `severity` | règle déclenchée, gravité (`moyenne`, `elevee`, `critique`) |
| `key` | ce que la règle compte : adresse et compte, service, adresse, ou serveur et adresse externe |
| `source`, `target`, `service` | origine, cible, service ; pour une attaque répartie, `source` donne le nombre d'adresses |
| `observed`, `threshold` | valeur observée, seuil de la règle |
| `expected`, `deviation` | médiane du créneau, écart en σ ; vides pour les règles à seuil fixe |
| `events` | événements ayant contribué |
| `error_rate` | part d'événements en erreur pour l'écart à la normale et l'attaque lente ; part de motifs d'injection pour le balayage web |
| `first_event`, `last_event` | premier et dernier événement |

`attack_summary`, une ligne par attaque reconstituée ; deux fenêtres de même clé séparées de dix minutes au plus forment une seule attaque :

| Colonne | Sens |
|---|---|
| `attack_key` | empreinte de la règle, de la clé et du début |
| `rule`, `severity`, `source`, `target`, `service` | comme dans `detections` |
| `started_at`, `ended_at`, `duration_min` | premier et dernier événement, durée arrondie à la minute supérieure |
| `windows`, `peak`, `events` | fenêtres regroupées, plus forte valeur observée, total des événements |

Risques, une ligne par jour et par entité. `score` va de 0 à 100, à rendements décroissants (calcul dans `risk_tables`, `spark/batch/gold.py`) :

| Table | Colonnes |
|---|---|
| `source_risk_daily` | `day`, `src_ip`, `events`, `failures` (événements en erreur), `accounts` (comptes distincts), `alert_windows`, `techniques`, `threat_score`, `score` |
| `account_risk_daily` | `day`, `account`, `role`, `failures`, `sources` (adresses distinctes en échec), `successes`, `score` |
| `asset_exposure_daily` | `day`, `asset_id`, `service`, `criticality`, `events`, `hostile_events` et `hostile_sources` (venus d'adresses en alerte ce jour-là), `score` |

## Ops
| Table | Colonnes |
|---|---|
| `pipeline_state` | `name`, `value`, `updated_at` : instantanés déjà traités, `covered_until` |
| `batch_runs` | `batch_id`, `step`, `finished_at`, `seconds`, `metrics` (compteurs de l'étape) |
| `quality_results` | `run_at`, `batch_id`, `layer`, `rule`, `dimension`, `table_name`, `observed`, `threshold`, `passed`, `critical`, `detail` |

## Cassandra
Les colonnes portent les mêmes noms que dans Gold ; le schéma commenté est dans `serving/cassandra/schema.cql`. Trois colonnes de `alerts_by_day` n'existent que là : `trigger_ingest` (émission du dernier événement ayant contribué au déclenchement), `first_detected_at` (première écriture de l'alerte, jamais modifiée) et `updated_at`. L'écart entre les deux premières est la latence mesurée dans le rapport.
