-- Une table par question du tableau de bord. Aucune requête n'emploie ALLOW FILTERING.
-- RF = 1 : un seul nœud. En production : NetworkTopologyStrategy, RF = 3, LOCAL_QUORUM.
CREATE KEYSPACE IF NOT EXISTS sentinel WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
USE sentinel;

-- Q : volume par minute d'un service, un jour donné. Partition : 1 440 lignes au plus.
CREATE TABLE IF NOT EXISTS batch_traffic_minute (
  day date, service text, minute timestamp, events bigint, errors bigint, auth_failures bigint, bytes_out bigint,
  latency_p50 double, latency_p95 double, latency_p99 double,
  PRIMARY KEY ((day, service), minute));
-- Même question, côté speed. TTL 7 jours : la vue batch a pris le relais bien avant.
CREATE TABLE IF NOT EXISTS speed_traffic_minute (
  day date, service text, minute timestamp, events bigint, errors bigint, auth_failures bigint, bytes_out bigint,
  latency_p50 double, latency_p95 double, latency_p99 double,
  PRIMARY KEY ((day, service), minute)) WITH default_time_to_live = 604800;
-- Q : tendance horaire d'un service. Partition : un mois, 744 lignes au plus.
CREATE TABLE IF NOT EXISTS batch_traffic_hourly (
  month text, service text, hour timestamp, events bigint, errors bigint, auth_failures bigint, bytes_out bigint,
  latency_p50 double, latency_p95 double, latency_p99 double,
  PRIMARY KEY ((month, service), hour));
-- Q : quelle est la normale de ce service ? Partition : 7 x 24 x 4 = 672 lignes.
CREATE TABLE IF NOT EXISTS baseline_by_service (
  service text, dow int, hour int, metric text, median double, mad double, sigma double,
  PRIMARY KEY ((service), dow, hour, metric));
-- Q : dernières alertes du jour. first_detected_at n'est écrit qu'une fois (INSERT IF NOT EXISTS).
CREATE TABLE IF NOT EXISTS alerts_by_day (
  day date, window_start timestamp, alert_id text, rule text, key text, severity text, source text, target text, service text,
  observed double, threshold double, expected double, deviation double, events bigint, error_rate double,
  first_event timestamp, last_event timestamp, trigger_ingest timestamp, first_detected_at timestamp, updated_at timestamp,
  PRIMARY KEY ((day), window_start, alert_id))
  WITH CLUSTERING ORDER BY (window_start DESC, alert_id ASC) AND default_time_to_live = 1209600;
-- Q : attaques passées vues par le batch. Partition : un mois.
CREATE TABLE IF NOT EXISTS batch_attacks (
  month text, started_at timestamp, attack_key text, rule text, severity text, source text, target text, service text,
  ended_at timestamp, duration_min int, windows bigint, peak double, events bigint,
  PRIMARY KEY ((month), started_at, attack_key)) WITH CLUSTERING ORDER BY (started_at DESC, attack_key ASC);
-- Q : classements de risque. Le rang fait partie de la clé : réécrire le classement ne laisse aucune ligne fantôme.
CREATE TABLE IF NOT EXISTS risk_ranking (
  kind text, period text, rank int, entity text, score double, detail map<text, text>,
  PRIMARY KEY ((kind, period), rank));
-- Q : santé des jobs de streaming.
CREATE TABLE IF NOT EXISTS stream_health (
  job text, day date, ts timestamp, batch_id bigint, input_rows bigint, rows_per_second double, batch_ms bigint,
  lag bigint, latency_p50 double, latency_p95 double, latency_p99 double,
  PRIMARY KEY ((job, day), ts)) WITH CLUSTERING ORDER BY (ts DESC) AND default_time_to_live = 259200;
-- Q : derniers contrôles qualité d'une couche.
CREATE TABLE IF NOT EXISTS quality_by_layer (
  layer text, run_at timestamp, rule text, dimension text, table_name text, observed double, threshold text,
  passed boolean, critical boolean, detail text,
  PRIMARY KEY ((layer), run_at, rule)) WITH CLUSTERING ORDER BY (run_at DESC, rule ASC);
-- Q : jusqu'où la vue batch est-elle complète ? Écrit en tout dernier par le batch.
CREATE TABLE IF NOT EXISTS serving_state (view text PRIMARY KEY, covered_until timestamp, batch_id text, published_at timestamp,
  detail map<text, text>);
