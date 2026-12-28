# Avancement

Une étape par ligne : ce qui est fait, où est la preuve. La prochaine commande est en bas.

| Étape | État | Preuve |
|---|---|---|
| 1. Audit, décisions, squelette | fait | `evidence/machine.txt`, `docs/DECISIONS.md` |
| 2. Parcours minimal de bout en bout | fait | `evidence/tests/` |
| 3. Générateur, référentiels, Sqoop, Bronze | fait | `evidence/donnees/` |
| 4. Silver, qualité, quarantaine | fait | `evidence/donnees/rapprochement.json` |
| 5. Gold, MapReduce, Iceberg | fait | `evidence/mapreduce/`, `evidence/iceberg/` |
| 6. Kafka, streaming, détection | fait | `evidence/resilience/rejeu_speed_*.json` |
| 7. Cassandra, fusion, API, tableau de bord | fait | `evidence/tests/` |
| 8. Évaluation de la détection et modèle | fait | `evidence/detection/evaluation.json` |
| 8. Hive, blocage qualité, résilience, latence, partition chaude | fait | `evidence/hive/`, `evidence/qualite/`, `evidence/resilience/`, `evidence/performances/` |
| 8. Débit (nouveau critère), dispersion | en cours | `evidence/performances/debit.json`, `evidence/detection/dispersion.json` |
| 9. Airflow, Prometheus, Grafana | en cours | `evidence/orchestration/`, `evidence/monitoring/` |
| 10. Livrables | en cours | `livrables/` |
| 11. Vérification depuis zéro | en cours | `evidence/depuis_zero.txt` |

Prochaine commande : `END=2026-12-28T15:00:00Z bash scripts/verify_from_zero.sh`, puis `bash scripts/test.sh`, `scripts/evidence_bonus.sh monitoring`, `scripts/evidence_bonus.sh airflow`, `bash scripts/docs.sh strict`.
