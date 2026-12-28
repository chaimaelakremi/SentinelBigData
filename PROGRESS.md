# Avancement

Une étape par ligne : ce qui est fait, où est la preuve. La prochaine commande est en bas.

| Étape | État | Preuve |
|---|---|---|
| 1. Audit, décisions, squelette | fait | `evidence/machine.txt`, `docs/DECISIONS.md` |
| 2. Parcours minimal de bout en bout | fait | `evidence/tests/` |
| 3. Générateur, référentiels, Sqoop, Bronze | fait | `evidence/donnees/` |
| 4. Silver, qualité, quarantaine | fait | `evidence/donnees/rapprochement.json`, `evidence/qualite/` |
| 5. Gold, MapReduce, Iceberg | fait | `evidence/mapreduce/`, `evidence/iceberg/` |
| 6. Kafka, streaming, détection | fait | `evidence/resilience/rejeu_speed_*.json` |
| 7. Cassandra, fusion, API, tableau de bord | fait | `evidence/tests/` |
| 8. Évaluation, Hive, résilience, latence, dispersion | fait | `evidence/detection/`, `evidence/hive/`, `evidence/resilience/`, `evidence/performances/` |
| 8. Débit (nouveau critère), mémoire, délai du credential stuffing | en cours | `evidence/performances/` |
| 9. Airflow, Prometheus, Grafana | en cours | `evidence/orchestration/`, `evidence/monitoring/` |
| 10. Livrables | en cours | `livrables/` |
| 11. Vérification depuis zéro, puis tous les tests | fait | `evidence/depuis_zero.txt`, `evidence/tests/` |

Prochaines commandes : `bash bench/run_all.sh memoire debit`, `scripts/record_demo.py`, `bash scripts/docs.sh strict`, `bash scripts/package.sh`.
