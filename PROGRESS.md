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
| 8. Hive, blocage qualité, résilience, latence, débit | en cours | |
| 9. Airflow, Prometheus, Grafana | en cours | |
| 10. Livrables | en cours | `livrables/` |
| 11. Vérification depuis zéro | à faire | |

Prochaine commande : `bash bench/hive_vs_spark.sh`
