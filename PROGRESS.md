# Avancement

Une étape par ligne : ce qui est fait, où est la preuve.

| Étape | État | Preuve |
|---|---|---|
| 1. Audit, décisions, squelette | fait | `evidence/machine.txt`, `docs/DECISIONS.md` |
| 2. Parcours minimal de bout en bout | fait | `evidence/tests/` |
| 3. Générateur, référentiels, Sqoop, Bronze | fait | `evidence/donnees/` |
| 4. Silver, qualité, quarantaine | fait | `evidence/donnees/rapprochement.json`, `evidence/qualite/` |
| 5. Gold, MapReduce, Hive, Iceberg | fait | `evidence/mapreduce/`, `evidence/hive/`, `evidence/iceberg/` |
| 6. Kafka, streaming, détection | fait | `evidence/resilience/rejeu_speed_*.json`, `evidence/detection/` |
| 7. Cassandra, fusion, API, tableau de bord | fait | `evidence/tests/`, `evidence/captures/` |
| 8. Tests, résilience, mesures | fait | `evidence/tests/`, `evidence/resilience/`, `evidence/performances/` |
| 9. Airflow, Prometheus, Grafana, modèle MLlib | fait | `evidence/orchestration/`, `evidence/monitoring/`, `evidence/detection/evaluation.json` |
| 10. Rapport, présentation, guides, démonstration filmée | fait | `livrables/`, `evidence/demo/journal.txt` |
| 11. Vérification depuis zéro, puis tous les tests | fait | `evidence/depuis_zero.txt`, `evidence/tests/` |
| 12. Arrêt complet puis reprise, totaux identiques | fait | `evidence/arret_reprise.txt` |

Reste à faire : rien. Prochaines commandes, avant la soutenance : `make demo`, puis `make batch`.
