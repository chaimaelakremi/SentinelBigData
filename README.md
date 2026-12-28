# Sentinel Lake

Plateforme Lakehouse et Lambda temps réel qui surveille **MedinaPay**, une plateforme de paiement fictive. Le batch apprend l'activité normale sur 60 jours d'historique, le streaming compare l'instant présent à cette référence, l'API réunit les deux.

Projet Big Data, ENIT, 2026-2027. Toutes les données sont simulées : aucune attaque réelle, uniquement des lignes de journal.

## Prérequis

Linux, Docker avec Compose 2, `make`, `curl`, Python 3, 25 Go de disque. 24 Go de RAM conseillés : la plateforme complète en occupe 14,5 hors batch (`evidence/performances/memoire_conteneurs.json`), et elle n'a été essayée que sur une machine de 31 Go. Internet est nécessaire pour la construction des images seulement.

## Démarrer

```bash
make build    # images ; plusieurs Go à télécharger la première fois
make up       # Hadoop, Hive, Spark, Kafka, Cassandra, API
make seed     # 60 jours d'historique, environ 1,2 Go
make batch    # Sqoop, Bronze, Silver, Gold, Cassandra
make stream   # jobs de streaming et producteur
```

Tableau de bord : <http://localhost:18000>. Puis, pour voir une alerte :

```bash
make attack SCENARIO=force_brute
```

Scénarios : `force_brute`, `credential_stuffing`, `scan_ports`, `balayage_web`, `exfiltration`, `attaque_lente`. Le dernier passe volontairement sous les seuils du direct : seul le batch le voit.

## Ensuite

| Commande | Effet |
|---|---|
| `make test` | toutes les suites de tests |
| `make bench` | rejoue les mesures, environ 35 min |
| `make airflow` | orchestration, <http://localhost:18085> |
| `make monitoring` | Grafana, <http://localhost:13000> |
| `make down` | arrête en gardant les données |
| `make clean` | supprime tout ce qui appartient au projet |

Interfaces : HDFS `19870`, YARN `18088`, Spark `18080`. Tous les ports se changent dans `.env` et n'écoutent que sur la machine locale.

## Se repérer

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) : composants, garanties, tables Cassandra
- [docs/DECISIONS.md](docs/DECISIONS.md) : pourquoi chaque choix
- [docs/DICTIONNAIRE.md](docs/DICTIONNAIRE.md) : chaque table, chaque colonne
- [docs/EXPLOITATION.md](docs/EXPLOITATION.md) : que faire quand quelque chose casse
- [docs/PROTOCOLE_MESURES.md](docs/PROTOCOLE_MESURES.md) et `evidence/` : comment les chiffres ont été obtenus

La règle de fusion batch/speed tient dans un seul fichier : [serving/api/fusion.py](serving/api/fusion.py).
