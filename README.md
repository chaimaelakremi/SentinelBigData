# Sentinel Lake

**Plateforme Big Data qui détecte des attaques sur un service de paiement, en quelques secondes et avec une explication pour chaque alerte.**

![Apache Spark 3.5.3](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Apache Kafka 3.8.0](https://img.shields.io/badge/Apache%20Kafka-3.8.0-231F20?logo=apachekafka&logoColor=white)
![Apache Iceberg 1.6.1](https://img.shields.io/badge/Apache%20Iceberg-1.6.1-1F7A9C)
![Apache Cassandra 5.0.2](https://img.shields.io/badge/Apache%20Cassandra-5.0.2-1287B1?logo=apachecassandra&logoColor=white)
![Apache Airflow 2.10.4](https://img.shields.io/badge/Apache%20Airflow-2.10.4-017CEE?logo=apacheairflow&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

![Page d'entrée : un ordinateur affiche ChimouPay et l'état du service en direct](evidence/captures/entree.png)

Sentinel Lake surveille ChimouPay, une entreprise de paiement fictive de 7 services et 21 serveurs. Un traitement par lots apprend l'activité normale sur 60 jours de journaux. Un traitement en continu compare ensuite chaque minute à cette normale et lève une alerte si elle s'en écarte.

Toutes les données sont simulées : le projet produit des lignes de journal, jamais de trafic ni d'attaque réels.

![Page d'accueil : le nom ChimouPay découpé dans les journaux de connexion d'une attaque simulée](evidence/captures/accueil.png)

![Tableau de bord en direct pendant des attaques simulées](evidence/captures/direct.png)

[Résultats](#résultats-mesurés) · [Architecture](#architecture) · [Choix techniques](#choix-techniques) · [Démarrage](#démarrage-rapide) · [Limites](#limites) · [Vidéo de démonstration](livrables/Demo.mp4)

## Résultats mesurés

Mesures faites le 28 décembre 2026 sur un seul PC portable (16 fils d'exécution, 31 Go de RAM). Chaque ligne renvoie au fichier de mesure.

| Critère | Résultat | Source |
|---|---|---|
| Attaques retrouvées dans l'historique | **89 sur 90**, avec 96,8 % de fenêtres d'alerte justes | [evaluation.json](evidence/detection/evaluation.json) |
| Fausses alertes pendant 8 campagnes commerciales | **0 minute sur 901**, contre 546 avec un seuil sur le seul volume | [evaluation.json](evidence/detection/evaluation.json) |
| Délai entre l'événement et l'alerte | **3,6 s** en médiane, 5,0 s au 95ᵉ centile | [latence_alerte.json](evidence/performances/latence_alerte.json) |
| Batch complet | **5,4 millions de lignes en 398 s** | [batch_complet.json](evidence/donnees/batch_complet.json) |
| Débit du streaming | **16 000 événements/s** tenus, avec une attente p95 de 12 s ; 32 000 ne le sont pas | [debit.json](evidence/performances/debit.json) |
| Pannes provoquées | **0 perte, 0 doublon** après l'arrêt du streaming, d'un broker Kafka, de Cassandra ou d'un worker Spark | [resilience/](evidence/resilience) |
| Stockage des journaux web | **687 Mo réduits à 96 Mo** ; requête sur une journée de 8,4 s à 0,2 s | [stockage.json](evidence/performances/stockage.json) |

## Architecture

```mermaid
flowchart TB
    PG[("PostgreSQL<br/>référentiels")] -->|Sqoop, YARN| B
    F["Fichiers<br/>60 jours de journaux"] -->|HDFS| B
    P["Producteur<br/>événements en direct"] --> K{{"Kafka<br/>3 brokers"}}
    K -->|Spark Streaming| B

    B["Bronze<br/>lignes brutes"] --> S["Silver<br/>lignes validées"]
    S --> G["Gold<br/>agrégats et normale"]

    K --> D["Spark Streaming<br/>détection"]
    G -.->|activité normale| D
    G -->|vue batch| C[("Cassandra")]
    D -->|vue speed, alertes| C
    C --> A["FastAPI<br/>fusion des deux vues"]
    A --> W["Tableau de bord<br/>WebSocket"]

    classDef lake fill:#dbeafe,stroke:#1d4ed8,color:#111827
    class B,S,G lake
```

En bleu, le Lakehouse : trois couches de tables Iceberg stockées sur HDFS.

C'est une architecture Lambda : le même événement passe par un chemin rapide et par un chemin complet. Pour ne jamais le compter deux fois, une date unique, `covered_until`, sépare les deux vues :

```
minute <  covered_until  ->  vue batch  (complète, corrigée des retards)
minute >= covered_until  ->  vue speed  (immédiate, approchée)
```

Cette règle tient dans un seul fichier, [fusion.py](serving/api/fusion.py), sans accès à la base, donc testable seul. Un essai montre son effet : pour une minute dont 40 événements sont arrivés trop tard, le streaming affichait 11 événements. Après le batch, l'API affichait la valeur exacte, 51.

### Technologies

| Rôle | Outils |
|---|---|
| Ingestion | Kafka 3.8.0, Sqoop 1.4.7, YARN |
| Stockage | HDFS 3.2.1, Iceberg 1.6.1, Hive Metastore 4.0.1, PostgreSQL 14 |
| Traitement | Spark 3.5.3 (batch, streaming, MLlib), MapReduce en Java pour recompter les totaux |
| Service | Cassandra 5.0.2, FastAPI, WebSocket, ECharts |
| Exploitation | Airflow 2.10.4, Prometheus 3.1.0, Grafana 11.4.0, Docker Compose |

## Choix techniques

**Une règle de détection n'est écrite qu'une fois.** Le défaut connu de Lambda est de maintenir deux versions du même calcul. Ici, l'analyse des messages, les agrégats et les règles sont dans [spark/common](spark/common), et les deux chemins les appellent.

**Un rejeu ne change pas le résultat.** Kafka vers Bronze est exactly-once. Vers Cassandra, une écriture peut se répéter, mais elle pose une valeur absolue sous une clé déterministe. Silver fusionne sur `event_id`.

**La normale résiste aux attaques passées.** Elle repose sur la médiane, par service, jour et heure. Une sauvegarde quotidienne était d'abord prise pour un vol de données. Tenir compte du troisième quartile a ramené les exfiltrations annoncées de 76 à 15, le nombre exact.

**Le modèle appris n'a pas remplacé les règles.** Un modèle MLlib entraîné sur le début de l'historique et testé sur la suite obtient un F1 de 0,982, contre 0,981 pour les règles. Il est nettement moins bon sur les scans, les balayages et les exfiltrations.

**Une donnée douteuse bloque la chaîne.** 18 contrôles de qualité suivent Bronze, Silver et Gold. Si un contrôle bloquant échoue, le batch s'arrête avant la couche suivante.

Les 31 décisions du projet, avec les options écartées et leur coût, sont dans [DECISIONS.md](docs/DECISIONS.md).

## Démarrage rapide

**Prérequis** : Linux, Docker avec Compose 2, `make`, `curl`, Python 3, 25 Go de disque et 24 Go de RAM conseillés. La plateforme complète occupe 14,5 Go hors batch.

```bash
git clone https://github.com/chaimaelakremi/SentinelBigData.git
cd SentinelBigData

make build    # construit les images (plusieurs Go la première fois)
make up       # démarre Hadoop, Hive, Spark, Kafka, Cassandra et l'API
make seed     # génère 60 jours d'historique, environ 1,2 Go
make batch    # Sqoop, Bronze, Silver, Gold, Cassandra
make stream   # démarre la détection et les événements en direct
```

Une fois les images construites, comptez entre 10 et 15 minutes, surtout pour le batch. L'entrée du site est sur <http://localhost:18000>, la page d'accueil sur <http://localhost:18000/#accueil>, le tableau de bord sur <http://localhost:18000/#direct>.

Pour voir une alerte apparaître :

```bash
make attack SCENARIO=force_brute
```

Autres scénarios : `credential_stuffing`, `scan_ports`, `balayage_web`, `exfiltration`, `attaque_lente`. Le dernier reste volontairement sous les seuils du direct : seul le batch le voit.

| Commande | Effet |
|---|---|
| `make test` | lance toutes les suites de tests |
| `make bench` | rejoue les mesures, environ 35 min |
| `make voyage` | annule une erreur grâce aux versions d'Iceberg |
| `make airflow` | démarre l'orchestration, <http://localhost:18085> |
| `make monitoring` | démarre Prometheus et Grafana, <http://localhost:13000> |
| `make down` | arrête tout et garde les données |
| `make clean` | supprime les conteneurs, volumes et données du projet |

Les ports se changent dans `.env` et n'écoutent que sur la machine locale. Les mots de passe de `.env.example` ne servent qu'à la démonstration.

## Aperçu

| Historique et classement des risques | Supervision technique dans Grafana |
|---|---|
| ![Historique sur 30 jours, rythme normal et classement des risques](evidence/captures/historique.png) | ![Tableau Grafana : débit Kafka, micro-lots et latence Cassandra](evidence/captures/grafana.png) |

## Tests

Une fois la plateforme démarrée, `make test` lance 54 tests : 28 unitaires, 22 d'intégration sur Spark et 4 de bout en bout. Il vérifie aussi que chaque alerte Prometheus se déclenche quand il le faut.

Le script [verify_from_zero.sh](scripts/verify_from_zero.sh) efface le projet et rejoue la séquence du démarrage rapide. Le dernier passage est dans [depuis_zero.txt](evidence/depuis_zero.txt).

## Structure du dépôt

```
generator/      trafic normal, attaques et défauts simulés
ingestion/      copie vers HDFS, import Sqoop
spark/          batch, streaming, qualité, modèle, code partagé
mapreduce/      recomptage indépendant en Java
serving/        schéma Cassandra, API, tableau de bord
orchestration/  chaîne batch dans Airflow
monitoring/     Prometheus, alertes, Grafana
infra/          images Docker et configuration
tests/          unitaires, intégration, bout en bout
bench/          scripts de mesure
evidence/       résultats bruts et captures
docs/           documentation technique
```

## Limites

- **Données simulées.** Les seuils ont été fixés avant l'évaluation, mais de vrais journaux seraient plus variés et les scores sans doute moins bons.
- **Une seule machine.** HDFS et Cassandra ne gardent qu'une copie des données. En production, il en faudrait trois.
- **Pas de contrôle d'accès.** Ni connexion utilisateur ni chiffrement : la plateforme n'est pas faite pour être exposée.
- **Une fausse alerte connue.** L'inventaire interne du réseau ressemble à un scan de ports. Il reste visible pour que la précision mesurée soit honnête.
- **La fin du mois déborde de la normale.** La normale est apprise par jour de semaine et par heure, sans tenir compte du jour du mois. À partir du 29, le trafic passe au-dessus de la bande et la règle d'écart peut signaler à tort une minute peu chargée.
- **Batch planifié mais en pause.** L'exécution quotidienne à 2 h UTC doit être activée dans Airflow.

## Documentation

- [Architecture](docs/ARCHITECTURE.md) : composants, garanties de livraison, tables Cassandra
- [Décisions](docs/DECISIONS.md) : contexte, options et conséquences de chaque choix
- [Dictionnaire de données](docs/DICTIONNAIRE.md) : chaque table et chaque colonne
- [Exploitation](docs/EXPLOITATION.md) : que faire en cas de panne
- [Protocole de mesure](docs/PROTOCOLE_MESURES.md) : comment les chiffres ont été obtenus
- [Rapport court](rapport/rapport.pdf) et [rapport détaillé](livrables/Rapport_Big_Data_Sentinel_Lake.pdf)

## Contexte

Projet de Chaima Elakremi ([@chaimaelakremi](https://github.com/chaimaelakremi)) pour le cours Big Data de l'École Nationale d'Ingénieurs de Tunis, 2026-2027.
