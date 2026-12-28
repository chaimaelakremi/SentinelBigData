# Guide de soutenance

Ce guide sert à maîtriser le projet, pas à le réciter. Lire la partie 1 en entier, parcourir la 2 avec le code ouvert, puis se poser les questions de la partie 4 à voix haute.

## 1. Le projet, du plus simple au plus précis

### En une minute, pour quelqu'un qui débute

MedinaPay est un site de paiement imaginaire. Chaque visite, chaque connexion et chaque échange réseau écrit une ligne dans un journal. Quand quelqu'un attaque, il écrit aussi des lignes, mêlées aux autres.

Pour repérer une attaque, il faut savoir ce qui est habituel. Un magasin plein le samedi est normal ; plein à trois heures du matin, non. Notre plateforme a donc une **mémoire**, qui étudie soixante jours pour apprendre l'habitude, et des **réflexes**, qui regardent chaque seconde et comparent à cette habitude.

La mémoire s'appelle la couche batch. Les réflexes, la couche speed. L'écran réunit les deux.

### En cinq minutes, pour un ingénieur

Les fichiers bruts entrent dans HDFS et les référentiels y sont importés par Sqoop. Spark construit trois couches de tables Iceberg. **Bronze** garde la ligne telle quelle. **Silver** type, nettoie, déduplique et met de côté l'illisible. **Gold** calcule : trafic, normale, attaques, risques. Les résultats sont copiés dans Cassandra, puis le batch publie `covered_until`, l'instant jusqu'où sa vue est complète.

En parallèle, un producteur envoie des événements dans Kafka. Un job Spark les recopie dans Bronze. Un autre calcule les totaux par minute et détecte les attaques, en comparant à la normale lue dans Gold.

L'API lit Cassandra. Pour une minute antérieure à `covered_until`, elle prend la valeur du batch ; sinon, celle du speed. Jamais les deux.

### Pour un expert

Cinq points portent la justesse de l'ensemble.

1. **Idempotence partout.** Silver écrit par `MERGE` sur `event_id`. Cassandra reçoit des valeurs absolues sous une clé déterministe. Rejouer un lot ou le flux entier ne change aucun total.
2. **Exactly-once là où c'est possible.** De Kafka vers Iceberg, le numéro du micro-lot est inscrit dans le commit atomique. De Kafka vers Cassandra, c'est au moins une fois, avec un effet idempotent.
3. **Frontière publiée en dernier.** Intervalles semi-ouverts `[début, fin[`, et `covered_until` écrit après toutes les tables. Une publication interrompue laisse l'ancienne frontière.
4. **Référence robuste.** Médiane et `sigma = max(1,4826 × MAD, (Q3 − médiane) / 0,6745, plancher)`.
5. **Un seul code pour les deux couches.** `spark/common/` contient l'analyse, les agrégats et les règles.

## 2. Le rôle de chaque brique

| Brique | Ce qu'elle fait ici | Ce qui se passe sans elle | Où regarder |
|---|---|---|---|
| HDFS | Stocke fichiers bruts, tables et checkpoints | Plus de données | `infra/hadoop/` |
| YARN | Alloue la mémoire à MapReduce et Sqoop | Ni l'un ni l'autre | `infra/hadoop/conf/` |
| MapReduce | Recompte les données brutes, indépendamment | Aucune contre-expertise | `mapreduce/` |
| Sqoop | Copie PostgreSQL vers HDFS | Silver sans référentiels | `ingestion/sqoop/import.sh` |
| PostgreSQL | Référentiels, et base du Metastore | Plus de catalogue | `infra/postgres/` |
| Hive Metastore | Annuaire des tables, partagé par Hive et Spark | Les tables existent mais personne ne les trouve | `infra/hive/` |
| HiveServer2 | Accès SQL aux tables Gold | La chaîne tourne quand même | `scripts/hive.sh` |
| Iceberg | Écritures atomiques, versions, évolution | Des fichiers sans garanties | `spark/common/lake.py` |
| Spark | Batch, streaming et apprentissage | Rien n'est calculé | `spark/` |
| Kafka | Tampon durable entre producteur et consommateurs | Un job arrêté perdrait des événements | `infra/kafka/` |
| Cassandra | Réponses rapides pour l'écran | Écran lent ou vide | `serving/cassandra/schema.cql` |
| FastAPI | Règle de fusion et envoi au navigateur | L'écran devrait connaître les deux vues | `serving/api/` |
| Airflow | Lance le batch chaque nuit | `make batch` à la main | `orchestration/dags/` |
| Prometheus, Grafana | Santé technique | Les pannes se voient plus tard | `monitoring/` |

## 3. La vie d'un événement

Suivons un échec de connexion, à 14 h 05 min 12 s.

1. **Naissance.** `generator/live.py` fabrique l'événement, avec `event_id`, `event_time` et `ingest_time`.
2. **Kafka.** Il part dans `auth-events`. L'adresse source choisit la partition. Le producteur attend l'accord d'au moins deux courtiers.
3. **Détection.** `spark/streaming/speed.py` le lit dans les deux secondes, vérifie qu'il est lisible et qu'il n'a pas déjà été vu.
4. **Signaux.** Il devient trois signaux : force brute (adresse et compte), credential stuffing (service), écart à la normale (service).
5. **Comptage.** Chaque signal rejoint la fenêtre 14:05 à 14:06 de sa clé. C'est le huitième échec de ce couple : le seuil est atteint.
6. **Alerte.** Une ligne est écrite dans `alerts_by_day`. `first_detected_at` n'est écrit qu'une fois.
7. **Écran.** L'API l'envoie par WebSocket, avec sa phrase d'explication.
8. **Archivage.** En parallèle, `spark/streaming/bronze.py` a écrit la ligne brute dans `bronze.auth_events`, avec sa position dans Kafka.
9. **Batch suivant.** Silver la lit, la nettoie, l'ajoute par `MERGE`. Gold recalcule la minute 14:05.
10. **Frontière.** `covered_until` dépasse 14:06. L'API lit désormais cette minute dans la vue batch.

## 4. Questions probables

### Architecture

**1. Pourquoi Lambda et pas Kappa ?**
Trois raisons. La normale est une médiane sur soixante jours, un calcul d'ensemble mal adapté à l'état d'un flux. L'attaque lente ne se voit que sur six heures. Les retards sont corrigés au batch suivant sans rejeu. Le reproche habituel, deux codes à maintenir, est évité : les règles sont écrites une fois. Kappa serait un bon choix si toutes les règles étaient des seuils à la minute. *`docs/DECISIONS.md`, `spark/common/metrics.py`*

**2. Pourquoi Cassandra et pas Hive pour le tableau de bord ?**
Hive lance un calcul distribué pour chaque requête, excellent sur des millions de lignes, trop lent pour en lire soixante chaque seconde. Cassandra retrouve directement une partition connue. Le prix : une table par question, et des données dupliquées. *`serving/cassandra/schema.cql`*

**3. Pourquoi pas PostgreSQL, qui est déjà là ?**
À notre volume, il suffirait. Cassandra est demandée par le cahier des charges, et sa justification est à plus grande échelle : elle répartit les écritures sur plusieurs nœuds sans maître. Il faut le dire franchement.

**4. Que se passe-t-il si le batch échoue ?**
Rien de visible tout de suite. `covered_until` n'avance pas, l'ancienne vue reste servie, le speed continue. Une alerte Prometheus se déclenche si la frontière a plus de 27 heures. Limite : les vues speed expirent après sept jours ; au-delà, un trou apparaîtrait. *`spark/batch/publish.py`, `monitoring/rules.yml`*

**5. Et si le batch échoue pendant la publication ?**
Certaines tables sont déjà réécrites, mais avec des valeurs justes pour des minutes que le batch couvrait ou va couvrir. La frontière est inchangée, donc l'API ne lit rien au-delà. Au prochain passage, les mêmes clés sont réécrites. *`spark/batch/publish.py`*

**6. En quoi est-ce un Lakehouse et pas un simple lac ?**
Les fichiers sont dans HDFS, comme dans un lac. Iceberg y ajoute ce qu'on attend d'un entrepôt : écritures atomiques, `MERGE`, versions, schéma contrôlé.

**7. Pourquoi Iceberg et pas Delta Lake ?**
Les garanties sont proches. Hive lit Iceberg directement, et le cahier des charges demande Hive et Spark sur les mêmes tables.

### Batch et qualité

**8. Pourquoi garder Bronze si Silver est propre ?**
Pour pouvoir corriger une erreur d'analyse. On relit Bronze ; sans lui, il faudrait redemander les données à la source.

**9. Comment prouvez-vous que relancer un lot ne change rien ?**
Par un test d'intégration qui compare toutes les lignes avant et après, et par une mesure sur l'historique complet. *`tests/integration/test_pipeline.py`, `evidence/resilience/rejeu_lot.json`*

**10. Pourquoi la médiane et pas la moyenne ?**
L'historique contient des attaques. Quelques minutes extrêmes déplacent la moyenne, pas la médiane. *`tests/integration/test_detection.py`*

**11. Que veut dire le nombre 1,4826 ?**
Pour une loi normale, l'écart type vaut 1,4826 fois l'écart absolu médian. Ce facteur permet de parler en σ.

**12. Pourquoi avoir ajouté le troisième quartile ?**
La sauvegarde quotidienne dure 25 minutes. Pour l'heure où elle tourne, la médiane est donc nulle, la dispersion aussi, et chaque sauvegarde devenait une exfiltration. Le quartile voit une activité présente plus du quart du temps. Correction faite en lisant les alertes, sans la vérité terrain, et signalée dans le rapport. *`docs/DECISIONS.md`, D-14*

**13. Que fait une règle de qualité critique ?**
Elle arrête la chaîne. Le programme sort avec le code 3, la couche suivante n'est pas lancée, l'ancienne vue reste en place. *`spark/quality/run.py`, `evidence/qualite/blocage.txt`*

**14. Pourquoi MapReduce en 2026 ?**
Comme contre-expertise. Il ne partage aucun code avec Spark ; si les deux donnent le même compte, une erreur commune est peu probable. *`mapreduce/`, `evidence/donnees/rapprochement.json`*

**15. À quoi sert le combiner, et quand est-il interdit ?**
Il additionne sur chaque machine avant l'envoi au réducteur, ce qui réduit le transfert à quelques kilo-octets. Il exige une opération associative et commutative. Une moyenne directe serait fausse : il faudrait transmettre somme et effectif.

**16. Qu'est-ce que le partitionnement caché ?**
Iceberg déduit la partition de la date de l'événement. On filtre sur `event_time` et les autres jours sont écartés. Avec Hive classique, il faut connaître la colonne de partition et la filtrer explicitement.

**17. À quoi sert la compaction ?**
Le streaming écrit de petits fichiers toutes les quinze secondes. Ouvrir cent fichiers coûte plus cher qu'en lire un. La compaction les réunit, l'expiration supprime les anciennes versions. *`spark/batch/maintenance.py`*

**18. Peut-on voyager dans le temps indéfiniment ?**
Non, seulement jusqu'à la plus ancienne version conservée. L'expiration est un arbitrage entre espace et mémoire.

### Streaming

**19. Où l'exactly-once s'arrête-t-il ?**
À la sortie de Bronze. Vers Cassandra et `dead-letter`, c'est au moins une fois. Pour Cassandra, les écritures sont idempotentes ; pour `dead-letter`, un doublon est possible. Et en amont, un producteur relancé peut renvoyer un message : `event_id` tranche. *`docs/ARCHITECTURE.md`*

**20. Pourquoi ne pas utiliser les compteurs de Cassandra ?**
Une incrémentation rejouée compte double, et rien ne permet de savoir si elle avait réussi. Une valeur absolue peut être réécrite sans risque.

**21. Qu'est-ce qu'un watermark, et pourquoi dix minutes ?**
La limite après laquelle Spark n'attend plus les retardataires d'une fenêtre, ce qui lui permet d'oublier l'état. Dix minutes est un compromis entre mémoire et retards acceptés. Les plus tardifs sont comptés par le batch.

**22. Que devient un événement qui arrive deux heures en retard ?**
Le speed l'ignore. Bronze le reçoit. Le batch suivant recalcule son jour et l'API rend la valeur corrigée. *`evidence/resilience/retard_*.json`*

**23. Pourquoi pas Flink ?**
Il réagirait plus vite. Mais nos règles sont écrites une fois pour le batch et le flux, en Spark, et quelques secondes suffisent à une personne qui lit l'alerte.

**24. L'adresse source comme clé ne crée-t-elle pas une partition chaude ?**
Si, et nous l'avons mesurée : pendant une force brute, presque tout va dans une seule partition. À ce débit, aucun retard. À plus grande échelle, on ajouterait un suffixe à la clé des adresses très actives, au prix de l'ordre par adresse. *`evidence/performances/partition_chaude.json`*

**25. Que se passe-t-il si un courtier Kafka tombe ? Et deux ?**
Un : les deux autres suffisent, puisque l'écriture exige deux répliques. Deux : les écritures sont refusées, les contrôleurs perdent leur majorité, le producteur attend. Rien n'est accepté sans garantie, mais le flux s'arrête. *`evidence/resilience/arret_broker.json`*

**26. Comment la normale est-elle mise à jour dans un job qui tourne ?**
Le job relit la table Gold toutes les cinq minutes. Si elle est indisponible, il garde l'ancienne. *`spark/streaming/speed.py`, classe `Baseline`*

### Service et fusion

**27. Comment être sûr qu'aucune minute n'est comptée deux fois ?**
La règle attribue chaque minute à une seule vue. Un test remplit les deux vues avec toutes les minutes, déplace la frontière partout et vérifie que le total est constant. *`serving/api/fusion.py`, `tests/unit/test_fusion.py`*

**28. Et pour une heure coupée par la frontière ?**
Elle est reconstruite à la minute, moitié batch, moitié speed, et marquée `mixte`.

**29. Les percentiles affichés sont-ils exacts ?**
Pour un service et une minute, ils viennent d'un calcul approché de Spark. Réunis sur plusieurs services ou minutes, ce sont des moyennes pondérées, un ordre de grandeur. On ne peut pas fusionner des percentiles ; il faudrait stocker des esquisses comme t-digest.

**30. Pourquoi pas d'`ALLOW FILTERING` ?**
Cassandra parcourrait toutes les partitions. Si on en a besoin, c'est qu'il manque une table.

**31. Pourquoi FastAPI et pas Spring Boot, vu en TP ?**
Même langage que le reste, mêmes outils de test, WebSocket natif, moins de 100 Mo de mémoire. On y perd la vérification des types à la compilation.

### Détection

**32. Vous avez écrit les attaques et les règles. Que vaut votre score ?**
Il prouve que la chaîne fonctionne, pas qu'elle arrêterait un vrai attaquant. Nous avons limité le biais : seuils fixés avant l'évaluation, intensités qui descendent sous les seuils, adresses d'attaquants mêlées aux clients, comportements légitimes trompeurs. Le biais reste. Il faudrait des données produites par d'autres.

**33. Pourquoi la précision du scan de ports est-elle si basse ?**
Un inventaire réseau interne, chaque lundi, est réellement un scan. Une liste d'exceptions le ferait disparaître. Nous l'avons laissé, car nous l'aurions écrite en connaissant la réponse. *`evidence/detection/evaluation.json`*

**34. Pourquoi ne pas parler d'exactitude pour le modèle ?**
Les attaques sont moins d'une unité sur quatre cents. Répondre toujours non donnerait plus de 99 % d'exactitude. La précision et le rappel ne se laissent pas tromper.

**35. Pourquoi un découpage chronologique ?**
Un tirage au hasard placerait des minutes de la même attaque des deux côtés. Le modèle reconnaîtrait au lieu de prévoir.

**36. Pourquoi garder les règles si le modèle fait aussi bien ?**
À score égal, elles s'expliquent en une phrase et n'ont pas besoin d'exemples étiquetés. Le modèle est de plus nettement moins bon sur trois techniques. *`spark/ml/evaluate.py`*

**37. Quelle attaque ne verriez-vous pas ?**
Une attaque lente répartie sur beaucoup d'adresses : chaque adresse resterait sous le seuil des six heures. Ou une exfiltration par petites quantités, sous 50 Mo par minute.

### Exploitation

**38. Quel est votre point de défaillance unique ?**
Il y en a plusieurs : NameNode, DataNode, Cassandra, maître Spark, PostgreSQL. Seul Kafka est redondant. En production, trois répliques au minimum. *`docs/DECISIONS.md`, D-02*

**39. Quel a été le problème le plus difficile ?**
Deux bons exemples. Le client Hive 2.3 de Spark ne parle plus au Metastore 4 : nous n'avons remplacé que deux bibliothèques. Et les deux écritures Cassandra parallèles qui effaçaient l'heure de détection, trouvées par une mesure sous charge alors que tous les tests passaient. *D-03, `spark/streaming/speed.py`*

**40. Pourquoi Airflow n'utilise-t-il pas Docker ?**
Lui donner la socket Docker reviendrait à lui donner la machine. Son image contient Spark et exécute les mêmes scripts que `make batch`. *`infra/airflow/Dockerfile`, D-19*

**41. Que feriez-vous avec deux semaines de plus ?**
Un jeu de données public pour évaluer la détection, une frontière par source, et le retour des analystes sur les alertes.

## 5. Les chiffres à connaître

Ils sont dans l'annexe D du rapport, avec le fichier de preuve de chacun. Savoir citer sans lire : le volume brut, le nombre d'attaques trouvées, les minutes de fausse alerte pendant les campagnes, la latence médiane, le débit soutenu.

## 6. Trois réflexes devant le jury

- Dire ce qui n'a pas été fait avant qu'on le demande : une seule machine, données simulées, aucune sécurité.
- Répondre avec un fichier ouvert plutôt qu'avec une promesse.
- Si la réponse n'est pas connue, dire comment on la chercherait.
