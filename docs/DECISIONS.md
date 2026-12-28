# Décisions

Format : contexte, options, choix, conséquence. Les dates sont celles du projet (décembre 2026).

**D-01 Emplacement.** Le cahier demandait `~/sentinel-lake`, puis la consigne a été d'exécuter le projet dans le dossier `ProjetBigData`. Choix : `ProjetBigData/sentinel-lake`, avec son propre dépôt Git, car le dossier personnel est lui-même un dépôt. Conséquence : tous les chemins du projet sont relatifs, il peut être déplacé.

**D-02 Dimensionnement.** 31 Go de RAM, 16 fils d'exécution. Choix : 3 brokers Kafka, 2 workers Spark, un seul DataNode et un seul nœud Cassandra. La réplication HDFS et Cassandra vaut donc 1 : la perte de ces nœuds n'est pas tolérée. En production, 3 au minimum pour chacun.

**D-02b Mémoire partagée.** Un premier réglage (workers de 6 Go, 10 cœurs pour le batch) a saturé la machine, déjà occupée à moitié par d'autres applications : swap plein, charge à 450, tâches de streaming en échec puis reprises. Choix : workers de 4,5 Go, batch sur 6 cœurs (ramené à 4 par D-26), Hive et YARN arrêtables quand ils ne servent pas, un seul gros calcul à la fois. Conséquence : un batch plus lent, une machine utilisable.

**D-03 Client du metastore.** Spark 3.5 embarque un client Hive 2.3 dont l'appel `get_table` n'existe plus dans le metastore 4.0.1. Options : revenir à Hive 3, utiliser un catalogue JDBC ou REST, remplacer le client. Remplacer tous les JAR Hive échoue, car Iceberg 1.6.1 lit la constante `METASTOREURIS`, renommée depuis. Choix : ne remplacer que `hive-metastore` et `libthrift`. Conséquence : Hive et Spark partagent un seul catalogue, mais Spark ne peut plus gérer de tables Hive classiques, ce dont le projet n'a pas besoin.

**D-04 Une image Spark unique.** Elle contient les JAR, le client Hadoop 3.2.1, un JDK 8, Sqoop et le job MapReduce. Le JDK 8 est nécessaire car les classes générées par Sqoop s'exécutent dans des NodeManager Java 8. Conséquence : 2,2 Go, mais aucun téléchargement au lancement.

**D-05 Un seul PostgreSQL.** Trois bases (métier, metastore, Airflow) sur un serveur au lieu de trois conteneurs. Économie de mémoire ; en production, elles seraient séparées.

**D-06 Bronze garde la ligne brute.** Options : typer dès Bronze, ou stocker la ligne telle quelle. Choix : ligne brute et provenance. Une erreur d'analyse se corrige en rejouant Silver, sans revenir aux sources.

**D-07 Registre des fichiers chargés.** Options : table d'état séparée, ou Bronze lui-même. Choix : la liste des `source_file` déjà présents dans Bronze. Données et état changent dans le même commit, il n'y a pas de fenêtre où l'un avance sans l'autre.

**D-08 Lecture incrémentale.** Silver lit ce que Bronze a ajouté depuis le dernier instantané traité. Si cet instantané a expiré, tout est relu : le `MERGE` sur `event_id` rend la relecture sans effet.

**D-09 Même code pour les deux couches.** L'analyse des messages, les agrégats et les règles sont écrits une fois (`spark/common`) et appliqués par le batch et par le streaming. C'est la réponse au reproche classique fait à Lambda, la double implémentation.

**D-10 Une seule agrégation pour toutes les règles.** Chaque événement devient des signaux (règle, clé, valeur), agrégés par une seule requête à état. Une requête par règle aurait multiplié les lectures de Kafka et les états par six.

**D-11 Watermark de 10 minutes.** Plus long, l'état grossit ; plus court, davantage de retards sont perdus par le speed. Les retards au-delà sont corrigés par le batch.

**D-12 Écritures Cassandra.** Valeurs absolues sous clé déterministe, pas de compteurs. Un rejeu complet du flux donne les mêmes totaux (`evidence/resilience/rejeu_speed_*.json`). Seule `first_detected_at` utilise `IF NOT EXISTS`, pour ne jamais être réécrite.

**D-13 FastAPI au lieu de Spring Boot.** Le TP4 propose Spring Boot. Python partout, un conteneur de moins de 100 Mo de mémoire, WebSocket natif. Coût : pas de typage à la compilation.

**D-14 Dispersion corrigée après observation.** Première version : médiane et MAD. La sauvegarde quotidienne occupe 25 minutes de l'heure où elle tourne. La médiane de cette heure est donc nulle, et la sauvegarde était prise pour une exfiltration. Ajout du troisième quartile dans la dispersion. Effet mesuré par `bench/dispersion.py` (`evidence/detection/dispersion.json`). Cette correction a été décidée en lisant les alertes, sans la vérité terrain, mais après observation de l'historique : le rapport le signale.

**D-15 L'inventaire interne reste une fausse alerte.** Le scanner interne du lundi déclenche la règle de scan de ports. Une liste d'exceptions le ferait taire. Il est gardé visible pour que la précision mesurée soit honnête.

**D-16 `threat_intel` tiré au hasard.** Il ne regarde pas les attaques simulées, sinon la vérité terrain fuirait dans les scores. Les règles ne l'utilisent pas ; seul le score de risque le fait.

**D-17 Micro-lots plutôt que traitement continu.** Le mode continu de Spark n'accepte pas les agrégations. Coût : quelques secondes de latence.

**D-18 État dans RocksDB.** Le journal des modifications est écrit dans HDFS à la place d'instantanés complets, et l'état quitte la mémoire Java.

**D-19 Airflow sans socket Docker.** L'image Airflow dérive de l'image Spark et exécute les mêmes scripts que `make batch`. Monter la socket Docker aurait donné au conteneur le contrôle de la machine.

**D-20 Fin de l'historique.** L'historique s'arrête à l'heure ronde où `make seed` est lancé et le producteur rattrape l'écart jusqu'à 12 heures. Au-delà, un trou apparaît dans les courbes : il faut relancer `make clean` puis la séquence complète avant une démonstration tardive.

**D-21 Marqueur `complete_until.txt`.** Spark ignore les fichiers dont le nom commence par un tiret bas ; le nom initial a dû être changé. Ce fichier accompagne le dépôt des données et ne contient aucune information sur les attaques.

**D-22 Ordre des écritures d'une alerte.** L'heure de première détection (`IF NOT EXISTS`) et la mise à jour partaient en parallèle. Sous trente attaques rapprochées, la mise à jour arrivait souvent la première et l'heure n'était jamais écrite (`evidence/performances/defaut_premiere_detection.txt`). Choix : la première écriture se termine avant que la seconde parte. Coût : un aller-retour de plus par micro-lot. Un test de bout en bout lance six attaques simultanées.

**D-23 Critère de débit.** Le retard Kafka vaut zéro tant que le micro-lot n'atteint pas son plafond, car il prend tout ce qui est disponible. Le critère porte désormais sur la dérive de l'attente. La première mesure a été écartée. Le banc relève aussi ce plafond de 60 000 à 200 000 messages ; en service il reste à 60 000, pour qu'un redémarrage après une longue panne ne remplisse pas la mémoire.

**D-24 `google-re2` 1.1 dans Airflow.** La version épinglée par Airflow 2.10.4 n'a pas de paquet précompilé utilisable sous Python 3.8 et ne se compile pas. La 1.1 satisfait la contrainte d'Airflow (`>= 1.0`).

**D-25 Mémoire des tests.** Trois suites d'intégration tournent ensemble dans la passerelle. Leurs JVM sont bornées à 700 Mo et la limite du conteneur passe à 4 Go, après qu'une suite a été tuée faute de mémoire.

**D-26 Deux tâches par exécuteur.** Avec 1,8 Go pour trois tâches simultanées, la relecture complète de Silver manquait de mémoire (codes 52 et 137) et n'avançait plus quand un worker était tué. Choix : deux tâches par exécuteur, quatre cœurs au total, et des lignes intermédiaires gardées sur disque. Coût : un batch plus lent, qui se termine.

**D-27 Alerte de retard refaite.** Elle portait sur le retard Kafka en messages, nul tant qu'un micro-lot n'atteint pas son plafond de 60 000 messages (D-23). Un job devenu lent sous un trafic ordinaire ne la déclenchait pas. Elle porte désormais sur le délai p95 entre émission et écriture (plus de 15 s pendant 2 minutes). `monitoring/rules_test.yml` vérifie que les cinq alertes se déclenchent, et qu'aucune ne le fait en temps normal.

**D-28 Service `generator`.** `make seed` lançait huit processus dans le conteneur du producteur, limité à 512 Mo. La génération passait ou échouait selon l'instant ; la vérification depuis zéro l'a révélé. Un service ponctuel de 3 Go la prend en charge, ainsi que la charge des bancs.

**D-29 Comptes distincts estimés.** Compter exactement les ports ou les comptes différents d'une fenêtre oblige à garder chaque valeur dans l'état du streaming. Choix : l'estimation de Spark (HyperLogLog, erreur de 3 % environ), dont la taille ne dépend pas du volume. Une capture montrait 49 ports pour 48 événements : l'estimation est désormais plafonnée au nombre d'événements de la fenêtre, dans les deux couches.

**D-30 Reprise après un arrêt.** HiveServer2 4 inscrit son numéro de processus dans un fichier et refuse de démarrer s'il y retrouve un processus vivant. Dans un conteneur, ce numéro est le même à chaque démarrage : après un simple arrêt, le service ne repartait plus et `make demo` échouait avec lui. La vérification depuis zéro ne pouvait pas le voir, puisqu'elle crée des conteneurs neufs. Choix : ce fichier est placé en mémoire et disparaît à l'arrêt. `scripts/verify_restart.sh` arrête toute la plateforme, la relance et compare les totaux (`evidence/arret_reprise.txt`).
