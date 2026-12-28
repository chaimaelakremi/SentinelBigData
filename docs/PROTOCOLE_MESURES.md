# Protocole de mesure

Rédigé avant l'exécution des mesures.

- **Matériel** : un seul PC portable (détails dans `evidence/machine.txt`). Toute la plateforme et le poste de travail partagent ce processeur : les chiffres comparent des solutions entre elles, ils ne prédisent pas un cluster.
- **Répétitions** : 3 au minimum par cas. On rapporte la médiane, le minimum et le maximum.
- **Échauffement** : une exécution non comptée avant chaque série Spark, pour écarter la compilation JIT et le premier chargement des métadonnées.
- **Isolement** : les bancs s'exécutent l'un après l'autre. MapReduce et Spark ont été comparés avec le streaming actif. Le banc de stockage a été fait streaming, Hive et YARN arrêtés : une première tentative avait saturé la mémoire de la machine et a été écartée.
- **Stockage** : même contenu (`web_access`) en texte brut, en Parquet non partitionné et en Iceberg partitionné par jour. Deux requêtes : agrégat sur une journée, agrégat sur toute la période.
- **MapReduce contre Spark** : même comptage par source et par jour, sur les mêmes fichiers HDFS, soumission comprise. MapReduce est mesuré avec et sans combiner.
- **Latence** : du dernier `ingest_time` ayant contribué au premier déclenchement jusqu'à `first_detected_at`. Horloge unique, puisque tout tourne sur la même machine.
- **Débit** : charge constante par paliers de 45 secondes, sur des topics et un keyspace séparés, un seul job actif. Le plafond de messages par micro-lot, 60 000 en service, est porté à 200 000 pour mesurer la limite du job et non celle du réglage. Deux passages : le premier (`debit_passe1.json`) a soutenu ses trois paliers, le second (`debit.json`) en ajoute donc un à 32 000 événements par seconde. Critère révisé le 28 décembre après un premier passage : le retard Kafka vaut zéro tant que le micro-lot n'atteint pas son plafond, puisqu'il prend tout ce qui est disponible. Un palier est soutenu si le débit visé est atteint et si l'attente p95 du dernier quart ne dépasse pas celle du troisième quart de plus de 25 % et 500 ms.
- **Détection** : règles fixées a priori. Une correction a été faite après avoir vu les alertes de l'historique, sans lire la vérité terrain : l'ajout du troisième quartile dans la dispersion (voir `DECISIONS.md`, D-14). Découpage chronologique : apprentissage sur 42 jours, test sur les jours restants.
