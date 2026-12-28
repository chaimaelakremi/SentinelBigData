# Airflow au-dessus de l'image Spark : les tâches exécutent les mêmes scripts que `make batch`,
# sans monter la socket Docker dans un conteneur.
# google-re2 est ramené à 1.1 : la version épinglée par Airflow ne se compile plus sous Python 3.8 (en-têtes Abseil absents).
FROM sentinel-lake/spark:1.0
USER root
RUN pip install --no-cache-dir --upgrade "pip==24.0" \
 && curl -fsSL https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.8.txt \
    | sed 's/^google-re2==.*/google-re2==1.1/' > /tmp/contraintes.txt \
 && pip install --no-cache-dir --only-binary google-re2 "apache-airflow==2.10.4" psycopg2-binary==2.9.9 --constraint /tmp/contraintes.txt
