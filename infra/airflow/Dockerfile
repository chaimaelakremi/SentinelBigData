# Airflow au-dessus de l'image Spark : les tâches exécutent les mêmes scripts que `make batch`,
# sans monter la socket Docker dans un conteneur.
FROM sentinel-lake/spark:1.0
USER root
RUN pip install --no-cache-dir --upgrade "pip==24.0" && pip install --no-cache-dir "apache-airflow==2.10.4" psycopg2-binary==2.9.9 \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.8.txt
