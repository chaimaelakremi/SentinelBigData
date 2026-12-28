# Image unique pour Spark (maître, workers, drivers) et pour la passerelle batch.
# Tous les JAR sont préchargés : la plateforme démarre sans accès à Internet.
FROM apache/hive:4.0.1 AS hive
FROM bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 AS hadoop
FROM eclipse-temurin:8u432-b06-jdk AS jdk8
FROM maven:3.9.9-eclipse-temurin-8 AS mr
WORKDIR /build
COPY mapreduce/pom.xml .
RUN mvn -q -B dependency:go-offline
COPY mapreduce/src ./src
RUN mvn -q -B package

FROM apache/spark:3.5.3-python3
USER root
ENV MVN=https://repo1.maven.org/maven2
RUN set -e; cd /opt/spark/jars; \
    for p in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.1/spark-cassandra-connector-assembly_2.12-3.5.1.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; \
    do wget -q "$MVN/$p" || curl -fsSLO "$MVN/$p"; done; ls iceberg* spark-cassandra* kafka-clients* postgresql*
# Le metastore Hive 4 ne connaît plus l'appel get_table du client Hive 2.3 livré avec Spark :
# on remplace uniquement le client du metastore et Thrift. hive-common reste en 2.3.9, car Iceberg 1.6.1
# lit encore la constante METASTOREURIS, renommée dans Hive 4.
RUN rm -f /opt/spark/jars/hive-metastore-* /opt/spark/jars/libthrift-*
COPY --from=hive /opt/hive/lib/hive-standalone-metastore-common-4.0.1.jar /opt/hive/lib/libthrift-0.16.0.jar /opt/spark/jars/
# Passerelle batch : client Hadoop 3.2.1, JDK 8 (celui des NodeManagers) et Sqoop.
COPY --from=hadoop /opt/hadoop-3.2.1 /opt/hadoop-3.2.1
COPY --from=jdk8 /opt/java/openjdk /opt/java8
RUN set -e; cd /opt; curl -fsSL https://archive.apache.org/dist/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz | tar xz; \
    mv sqoop-1.4.7.bin__hadoop-2.6.0 sqoop; cd sqoop/lib; \
    curl -fsSLO $MVN/commons-lang/commons-lang/2.6/commons-lang-2.6.jar; \
    cp /opt/spark/jars/postgresql-42.7.4.jar .
COPY --from=mr /build/target/event-count.jar /opt/jobs/event-count.jar
RUN pip install --no-cache-dir pyyaml==6.0.2 cassandra-driver==3.29.2 pytest==8.3.4 numpy==1.24.4 pandas==2.0.3
ENV PATH=/opt/spark/bin:/opt/hadoop-3.2.1/bin:/opt/sqoop/bin:$PATH \
    HADOOP_CONF_DIR=/opt/hadoop-conf HADOOP_HOME=/opt/hadoop-3.2.1 HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1 \
    HADOOP_COMMON_HOME=/opt/hadoop-3.2.1 HADOOP_HDFS_HOME=/opt/hadoop-3.2.1 \
    SPARK_HOME=/opt/spark PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/app/spark \
    PYTHONUNBUFFERED=1
WORKDIR /app
