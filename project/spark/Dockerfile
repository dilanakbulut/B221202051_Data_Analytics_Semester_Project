# Spark 4.0.1 (Scala 2.13, Java 17, Python 3) ve Kafka connector jar dosyaları imaja dahildir;
# böylece container'lar çalışırken Maven'dan hiçbir şey indirmeden başlar.
FROM apache/spark:4.0.1-python3

USER root

ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar

# numpy, pyspark.ml için gereklidir; psycopg2 sonuçları PostgreSQL'e yazar.
RUN pip install --no-cache-dir numpy==2.2.6 psycopg2-binary==2.9.10

ENV PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3 \
    PATH=/opt/spark/bin:$PATH
WORKDIR /app
COPY spark/*.py /app/
