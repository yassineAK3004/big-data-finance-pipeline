# Image Airflow custom — ajout de Java 17 (requis par PySpark)
FROM apache/airflow:2.8.1-python3.11

USER root

# Java 17 — nécessaire pour PySpark (driver local)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       openjdk-17-jdk-headless \
       netcat-openbsd \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

# Dépendances Python
RUN pip install --no-cache-dir \
    "yfinance>=0.2.58" \
    pandas==2.2.0 \
    numpy==1.26.4 \
    pyspark==3.5.0 \
    pyhive==0.7.0 \
    thrift==0.16.0 \
    thrift-sasl==0.4.3 \
    requests==2.31.0 \
    apache-airflow-providers-apache-spark==4.7.1

