FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && \
    apt-get install -y default-jdk scala wget vim software-properties-common \
    python3 python3-pip curl unzip libpq-dev build-essential libssl-dev libffi-dev python3-dev && \
    apt-get clean

RUN wget https://archive.apache.org/dist/spark/spark-3.5.0/spark-3.5.0-bin-hadoop3.tgz && \
    tar xvf spark-3.5.0-bin-hadoop3.tgz && \
    mv spark-3.5.0-bin-hadoop3/ /usr/local/spark && \
    ln -s /usr/local/spark /spark && \
    rm spark-3.5.0-bin-hadoop3.tgz

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV SPARK_HOME=/usr/local/spark
ENV PYSPARK_PYTHON=python3
ENV PATH=$PATH:$JAVA_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin

ENV PYSPARK_SUBMIT_ARGS='--packages io.delta:delta-spark_2.12:3.0.0 pyspark-shell'

WORKDIR /app
COPY . /app

RUN pip3 install --upgrade pip && \
    pip3 install markupsafe cryptography cython numpy && \
    pip3 install -r requirements.txt