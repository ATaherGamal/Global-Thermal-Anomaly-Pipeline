FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Pre-download Kafka & PostgreSQL Spark JARs into /opt/spark-jars during build
RUN python -c "from pyspark.sql import SparkSession; \
    s = SparkSession.builder.master('local[1]').appName('prefetch') \
      .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4') \
      .getOrCreate(); s.stop()" \
    && mkdir -p /opt/spark-jars \
    && cp /root/.ivy2/jars/*.jar /opt/spark-jars/ \
    && rm -rf /root/.ivy2

COPY . /app

ENTRYPOINT ["python", "/app/streaming_job.py"]
