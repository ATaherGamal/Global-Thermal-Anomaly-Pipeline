"""PySpark Structured Streaming job for NASA FIRMS fire detections.

Consumes UTF-8 JSON detections from Kafka topic `nasa-fires`, cleans and validates
coordinates, computes 1-hour regional metrics, detects anomalies, and writes results
idempotently to PostgreSQL.
"""
import argparse
import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# Ensure local module imports work regardless of working directory
sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import StreamingConfig
from postgres_sink import make_detections_batch_writer, make_metrics_batch_writer
from transformations import compute_regional_metrics, parse_and_clean_events

SPARK_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "org.postgresql:postgresql:42.7.4",
    ]
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("streaming_job")


def build_spark_session(cfg: StreamingConfig) -> SparkSession:
    """Create a SparkSession configured for UTC timestamps and Kafka/Postgres connectors."""
    builder = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.spark_master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
    )
    # Load pre-bundled JARs if SPARK_JARS_DIR is provided, else resolve via Maven coordinates
    jars_dir = os.getenv("SPARK_JARS_DIR")
    jar_files = sorted(str(p) for p in Path(jars_dir).glob("*.jar")) if jars_dir and Path(jars_dir).is_dir() else []
    if jar_files:
        builder = builder.config("spark.jars", ",".join(jar_files))
    else:
        builder = builder.config("spark.jars.packages", SPARK_PACKAGES)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def run_pipeline(available_now: bool = False) -> None:
    cfg = StreamingConfig()
    if available_now:
        cfg = StreamingConfig(trigger_available_now=True)

    log.info(
        "Starting Spark streaming job (kafka=%s topic=%s -> postgres=%s:%d/%s, available_now=%s)",
        cfg.kafka_bootstrap_servers,
        cfg.kafka_topic,
        cfg.pg_host,
        cfg.pg_port,
        cfg.pg_db,
        cfg.trigger_available_now,
    )

    spark = build_spark_session(cfg)

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.kafka_topic)
        .option("startingOffsets", cfg.kafka_starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    cleaned_events = parse_and_clean_events(raw_kafka_df, cfg)
    regional_metrics = compute_regional_metrics(cleaned_events, cfg)

    trigger_kwargs = (
        {"availableNow": True}
        if cfg.trigger_available_now
        else {"processingTime": cfg.processing_trigger}
    )

    detections_query = (
        cleaned_events.writeStream.queryName("fire_detections_and_event_alerts")
        .outputMode("append")
        .foreachBatch(make_detections_batch_writer(cfg))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_dir, "detections"))
        .trigger(**trigger_kwargs)
        .start()
    )

    metrics_query = (
        regional_metrics.writeStream.queryName("regional_metrics_and_cluster_alerts")
        .outputMode("update")
        .foreachBatch(make_metrics_batch_writer(cfg))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_dir, "metrics"))
        .trigger(**trigger_kwargs)
        .start()
    )

    if cfg.trigger_available_now:
        detections_query.awaitTermination()
        metrics_query.awaitTermination()
        log.info("Finished availableNow streaming run.")
    else:
        spark.streams.awaitAnyTermination()


def main() -> int:
    parser = argparse.ArgumentParser(description="NASA FIRMS Spark Structured Streaming job")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process all currently available Kafka messages and exit (trigger availableNow).",
    )
    args = parser.parse_args()
    run_pipeline(available_now=args.once)
    return 0


if __name__ == "__main__":
    sys.exit(main())
