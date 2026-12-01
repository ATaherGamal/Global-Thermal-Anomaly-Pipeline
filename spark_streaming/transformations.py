"""Schema definitions, data cleaning, window aggregations, and anomaly detection."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from config import StreamingConfig

NASA_FIRE_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
        StructField("bright_ti4", DoubleType(), nullable=True),
        StructField("scan", DoubleType(), nullable=True),
        StructField("track", DoubleType(), nullable=True),
        StructField("acq_date", StringType(), nullable=True),
        StructField("acq_time", IntegerType(), nullable=True),
        StructField("satellite", StringType(), nullable=True),
        StructField("instrument", StringType(), nullable=True),
        StructField("confidence", StringType(), nullable=True),
        StructField("version", StringType(), nullable=True),
        StructField("bright_ti5", DoubleType(), nullable=True),
        StructField("frp", DoubleType(), nullable=True),
        StructField("daynight", StringType(), nullable=True),
        StructField("event_id", StringType(), nullable=True),
    ]
)


def parse_and_clean_events(raw_kafka_df: DataFrame, cfg: StreamingConfig) -> DataFrame:
    """Parse UTF-8 JSON Kafka payloads, build UTC timestamps, validate Egypt bounds, and deduplicate."""
    parsed = (
        raw_kafka_df.selectExpr("CAST(value AS STRING) AS json_payload")
        .select(F.from_json(F.col("json_payload"), NASA_FIRE_SCHEMA).alias("data"))
        .select("data.*")
    )

    # Zero-pad integer acq_time (e.g., 52 -> "0052") and combine with acq_date in UTC
    with_ts = parsed.withColumn(
        "acq_time_padded",
        F.lpad(F.col("acq_time").cast("string"), 4, "0"),
    ).withColumn(
        "event_timestamp",
        F.to_timestamp(
            F.concat_ws(" ", F.col("acq_date"), F.col("acq_time_padded")),
            "yyyy-MM-dd HHmm",
        ),
    )

    cleaned = (
        with_ts.filter(
            F.col("event_id").isNotNull()
            & F.col("latitude").isNotNull()
            & F.col("longitude").isNotNull()
            & F.col("event_timestamp").isNotNull()
            & ~F.isnan(F.col("latitude"))
            & ~F.isnan(F.col("longitude"))
            & (F.col("latitude").between(cfg.min_lat, cfg.max_lat))
            & (F.col("longitude").between(cfg.min_lon, cfg.max_lon))
        )
        .withColumn(
            "region_grid",
            F.format_string(
                "%.1f_%.1f",
                F.round(F.col("latitude"), 1),
                F.round(F.col("longitude"), 1),
            ),
        )
        .drop("acq_date", "acq_time", "acq_time_padded")
    )

    # Watermarked deduplication on event_id (+ event_timestamp so Spark can prune state)
    return cleaned.withWatermark("event_timestamp", cfg.watermark_delay).dropDuplicates(
        ["event_id", "event_timestamp"]
    )


def compute_regional_metrics(events_df: DataFrame, cfg: StreamingConfig) -> DataFrame:
    """Aggregate fire detections into tumbling windows per 0.1-degree region_grid."""
    return (
        events_df.groupBy(
            F.window(F.col("event_timestamp"), cfg.window_duration).alias("w"),
            F.col("region_grid"),
        )
        .agg(
            F.count("*").cast("long").alias("fire_count"),
            F.avg("frp").alias("avg_frp"),
            F.max("bright_ti4").alias("max_bright_ti4"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            F.col("region_grid"),
            F.col("fire_count"),
            F.col("avg_frp"),
            F.col("max_bright_ti4"),
        )
    )


def extract_event_alerts(events_df: DataFrame, cfg: StreamingConfig) -> DataFrame:
    """Flag individual high-confidence, high-FRP detections as fire alerts."""
    return (
        events_df.filter(
            (F.lower(F.col("confidence")) == "h")
            & (F.col("frp").isNotNull())
            & (F.col("frp") > cfg.high_frp_threshold)
        )
        .select(
            F.concat(F.lit("event_"), F.col("event_id")).alias("alert_id"),
            F.lit("HIGH_FRP_HIGH_CONFIDENCE").alias("alert_type"),
            F.when(F.col("frp") >= cfg.high_frp_threshold * 3, F.lit("CRITICAL"))
            .otherwise(F.lit("HIGH"))
            .alias("severity"),
            F.col("event_id"),
            F.col("region_grid"),
            F.col("latitude"),
            F.col("longitude"),
            F.col("event_timestamp"),
            F.lit(None).cast("timestamp").alias("window_start"),
            F.lit(None).cast("timestamp").alias("window_end"),
            F.lit(1).cast("long").alias("fire_count"),
            F.col("frp"),
            F.col("bright_ti4"),
            F.col("confidence"),
            F.format_string(
                "High-confidence fire in grid %s with FRP=%.2f MW (threshold > %.1f MW)",
                F.col("region_grid"),
                F.col("frp"),
                F.lit(cfg.high_frp_threshold),
            ).alias("alert_message"),
        )
    )


def extract_cluster_alerts(metrics_df: DataFrame, cfg: StreamingConfig) -> DataFrame:
    """Flag regional time windows exhibiting unusual cluster spikes or extreme average FRP."""
    return (
        metrics_df.filter(
            (F.col("fire_count") >= cfg.cluster_count_threshold)
            | (F.col("avg_frp") >= cfg.cluster_avg_frp_threshold)
        )
        .select(
            F.concat_ws(
                "_",
                F.lit("cluster"),
                F.col("region_grid"),
                F.date_format(F.col("window_start"), "yyyyMMddHHmm"),
            ).alias("alert_id"),
            F.lit("CLUSTER_SPIKE").alias("alert_type"),
            F.when(F.col("fire_count") >= cfg.cluster_count_threshold * 2, F.lit("CRITICAL"))
            .otherwise(F.lit("HIGH"))
            .alias("severity"),
            F.lit(None).cast("string").alias("event_id"),
            F.col("region_grid"),
            F.lit(None).cast("double").alias("latitude"),
            F.lit(None).cast("double").alias("longitude"),
            F.col("window_end").alias("event_timestamp"),
            F.col("window_start"),
            F.col("window_end"),
            F.col("fire_count"),
            F.col("avg_frp").alias("frp"),
            F.col("max_bright_ti4").alias("bright_ti4"),
            F.lit(None).cast("string").alias("confidence"),
            F.format_string(
                "Fire cluster spike in grid %s: %d detections, avg FRP=%.2f MW",
                F.col("region_grid"),
                F.col("fire_count"),
                F.coalesce(F.col("avg_frp"), F.lit(0.0)),
            ).alias("alert_message"),
        )
    )
