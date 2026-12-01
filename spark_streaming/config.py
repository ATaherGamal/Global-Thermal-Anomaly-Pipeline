"""Configuration settings for the NASA FIRMS Spark Structured Streaming job."""
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class StreamingConfig:
    # Kafka settings (localhost:9092 on host, kafka:29092 inside Docker network)
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "nasa-fires")
    kafka_starting_offsets: str = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")

    # PostgreSQL warehouse settings
    pg_host: str = os.getenv("POSTGRES_HOST", "localhost")
    pg_port: int = int(os.getenv("POSTGRES_PORT", "5433"))
    pg_db: str = os.getenv("POSTGRES_DB", "fire_warehouse")
    pg_user: str = os.getenv("POSTGRES_USER", "fire_user")
    pg_password: str = os.getenv("POSTGRES_PASSWORD", "fire_password")

    # Egypt bounding box (matches FIRMS_AREA=24.5,21.5,37,32)
    min_lat: float = float(os.getenv("EGYPT_MIN_LAT", "21.5"))
    max_lat: float = float(os.getenv("EGYPT_MAX_LAT", "32.0"))
    min_lon: float = float(os.getenv("EGYPT_MIN_LON", "24.5"))
    max_lon: float = float(os.getenv("EGYPT_MAX_LON", "37.0"))

    # Watermark & windowing settings
    watermark_delay: str = os.getenv("SPARK_WATERMARK_DELAY", "2 hours")
    window_duration: str = os.getenv("SPARK_WINDOW_DURATION", "1 hour")
    processing_trigger: str = os.getenv("SPARK_TRIGGER_INTERVAL", "30 seconds")
    trigger_available_now: bool = os.getenv("SPARK_AVAILABLE_NOW", "false").lower() == "true"

    # Anomaly detection thresholds
    high_frp_threshold: float = float(os.getenv("ALERT_HIGH_FRP", "10.0"))
    cluster_count_threshold: int = int(os.getenv("ALERT_CLUSTER_FIRE_COUNT", "5"))
    cluster_avg_frp_threshold: float = float(os.getenv("ALERT_CLUSTER_AVG_FRP", "15.0"))

    # Spark & checkpoint paths
    app_name: str = os.getenv("SPARK_APP_NAME", "NasaFireRadarStreaming")
    checkpoint_dir: str = os.getenv("SPARK_CHECKPOINT_DIR", "./spark_streaming/checkpoints")
    spark_master: str = os.getenv("SPARK_MASTER", "local[*]")

    @property
    def pg_dsn(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )
