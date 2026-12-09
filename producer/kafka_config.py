"""Central Kafka settings. Everything can be overridden with environment variables."""
import os

# localhost:9092 when running from the host machine,
# kafka:29092 inside the docker-compose network (set in docker-compose.yaml).
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'nasa-fires')
NUM_PARTITIONS = int(os.getenv('KAFKA_PARTITIONS', '3'))
# 1 because the local setup has a single broker; use 3 on a 3-broker cluster.
REPLICATION_FACTOR = int(os.getenv('KAFKA_REPLICATION', '1'))
RETENTION_MS = int(os.getenv('KAFKA_RETENTION_MS', str(7 * 24 * 3600 * 1000)))  # 7 days

PRODUCER_CONFIG = {
    'acks': 'all',                               # wait for broker confirmation
    'retries': 5,                                # retry transient errors
    'linger_ms': 50,                             # small batching window
    'compression_type': 'gzip',
    'max_in_flight_requests_per_connection': 1,  # keep ordering on retries
}
