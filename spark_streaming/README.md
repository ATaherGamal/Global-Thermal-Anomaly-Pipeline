# NASA FIRMS Spark Structured Streaming Pipeline

Consumes near-real-time fire detection events from the Kafka topic `nasa-fires`, cleans and validates coordinates, computes 1-hour regional fire aggregations, detects fire anomalies, and writes results idempotently to PostgreSQL (`postgres-warehouse`).

## Architecture & Files

```text
Kafka (`nasa-fires`)
   └── streaming_job.py
         ├── config.py           (Kafka, PostgreSQL, Egypt bbox, window & alert thresholds)
         ├── transformations.py  (JSON schema, UTC timestamping, bbox validation, dedup, 1h windows, alerts)
         └── postgres_sink.py    (foreachBatch idempotent PostgreSQL upserts via psycopg2)
                ├── fire_detections
                ├── regional_metrics
                └── fire_alerts
```

| File | Purpose |
|---|---|
| `streaming_job.py` | Spark Structured Streaming entry point (`--once` for batch drain, default continuous micro-batching) |
| `config.py` | Environment-driven configuration dataclass |
| `transformations.py` | Schema parsing, UTC `event_timestamp`, Egypt bounds (`21.5–32.0` lat, `24.5–37.0` lon), watermarked deduplication, `region_grid` (`lat_lon` at 0.1°), 1h windows, and anomaly rules |
| `postgres_sink.py` | Idempotent `ON CONFLICT DO UPDATE` batch writers for all 3 warehouse tables |
| `requirements.txt` | Python dependencies (`pyspark==3.5.3`, `psycopg2-binary>=2.9.9`) |
| `Dockerfile` | Python 3.11 + OpenJDK 17 image with pre-cached Kafka and PostgreSQL Spark JARs |

## Stream Processing & Anomaly Rules

1. **Timestamp & Validation**: Zero-pads `acq_time` (e.g., `52` -> `0052`), combines with `acq_date` into UTC `event_timestamp`, drops nulls/NaNs, and filters to Egypt's bounding box (`21.5 <= latitude <= 32.0`, `24.5 <= longitude <= 37.0`).
2. **Deduplication & Grid**: Deduplicates on `event_id` with a `2 hours` watermark and computes `region_grid` rounded to 1 decimal place (e.g., `"27.2_31.0"`).
3. **1-Hour Window Aggregations**: Computes `fire_count`, `avg_frp`, and `max_bright_ti4` per `(window_start, window_end, region_grid)`.
4. **Fire Alerts (`fire_alerts`)**:
   - `HIGH_FRP_HIGH_CONFIDENCE`: Individual detection with `confidence = 'h'` and `frp > 10.0` MW (`CRITICAL` if `frp >= 30.0`).
   - `CLUSTER_SPIKE`: 1-hour regional window with `fire_count >= 5` or `avg_frp >= 15.0` MW (`CRITICAL` if `fire_count >= 10`).

## How to Run

### Option 1: Docker Compose (Recommended)

Ensure the base stack (`kafka` and `postgres-warehouse`) is running:

```bash
docker compose up -d
```

Build and run continuously in the background:

```bash
docker compose --profile streaming up -d --build spark-streaming
docker compose --profile streaming logs -f spark-streaming
```

Or run a one-shot catch-up pass (`--once`, processes all available Kafka offsets and exits):

```bash
docker compose --profile streaming run --rm spark-streaming --once
```

### Option 2: Standalone (Local Python + Java 17)

Requires Python 3.9–3.12 and Java 17 installed locally:

```bash
pip install -r spark_streaming/requirements.txt
python spark_streaming/streaming_job.py          # continuous streaming
python spark_streaming/streaming_job.py --once   # process available messages and exit
```

Default standalone endpoints target `localhost:9092` (Kafka) and `localhost:5433` (PostgreSQL). Override via `KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD`.

## Power BI / BI Connection Details (PostgreSQL Warehouse)

Use the PostgreSQL connector in Power BI Desktop (`Get Data -> Database -> PostgreSQL database`):

| Setting | Value (From Host / Power BI) | Value (Inside Docker Network) |
|---|---|---|
| **Server** | `localhost:5433` | `postgres-warehouse:5432` |
| **Database** | `fire_warehouse` | `fire_warehouse` |
| **Authentication** | Database | Database |
| **Username** | `fire_user` | `fire_user` |
| **Password** | `fire_password` | `fire_password` |

### Target Tables

- **`fire_detections`**: Cleaned, deduplicated individual fire events (`event_id` PK, `latitude`, `longitude`, `bright_ti4`, `bright_ti5`, `scan`, `track`, `event_timestamp`, `satellite`, `instrument`, `confidence`, `version`, `frp`, `daynight`, `region_grid`, `ingested_at`).
- **`regional_metrics`**: 1-hour windowed aggregations per `region_grid` (`window_start`, `window_end`, `region_grid` PK, `fire_count`, `avg_frp`, `max_bright_ti4`, `updated_at`).
- **`fire_alerts`**: High-severity event and cluster-spike alerts (`alert_id` PK, `alert_type`, `severity`, `event_id`, `region_grid`, `latitude`, `longitude`, `event_timestamp`, `window_start`, `window_end`, `fire_count`, `frp`, `bright_ti4`, `confidence`, `alert_message`, `created_at`).
