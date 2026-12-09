# Global Thermal Anomaly Pipeline: how the project works

This document follows one fire detection from NASA's satellite feed to the FireRadar dashboard. It covers every part of the project, says which branch each part lives on, and uses screenshots from a real run.

## 1. The big picture

NASA's FIRMS service publishes thermal anomalies (likely fires) seen by the VIIRS instrument on polar-orbiting satellites, usually within about 3 hours of the satellite pass. The pipeline pulls those detections every hour, streams them through Kafka, cleans and aggregates them with Spark, stores them in a PostgreSQL warehouse, and shows them on a dashboard with hotspot levels and alerts.

```mermaid
flowchart LR
    A[NASA FIRMS API<br/>VIIRS NRT CSV] -->|hourly, Airflow DAG| B[producer.py<br/>dedup + event_id]
    B -->|JSON, key = 0.1° grid cell| C[(Kafka topic<br/>nasa-fires, 3 partitions)]
    C --> D[Spark Structured Streaming<br/>clean · window · alert]
    D -->|idempotent upserts| E[(PostgreSQL warehouse<br/>fire_detections<br/>regional_metrics<br/>fire_alerts)]
    E --> F[analytics.sql<br/>12 views]
    F --> G[FireRadar HTML dashboard<br/>+ Power BI report]
```

| Stage | What it does | Branch | Author |
|---|---|---|---|
| 0. Exploration | Notebook that calls the FIRMS API, profiles and cleans one day of world data | `feature/nasa-firms-data-ingestion` | nourhanemuhamed55 |
| 1. Ingestion | FIRMS client, Kafka producer with deduplication, Airflow DAG, Docker stack, offline CSV mode | `feature/kafka-airflow-ingestion` (this branch) | Ahmad Taher ElFeky |
| 2. Stream processing + warehouse | Spark job reading Kafka, PostgreSQL schema, alert rules | `feature/spark-streaming-warehouse` | ahmedhussein1328 |
| 3. Analytics + dashboard | SQL views, FireRadar HTML dashboard, Power BI report, docs and tests | `feature/analytics-dashboard` | nourhanemuhamed55 |

`main` holds only the initial commit. Every stage is on its own feature branch, so nothing reaches `main` until it has been reviewed.

## 2. Stage 0: exploring the data (notebook)

`data-ingestion/notebooks/nasa_firms_data_ingestion.ipynb` was the first contact with the API. It:

1. reads the key from `.env` (`NASA_FIRMS_MAP_KEY`) and calls `.../api/area/csv/{key}/VIIRS_SNPP_NRT/world/1`, which returns 49,481 detections for one day worldwide;
2. profiles the data: types, missing values, coordinate ranges, negative FRP, day/night and confidence values;
3. checks for duplicates on `latitude, longitude, acq_date, acq_time, satellite, instrument`;
4. builds a proper UTC timestamp by zero-padding `acq_time` (`52` becomes `00:52`);
5. saves `data/raw/fires_raw.csv` and `data/processed/fires_clean.csv`.

Two findings from the notebook became rules for the rest of the pipeline. First, `acq_time` must be zero-padded. Second, a detection is identified by its position, time, satellite and instrument. The producer's `event_id` and Spark's `event_timestamp` both rely on these rules.

## 3. Stage 1: ingestion into Kafka (this branch)

The ingestion stage turns the notebook's one-off pull into a scheduled, fault-tolerant service.

### Components

| File | Role |
|---|---|
| `producer/firms_client.py` | Calls FIRMS for `FIRMS_SOURCE` / `FIRMS_AREA` / `FIRMS_DAY_RANGE` (default VIIRS S-NPP, Egypt box, 5 days). Retries HTTP 429/5xx, network errors and non-CSV replies 3 times with back-off. |
| `producer/kafka_config.py` | One place for all Kafka settings; everything can be overridden by environment variables. |
| `producer/create_topics.py` | Creates `nasa-fires` (3 partitions, 7-day retention) if it does not exist. Auto topic creation is off on the broker. |
| `producer/producer.py` | Fetches, deduplicates, publishes and confirms each detection. `--csv <file>` replays a local export instead of calling NASA. |
| `producer/verify_consumer.py` | Reads the topic back and checks count, fields and duplicate ids. |
| `dags/nasa_fire_dag.py` | Airflow DAG `nasa_fire_kafka_ingestion`: `create_topic >> run_nasa_fire_producer`, hourly, 2 retries. |
| `docker-compose.yaml`, `Dockerfile` | Airflow 3 (Celery), Redis, Postgres for Airflow metadata, Zookeeper, Kafka, Kafka UI. |
| `sample_data/` | 464 Egypt detections from 27 to 31 Oct 2026, for offline tests. |
| `tests/test_producer.py` | Unit tests for `event_id` and the partition key. |

### How one run works

1. **Fetch.** `fetch_fires()` downloads the last 5 days. With hourly runs and a 5-day window, about 99% of each download has been seen before.
2. **Identify.** Each row gets `event_id` = first 16 hex characters of SHA-256 over `lat | lon | acq_date | acq_time (4 digits) | satellite | instrument`.
3. **Deduplicate.** Ids already listed in `state/sent_ids.txt` are skipped.
4. **Publish.** New rows go to `nasa-fires` as JSON. The message key is the 0.1° grid cell (`"27.2_31.0"`), so one area always goes to the same partition, in order. The producer uses `acks=all`, retries, one in-flight request (to keep ordering) and gzip.
5. **Confirm.** An id is written to `sent_ids.txt` only after the broker acknowledges the message. If a send fails, the id is not stored and the row is retried on the next run, so nothing is lost silently.
6. **Report.** The run logs fetched / sent / skipped / failed counts to `logs/producer.log` and exits with code 1 on any failure, so Airflow marks the task failed and retries it.

### Orchestration: Airflow

![Airflow home page: all components healthy](images/01-airflow-health.png)

The Airflow home page shows the stack is healthy. The **MetaDatabase, Scheduler, Triggerer and Dag Processor** checks are all green, and there is **1 active DAG** (`nasa_fire_kafka_ingestion`), 0 failed and 0 running. The 128 pool slots are free.

![Airflow history: 2 successful DAG runs, 4 successful task instances](images/02-airflow-dag-runs.png)

The history panel shows **2 DAG runs, both successful**, and **4 task instances, all successful**. Each run executes two tasks (`create_topic`, then `run_nasa_fire_producer`), so 2 runs × 2 tasks = 4 task instances. There are no asset events because the DAG runs on a time schedule (`@hourly`), not on data assets.

### Message bus: Kafka

![Kafka UI: one healthy local cluster](images/03-kafka-ui.png)

Kafka UI (http://localhost:8081) shows the single local cluster **online**: Kafka 3.6, 1 broker. The **2 topics** are `nasa-fires` and Kafka's internal `__consumer_offsets`. The **53 partitions** are the 3 partitions of `nasa-fires` plus the 50 partitions Kafka creates by default for `__consumer_offsets`. Production and consumption read 0 bytes because the page shows the current byte rate, and nothing was being sent at that moment. Open *Topics → nasa-fires → Messages* to see the stored detections.

### The contract with the next stage

Each Kafka message is one detection in UTF-8 JSON:

```json
{
  "latitude": 27.16765, "longitude": 31.01287,
  "bright_ti4": 308.2, "scan": 0.7, "track": 0.75,
  "acq_date": "2026-10-27", "acq_time": 52,
  "satellite": "N", "instrument": "VIIRS", "confidence": "n",
  "version": "2.0NRT", "bright_ti5": 287.79, "frp": 2.54, "daynight": "N",
  "event_id": "b3e4477418c87ea6"
}
```

`acq_time` is an unpadded HHMM integer, and `event_id` is the unique key. Bootstrap servers are `localhost:9092` from the host and `kafka:29092` inside Docker.

## 4. Stage 2: stream processing and the warehouse

*Branch `feature/spark-streaming-warehouse`, by ahmedhussein1328.*

`spark_streaming/streaming_job.py` is a PySpark Structured Streaming job. It subscribes to `nasa-fires` and runs two streaming queries:

1. **Clean** (`transformations.parse_and_clean_events`). It parses the JSON with a fixed schema, zero-pads `acq_time`, and builds a UTC `event_timestamp`. It drops rows with null or NaN coordinates and keeps only rows inside the configured bounding box. It then adds `region_grid` (the same 0.1° key the producer uses) and deduplicates on `event_id` under a 2-hour watermark. This is a second safety net after the producer's own deduplication.
2. **Aggregate** (`compute_regional_metrics`). For 1-hour tumbling windows per `region_grid`, it computes `fire_count`, `avg_frp` and `max_bright_ti4`.
3. **Alert.**
   - `HIGH_FRP_HIGH_CONFIDENCE`: a single high-confidence detection with FRP > 10 MW (CRITICAL if ≥ 30 MW).
   - `CLUSTER_SPIKE`: a window with ≥ 5 detections or average FRP ≥ 15 MW in one cell (CRITICAL if ≥ 10 detections).
4. **Write** (`postgres_sink.py`). Each micro-batch is upserted with `INSERT ... ON CONFLICT DO UPDATE`, so replays after a restart do not create duplicates. Checkpoints keep track of the Kafka offsets.

The warehouse (`db/init.sql`, PostgreSQL 16 on `localhost:5433`) has three tables:

| Table | Grain | Key |
|---|---|---|
| `fire_detections` | one cleaned detection | `event_id` |
| `regional_metrics` | one 1-hour window per grid cell | `(window_start, window_end, region_grid)` |
| `fire_alerts` | one alert | `alert_id` |

The job runs continuously (`docker compose --profile streaming up -d spark-streaming`) or as a one-shot catch-up (`--once`).

## 5. Stage 3: analytics and the FireRadar dashboard

*Branch `feature/analytics-dashboard`, by nourhanemuhamed55.*

`Fire_Radar_Final/analytics.sql` builds 12 views in an `analytics` schema on top of the warehouse tables: KPIs, daily trend with a 7-day average, hourly pattern, hotspot grid, region change, alerts, data quality and pipeline health. It also includes 14 stand-alone KPI queries. Rolling windows such as "last 24 h" are anchored on the latest detection, not on the wall clock, so the dashboard stays meaningful if the NASA feed is late.

The views feed two front ends: an offline HTML dashboard (`Dashboard/NASA_FireRadar_Dashboard.html`) and a Power BI report (`PowerBI_Dashboard.pbix`). The screenshots below are from the HTML dashboard, using real FIRMS VIIRS (NOAA-20) data for **Africa, 5 to 9 Dec 2026**.

### Overview: KPIs, trend and hotspot levels

![FireRadar overview: KPI cards, detections per day, grid cells by hotspot level](images/04-fireradar-overview.png)

- **KPI cards.**
  - **43,739** detections in the last 24 h, out of **142,080** in the whole window.
  - Strongest fire: **817.79 MW** of fire radiative power (FRP). Average per detection: 8.28 MW.
  - **21,308** active 0.1° grid cells. **3,478** alerts are CRITICAL.
  - **18.3%** of detections were at night. Only 4.3% were high confidence.
- **Detections per day.** Daily counts (solid line) against the 7-day average (dotted). Activity peaks at **38,952 on 8 Dec**. The hollow last point (9 Dec) is a partial day, because the data stops at the last satellite pass, so its lower value is not a real drop.
- **Grid cells by hotspot level.** Each active cell is ranked from its last 7 days:
  - **Critical** (4,540 cells): ≥ 10 detections or max FRP ≥ 30 MW.
  - **High** (5,434): ≥ 5 detections or max FRP ≥ 10 MW.
  - **Moderate** (5,504): ≥ 2 detections.
  - **Low** (5,830): 1 detection.

### Fire power, time of day, map and top cells

![FireRadar: FRP classes, hourly pattern, map of Africa, top hotspot cells](images/05-fireradar-charts-map.png)

- **Detections by fire power.** Most detections are small: 72,437 are under 5 MW and 40,358 are 5 to 10 MW. 23,818 are High (10 to 30 MW) and 5,467 are Extreme (≥ 30 MW). The 10 and 30 MW bands match the Spark alert thresholds.
- **Detections by hour of day (UTC).** There are two clusters. A large day pass around 10:00 to 14:00 UTC (orange) and a smaller night pass around 22:00 to 02:00 UTC (blue). This is the orbit of a polar satellite crossing the equator in the early afternoon and after midnight, not a daily cycle of fire activity.
- **Where the fires are.** Detections are grouped into 0.25° cells (about 28 km). Bubble size is total FRP, and colour is the strongest detection in the cell. Fire activity is concentrated in the Sahel and Central African savanna belt, as expected for the December dry season north of the equator.
- **Top 12 hotspot cells.** Cells are ranked by total FRP over the window. The leader, `-1.4_29.2`, had 427 detections and 7,316 MW in total. The strongest single detection in the table is 457.87 MW in cell `8.8_31.7`.

### Alerts

![FireRadar alerts: most recent cluster-spike alerts](images/06-fireradar-alerts.png)

The alerts panel lists the 12 most recent of **14,104** alerts raised by the Spark rules. All the alerts shown are `CLUSTER_SPIKE` with severity HIGH. Each one meets one of the two cluster conditions: at least 5 detections in one cell within one hour (for example `10.0_-8.4`: 7 detections), or an average FRP of at least 15 MW (for example `10.1_-12.8`: 3 detections averaging 55.24 MW). The message text is the `alert_message` column written by `postgres_sink.py`.

## 6. Running the whole thing

```bash
# 1. configuration
cp .env.example .env          # set FERNET_KEY and FIRMS_MAP_KEY

# 2. ingestion stack (this branch)
docker compose build && docker compose up -d
#    Airflow  http://localhost:8080  (airflow / airflow) -> unpause nasa_fire_kafka_ingestion
#    Kafka UI http://localhost:8081
#    no key yet? python3 producer/producer.py --csv sample_data/nasa_fires_5days.csv

# 3. stream processing (spark-streaming-warehouse branch)
docker compose --profile streaming up -d --build spark-streaming

# 4. analytics (analytics-dashboard branch)
psql -h localhost -p 5433 -U fire_user -d fire_warehouse -f Fire_Radar_Final/analytics.sql
#    then export the views and refresh the dashboards (see Fire_Radar_Final/00_README_FIRST.md)
```

## 7. Known gaps and next steps

- **Region.** The producer and the Spark bounding box default to **Egypt** (`FIRMS_AREA=24.5,21.5,37,32`, `EGYPT_MIN_LAT`, …). The dashboard shows **Africa**. To run Africa live, set `FIRMS_AREA=-18,-35,52,38` for the producer and the matching `EGYPT_*` bounds for Spark. Otherwise Spark will filter out every row outside Egypt.
- **Satellite.** The dashboard data is NOAA-20 (`VIIRS_NOAA20_NRT`), because S-NPP returned no rows for Africa on 9 Dec. The producer default is `VIIRS_SNPP_NRT`. Change it with `FIRMS_SOURCE`.
- **How the dashboard data was produced.** As the dashboard README states, the Africa warehouse was filled by a Python port of the Spark job from a CSV download, not by a live Kafka → Spark run. The Airflow and Kafka screenshots come from the live ingestion stack. An end-to-end live run on Africa is the next milestone.
- **Merging.** `feature/spark-streaming-warehouse` contains its own copy of the producer files (with Windows line endings) in an unrelated history. Merge this branch into `main` first, then rebase the Spark branch on `main` and keep its Spark, `db/` and compose additions. Doing so resolves the duplicated files in one place.
- **Secrets.** Never commit `.env`. Rotate any FIRMS key that has been shared in chat.
