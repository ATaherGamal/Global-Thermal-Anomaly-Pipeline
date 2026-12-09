# NASA FIRMS → Kafka ingestion pipeline

Data Ingestion / Streaming Engineer deliverable. Fetches near-real-time fire detections for Egypt from the NASA FIRMS API and publishes each one exactly once to a Kafka topic, scheduled hourly by Airflow.

> How the whole project fits together (exploration notebook, this ingestion stage, Spark streaming, warehouse and the FireRadar dashboard), with screenshots: [docs/PROJECT_OVERVIEW.md](docs/PROJECT_OVERVIEW.md).

```
NASA FIRMS API --> firms_client.py --> producer.py --> Kafka topic `nasa-fires` --> consumers
                                           ^
                       Airflow DAG (hourly): create_topic >> run_nasa_fire_producer
```

## Project layout

| File | Purpose |
|---|---|
| `producer/firms_client.py` | NASA FIRMS API client (retries, error detection) |
| `producer/kafka_config.py` | All Kafka settings (servers, topic, partitions, producer options) |
| `producer/producer.py` | Fetch, deduplicate, publish, confirm delivery, log |
| `producer/create_topics.py` | Creates the topic with the configured partitions (idempotent) |
| `producer/verify_consumer.py` | Reads the topic and checks count, fields and duplicates |
| `dags/nasa_fire_dag.py` | Airflow DAG, hourly |
| `docker-compose.yaml` | Airflow (Celery) + Zookeeper + Kafka + Kafka UI |
| `tests/test_producer.py` | Unit tests for event id and partition key |
| `sample_data/` | Original CSV exports from the first version of the pipeline, for offline testing |

## How to run

1. Get a MAP_KEY at https://firms.modaps.eosdis.nasa.gov/api/map_key/ and create `.env` from `.env.example`:

   ```
   cp .env.example .env
   python3 -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'   # paste into FERNET_KEY
   # set FIRMS_MAP_KEY
   ```

2. Start the stack:

   ```
   docker compose build
   docker compose up -d
   docker compose ps          # wait until kafka is healthy
   ```

   Airflow UI: http://localhost:8080 (user/password `airflow`) · Kafka UI: http://localhost:8081

3. Run the pipeline by hand from your machine (uses `localhost:9092`):

   ```
   pip install -r requirements.txt pytest
   set -a; source .env; set +a
   python3 producer/create_topics.py
   python3 producer/producer.py
   python3 producer/verify_consumer.py     # must print OK
   ```

4. Or let Airflow do it: unpause `nasa_fire_kafka_ingestion` in the Airflow UI (runs hourly, inside the compose network via `kafka:29092`).

### Offline mode (no MAP_KEY needed)

`sample_data/` holds the CSV files from the original team work (`nasa_fires_5days.csv`, 464 detections from 2026-10-27 to 2026-10-31, and `nasa_fires.csv`, one row). Use them to test Kafka without calling the NASA API; the same deduplication and delivery checks apply:

```
python3 producer/producer.py --csv sample_data/nasa_fires_5days.csv
```

### Tests

```
pytest tests/                                   # unit tests
python3 producer/producer.py                    # run again: must report 0 sent, N duplicates skipped
python3 producer/verify_consumer.py             # message count must not change
docker compose stop kafka && python3 producer/producer.py; echo $?   # must log 'Cannot connect' and exit 1
docker compose start kafka
```

## API (NASA FIRMS)

- Endpoint: `https://firms.modaps.eosdis.nasa.gov/api/area/csv/{MAP_KEY}/{SOURCE}/{AREA}/{DAY_RANGE}`
- Product: `VIIRS_SNPP_NRT` (VIIRS S-NPP near-real-time, about 375 m resolution)
- Area: `24.5,21.5,37,32` (west, south, east, north: Egypt)
- Window: last 5 days (hourly runs overlap heavily, hence the deduplication below)
- All of these can be overridden by the environment variables `FIRMS_SOURCE`, `FIRMS_AREA`, `FIRMS_DAY_RANGE`.

| Field | Meaning |
|---|---|
| `latitude`, `longitude` | Centre of the 375 m pixel |
| `bright_ti4` | Brightness temperature, channel I-4 (Kelvin) |
| `bright_ti5` | Brightness temperature, channel I-5 (Kelvin) |
| `scan`, `track` | Pixel size along scan / track (km) |
| `acq_date`, `acq_time` | Acquisition date (UTC) and time (HHMM UTC, not zero-padded in the CSV) |
| `satellite` | Satellite code (`N` = Suomi NPP) |
| `instrument` | `VIIRS` |
| `confidence` | `l` / `n` / `h` (low / nominal / high) |
| `version` | Processing version (e.g. `2.0NRT`) |
| `frp` | Fire radiative power (MW) |
| `daynight` | `D` day / `N` night |

Error handling: HTTP 429 and 5xx responses, network errors and non-CSV answers (FIRMS returns plain text for a bad key or when the transaction limit is hit) are retried 3 times with exponential back-off (2 s, 4 s). After that a `FirmsError` is raised and the producer exits with code 1, so Airflow marks the task failed and retries it (2 retries, 2 minutes apart).

## Kafka topic

| Setting | Value | Why |
|---|---|---|
| Name | `nasa-fires` | |
| Partitions | 3 | Up to 3 parallel consumers in one consumer group |
| Replication factor | 1 | Single local broker. Use 3 on a 3-broker cluster (`KAFKA_REPLICATION=3`) |
| Retention | 7 days | The API is re-read every hour; old data is not needed in Kafka |
| Auto-create topics | disabled | Topics are created explicitly by `create_topics.py` |
| Message key | `"<lat rounded to 0.1>_<lon rounded to 0.1>"` | Same area always goes to the same partition, in order |
| Value | JSON, one detection | See below |
| Producer options | `acks=all`, `retries=5`, `max_in_flight=1`, gzip | Durable writes, ordering preserved on retries |

Sample message:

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

## Deduplication

Each detection gets an `event_id`: the first 16 hex characters of a SHA-256 over `latitude | longitude | acq_date | acq_time (zero-padded to 4 digits) | satellite | instrument`. Sent ids are stored in `state/sent_ids.txt`. An id is written **only after the broker confirmed the message**, so a failed send is retried on the next run instead of being lost. Consumers can also use `event_id` to be idempotent.

## Logging

`logs/producer.log` (rotating, 5 MB × 3) and the console. Each run logs rows fetched, sent, duplicates skipped and failed. Exit code is 0 on success and 1 on any failure.

## Handover to the Stream Processing engineer

Consume topic `nasa-fires` (bootstrap `localhost:9092` from the host, `kafka:29092` from inside compose). Messages are UTF-8 JSON as shown above. `acq_time` is an integer HHMM without zero padding (`52` means 00:52). Use `event_id` as the unique key.
