"""NASA FIRMS -> Kafka producer.

Fetches the latest fire detections, skips ones already sent, publishes the rest
to Kafka, and records an event id only after the broker confirmed the write.
Exit code is 0 on success and 1 on any failure (so Airflow can mark the task failed).
"""
import argparse
import hashlib
import json
import logging
import os
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError

import kafka_config as cfg
from firms_client import FirmsError, fetch_fires

BASE_DIR = Path(os.getenv('PIPELINE_DIR', Path(__file__).resolve().parent.parent))
LOG_DIR = BASE_DIR / 'logs'
STATE_DIR = BASE_DIR / 'state'
SENT_IDS_FILE = STATE_DIR / 'sent_ids.txt'

log = logging.getLogger('producer')


def setup_logging():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
        handlers=[
            RotatingFileHandler(LOG_DIR / 'producer.log', maxBytes=5_000_000, backupCount=3),
            logging.StreamHandler(),
        ],
    )


def make_event_id(rec):
    """Stable id of one detection. acq_time is zero-padded so 52 == 0052."""
    acq_time = str(rec['acq_time']).zfill(4)
    parts = (rec['latitude'], rec['longitude'], rec['acq_date'], acq_time,
             rec['satellite'], rec['instrument'])
    raw = '|'.join(str(p) for p in parts)
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]


def partition_key(rec):
    """Lat/lon grid cell (0.1 degree): same area -> same partition, in order."""
    return f"{round(float(rec['latitude']), 1)}_{round(float(rec['longitude']), 1)}"


def load_sent_ids():
    if not SENT_IDS_FILE.exists():
        return set()
    return {line.strip() for line in SENT_IDS_FILE.read_text().splitlines() if line.strip()}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description='NASA FIRMS -> Kafka producer')
    parser.add_argument('--csv', help='send the rows of a local FIRMS CSV file instead of '
                                      'calling the NASA API (e.g. sample_data/nasa_fires_5days.csv)')
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    setup_logging()
    try:
        if args.csv:
            df = pd.read_csv(args.csv)
            log.info('Loaded %d rows from %s (offline mode, NASA API not called)', len(df), args.csv)
        else:
            df = fetch_fires()
    except (FirmsError, OSError, pd.errors.ParserError) as e:
        log.error('Could not load data: %s', e)
        return 1
    df = df.astype(object).where(df.notna(), None)  # NaN is not valid JSON

    try:
        producer = KafkaProducer(
            bootstrap_servers=cfg.BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8'),
            **cfg.PRODUCER_CONFIG,
        )
    except KafkaError as e:
        log.error('Cannot connect to Kafka at %s: %s', cfg.BOOTSTRAP_SERVERS, e)
        return 1

    sent_ids = load_sent_ids()
    pending, skipped = [], 0
    for rec in df.to_dict('records'):
        eid = make_event_id(rec)
        if eid in sent_ids:
            skipped += 1
            continue
        rec['event_id'] = eid
        future = producer.send(cfg.TOPIC_NAME, key=partition_key(rec), value=rec)
        pending.append((eid, future))
    producer.flush()

    acked = failed = 0
    with SENT_IDS_FILE.open('a') as f:
        for eid, future in pending:
            try:
                future.get(timeout=10)  # raises if the broker did not confirm
                f.write(eid + '\n')     # remember the id only after confirmation
                acked += 1
            except KafkaError as e:
                failed += 1
                log.error('Send failed for %s: %s', eid, e)
    producer.close()

    log.info("Done: %d sent, %d duplicates skipped, %d failed (topic '%s')",
             acked, skipped, failed, cfg.TOPIC_NAME)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
