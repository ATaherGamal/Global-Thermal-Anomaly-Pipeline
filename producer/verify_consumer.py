"""Read the topic from the beginning and check that the data arrived intact."""
import collections
import json
import sys

from kafka import KafkaConsumer

import kafka_config as cfg

REQUIRED = {'event_id', 'latitude', 'longitude', 'acq_date', 'acq_time', 'confidence', 'frp'}


def main():
    consumer = KafkaConsumer(
        cfg.TOPIC_NAME,
        bootstrap_servers=cfg.BOOTSTRAP_SERVERS,
        group_id='verify-' + cfg.TOPIC_NAME,
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    )

    count, bad, ids = 0, 0, set()
    per_partition = collections.Counter()
    for msg in consumer:
        count += 1
        per_partition[msg.partition] += 1
        if not REQUIRED.issubset(msg.value):
            bad += 1
        ids.add(msg.value.get('event_id'))
    consumer.close()

    print(f'messages read      : {count}')
    print(f'unique event_ids   : {len(ids)}')
    print(f'missing fields     : {bad}')
    print(f'per partition      : {dict(sorted(per_partition.items()))}')

    if count == 0:
        print('FAIL: topic is empty')
        return 1
    if bad:
        print('FAIL: some messages are missing fields')
        return 1
    if count != len(ids):
        print('FAIL: duplicates found in the topic')
        return 1
    print('OK')
    return 0


if __name__ == '__main__':
    sys.exit(main())
