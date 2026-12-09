"""Create the Kafka topic with the configured partitions. Safe to run repeatedly."""
import logging
import sys

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

import kafka_config as cfg

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
log = logging.getLogger('create_topics')


def main():
    try:
        admin = KafkaAdminClient(bootstrap_servers=cfg.BOOTSTRAP_SERVERS)
    except KafkaError as e:
        log.error('Cannot connect to Kafka at %s: %s', cfg.BOOTSTRAP_SERVERS, e)
        return 1
    topic = NewTopic(
        name=cfg.TOPIC_NAME,
        num_partitions=cfg.NUM_PARTITIONS,
        replication_factor=cfg.REPLICATION_FACTOR,
        topic_configs={'retention.ms': str(cfg.RETENTION_MS)},
    )
    try:
        admin.create_topics([topic])
        log.info('Created topic %s (%d partitions, RF %d)',
                 cfg.TOPIC_NAME, cfg.NUM_PARTITIONS, cfg.REPLICATION_FACTOR)
    except TopicAlreadyExistsError:
        log.info('Topic %s already exists, nothing to do', cfg.TOPIC_NAME)
    except KafkaError as e:
        log.error('Could not create topic: %s', e)
        return 1
    finally:
        admin.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
