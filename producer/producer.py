import argparse
import json
import time
from kafka import KafkaProducer

from common.config import KAFKA_CONFIG
from common.event_factory import build_user_event
from common.logging_utils import get_logger


logger = get_logger("producer.user_events")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Send user events to Kafka.")
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Stop after sending this many events. Default: run forever.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=2.0,
        help="Seconds to wait between events. Default: 2.0.",
    )
    return parser.parse_args()


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_CONFIG.bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
        retries=5,
        linger_ms=20,
    )


def main() -> None:
    args = parse_args()
    producer = create_producer()
    logger.info("Producer started. Sending events to topic '%s'.", KAFKA_CONFIG.topic_user_events)

    try:
        sent_count = 0
        while args.max_events is None or sent_count < args.max_events:
            event = build_user_event()
            producer.send(
                KAFKA_CONFIG.topic_user_events,
                key=str(event["user_id"]),
                value=event,
            )
            producer.flush()
            sent_count += 1
            logger.info("Sent event_id=%s user_id=%s event_type=%s", event["event_id"], event["user_id"], event["event_type"])
            time.sleep(args.interval_seconds)
        logger.info("Producer finished after sending %s events.", sent_count)
    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
