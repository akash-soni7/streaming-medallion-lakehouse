import json
from kafka import KafkaConsumer

from common.config import KAFKA_CONFIG
from common.logging_utils import get_logger


logger = get_logger("consumer.user_events")


def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        KAFKA_CONFIG.topic_user_events,
        bootstrap_servers=KAFKA_CONFIG.bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=KAFKA_CONFIG.consumer_group_id,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
    )


def main() -> None:
    consumer = create_consumer()
    logger.info("Consumer started. Reading topic '%s'.", KAFKA_CONFIG.topic_user_events)

    try:
        for message in consumer:
            logger.info(
                "Received partition=%s offset=%s key=%s value=%s",
                message.partition,
                message.offset,
                message.key,
                message.value,
            )
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
