from confluent_kafka import Consumer, TopicPartition
from app.config import load_settings


def main():
    settings = load_settings()

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": settings.kafka_username,
        "sasl.password": settings.kafka_password,
        "group.id": "momentum-offset-inspection",
        "enable.auto.commit": False,
    })

    try:
        partition = TopicPartition(settings.candle_topic, 0)
        low, high = consumer.get_watermark_offsets(
            partition,
            timeout=10,
            cached=False
        )

        print("Topic:", settings.candle_topic)
        print("Partition: 0")
        print("Начальный offset:", low)
        print("Конечный offset:", high)
        print("Количество доступных сообщений:", high - low)

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
