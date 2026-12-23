from confluent_kafka import Producer

from app.config import load_settings


def check_kafka_connection() -> None:
    settings = load_settings()

    kafka_config = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": settings.kafka_username,
        "sasl.password": settings.kafka_password,
        "enable.ssl.certificate.verification": True,
        "ssl.endpoint.identification.algorithm": "https",
        "allow.auto.create.topics": False,
    }

    producer = Producer(kafka_config)

    metadata = producer.list_topics(timeout=10)

    print("Kafka connection: OK")
    print("Broker:", metadata.orig_broker_name)

    print("Доступные топики:")
    for topic in sorted(metadata.topics.keys()):
        print("-", topic)


if __name__ == "__main__":
    try:
        check_kafka_connection()
    except Exception as error:
        print("Kafka connection failed:", type(error).__name__)
        print("Проверь настройки подключения и доступность брокера.")
        raise
