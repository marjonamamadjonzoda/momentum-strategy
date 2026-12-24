
import json
from typing import Any

from confluent_kafka import Producer, KafkaException

from app.config import load_settings


class KafkaProducerClient:
    def __init__(self) -> None:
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

        self.producer = Producer(kafka_config)
        self.topic = settings.recommendation_topic

    def publish(
        self,
        message: dict[str, Any],
        key: str | None = None,
    ) -> None:
        delivery_errors = []

        def delivery_report(error, kafka_message):
            if error is not None:
                delivery_errors.append(str(error))
                print(f"Delivery failed: {error}")
            else:
                print(
                    f"Message delivered: "
                    f"{kafka_message.topic()} "
                    f"[partition {kafka_message.partition()}]"
                )

        self.producer.produce(
            topic=self.topic,
            key=key,
            value=json.dumps(message, ensure_ascii=False),
            callback=delivery_report,
        )

        remaining = self.producer.flush(timeout=10)

        if remaining > 0:
            raise TimeoutError(
                f"{remaining} message(s) were not delivered"
            )

        if delivery_errors:
            raise KafkaException(delivery_errors[0])
