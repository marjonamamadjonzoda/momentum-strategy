import json
import uuid
from confluent_kafka import Consumer
from app.config import load_settings


def inspect_candles():
    settings = load_settings()

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": settings.kafka_username,
        "sasl.password": settings.kafka_password,

        # Отдельная временная группа для диагностики
        "group.id": f"momentum-inspect-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    try:
        consumer.subscribe([settings.candle_topic])
        print(f"Читаем топик: {settings.candle_topic}")
        print("Ожидаем сообщение...")

        for _ in range(20):
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print("Ошибка Kafka:", msg.error())
                continue

            print("\n--- ПОЛУЧЕНО СООБЩЕНИЕ ---")
            print("Topic:", msg.topic())
            print("Partition:", msg.partition())
            print("Offset:", msg.offset())
            print("Key:", msg.key())
            print("Headers:", msg.headers())

            raw_value = msg.value().decode("utf-8")
            print("\nИсходное сообщение:")
            print(raw_value)

            try:
                data = json.loads(raw_value)
                print("\nJSON-структура:")
                print(json.dumps(data, ensure_ascii=False, indent=2))
            except json.JSONDecodeError:
                print("\nСообщение не является корректным JSON.")

            return

        print("За 20 секунд сообщений не получено.")

    finally:
        consumer.close()


if __name__ == "__main__":
    inspect_candles()
