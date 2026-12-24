

import json
import os
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer
from app.config import load_settings


REQUEST_TOPIC = "account.registration.request"
RESULT_TOPIC = "account.registration.result"

ACCOUNT_ID = "mamadjonzoda-marjona-mpb401"
STRATEGY_ID = "momentum-strategy-mamadjonzoda-mpb401"


def utc_now():
    return datetime.now(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def main():
    settings = load_settings()

    secret_key = os.getenv("ACCOUNT_SECRET_KEY")
    account_name = os.getenv("ACCOUNT_NAME")
    group_id = os.getenv("GROUP_ID")
    kafka_group_id = os.getenv("KAFKA_GROUP_ID")

    required = {
        "ACCOUNT_SECRET_KEY": secret_key,
        "ACCOUNT_NAME": account_name,
        "GROUP_ID": group_id,
        "KAFKA_GROUP_ID": kafka_group_id,
    }

    missing = [key for key, value in required.items() if not value]
    if missing:
        raise ValueError("Не заданы настройки: " + ", ".join(missing))

    service_name = settings.service_name

    kafka_config = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": settings.kafka_username,
        "sasl.password": settings.kafka_password,
        "enable.ssl.certificate.verification": True,
        "ssl.endpoint.identification.algorithm": "https",
    }

    # Сначала запускаем потребителя ответов.
    consumer = Consumer({
        **kafka_config,
        "group.id": kafka_group_id + "-registration",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })

    producer = Producer(kafka_config)

    request_id = str(uuid.uuid4())
    correlation_id = str(uuid.uuid4())

    try:
        consumer.subscribe([RESULT_TOPIC])
        print("Подписываемся на ответы регистрации...")

        deadline = time.time() + 20
        while not consumer.assignment():
            if time.time() > deadline:
                raise TimeoutError(
                    "Kafka не назначила разделы RESULT_TOPIC за 20 секунд"
                )
            consumer.poll(1.0)

        print("Разделы назначены. Готовим заявку.")

        event = {
            "eventId": request_id,
            "eventType": REQUEST_TOPIC,
            "schemaVersion": "1.0",
            "occurredAt": utc_now(),
            "correlationId": correlation_id,
            "causationId": None,
            "producer": service_name,
            "payload": {
                "secretKey": secret_key,
                "accountId": ACCOUNT_ID,
                "accountName": account_name,
                "groupId": group_id,
                "strategyId": STRATEGY_ID,
                "strategyName": "Momentum Strategy - HOLD",
                "serviceName": service_name,
                "description": (
                    "Учебная стратегия. На начальном этапе отправляет HOLD."
                ),
            },
        }

        producer.produce(
            REQUEST_TOPIC,
            key=ACCOUNT_ID,
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        )

        remaining = producer.flush(10)
        if remaining:
            raise RuntimeError("Не удалось подтвердить отправку заявки")

        print("Заявка отправлена.")
        print("Ожидаем ответ платформы...")

        deadline = time.time() + 40

        while time.time() < deadline:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print("Ошибка чтения:", message.error())
                continue

            try:
                response = json.loads(message.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue

            # Проверяем, что ответ относится именно к нашей заявке.
            if response.get("correlationId") != correlation_id:
                continue

            if response.get("causationId") != request_id:
                continue

            payload = response.get("payload", {})

            print("\n=== ОТВЕТ ПЛАТФОРМЫ ===")
            print("Статус:", payload.get("status", "не указан"))
            print("Причина:", payload.get("reason", "не указана"))
            print("Account ID:", payload.get("accountId"))
            print("Group ID:", payload.get("groupId"))
            print("Strategy ID:", payload.get("strategyId"))
            print("Service:", payload.get("serviceName"))

            if payload.get("status") == "REGISTERED":
                print("\nРегистрация успешно завершена.")
            else:
                print("\nПлатформа не подтвердила регистрацию.")

            return

        print(
            "\nОтвет за 40 секунд не получен. "
            "Это не доказывает, что заявка отклонена."
        )
        print("Повторно заявку пока не отправляй.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
