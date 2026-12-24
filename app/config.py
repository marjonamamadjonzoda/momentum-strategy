
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    service_name: str
    service_version: str
    kafka_bootstrap_servers: str
    kafka_username: str
    kafka_password: str
    kafka_group_id: str
    candle_topic: str
    recommendation_topic: str
    strategy_id: str


def load_settings() -> Settings:
    required = {
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "KAFKA_USERNAME": os.getenv("KAFKA_USERNAME"),
        "KAFKA_PASSWORD": os.getenv("KAFKA_PASSWORD"),
        "KAFKA_GROUP_ID": os.getenv("KAFKA_GROUP_ID"),
        "CANDLE_TOPIC": os.getenv("CANDLE_TOPIC"),
        "RECOMMENDATION_TOPIC": os.getenv("RECOMMENDATION_TOPIC"),
        "STRATEGY_ID": os.getenv("STRATEGY_ID"),
    }

    missing = [name for name, value in required.items() if not value]

    if missing:
        raise ValueError(
            "Не заданы обязательные переменные окружения: "
            + ", ".join(missing)
        )

    return Settings(
        service_name=os.getenv("SERVICE_NAME", "momentum-strategy"),
        service_version=os.getenv("SERVICE_VERSION", "1.0.0"),
        kafka_bootstrap_servers=required["KAFKA_BOOTSTRAP_SERVERS"],
        kafka_username=required["KAFKA_USERNAME"],
        kafka_password=required["KAFKA_PASSWORD"],
        kafka_group_id=required["KAFKA_GROUP_ID"],
        candle_topic=required["CANDLE_TOPIC"],
        recommendation_topic=required["RECOMMENDATION_TOPIC"],
        strategy_id=required["STRATEGY_ID"],
    )
