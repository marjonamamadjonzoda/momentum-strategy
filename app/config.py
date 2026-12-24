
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


def load_settings() -> Settings:
    required = {
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "KAFKA_USERNAME": os.getenv("KAFKA_USERNAME"),
        "KAFKA_PASSWORD": os.getenv("KAFKA_PASSWORD"),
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
    )
