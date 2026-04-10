from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    kafka_topic_prefix: str = Field(
        default="retail",
        validation_alias="KAFKA_TOPIC_PREFIX",
    )
    events_per_second: int = Field(
        default=10,
        validation_alias="EVENTS_PER_SECOND",
    )
    log_level: str = Field(
        default="INFO",
        validation_alias="LOG_LEVEL",
    )

    model_config = {"env_file": ".env", "extra": "ignore"}


settings = Settings()
