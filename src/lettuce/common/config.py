from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    database_url: str | None = None

    kafka_bootstrap_servers: str | None = None
    kafka_topic: str = "checks"
    kafka_consumer_group: str = "lettuce-writer"

    targets_config: str = "/app/config/targets.yaml"
    check_timeout_seconds: float = 10.0

    api_host: str = "0.0.0.0"
    api_port: int = 8000

    log_level: str = "INFO"

    def require_database_url(self) -> str:
        if not self.database_url:
            raise RuntimeError("DATABASE_URL is required")
        return self.database_url

    def require_kafka_bootstrap_servers(self) -> list[str]:
        if not self.kafka_bootstrap_servers:
            raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS is required")
        return [s.strip() for s in self.kafka_bootstrap_servers.split(",") if s.strip()]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()