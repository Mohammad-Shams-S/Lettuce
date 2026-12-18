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

    api_seed_users: str | None = None

    api_token_ttl_seconds: int = 3600
    api_token_cache_max: int = 1024

    api_feed_poll_seconds: float = 2.0

    # api_host: str = "0.0.0.0"
    api_port: int = 8000

    kafka_bootstrap_servers: str | None = None
    kafka_topic: str = "checks"
    kafka_consumer_group: str = "lettuce-writer"

    publish_queue_maxsize: int = 10_000

    targets_config: str = "/app/config/targets.yaml"
    check_timeout_seconds: float = 10.0

    log_level: str = "INFO"

    def require_database_url(self) -> str:
        if not self.database_url:
            raise RuntimeError(
                "DATABASE_URL is not set. Provide it in the environment. "
                "For docker compose dev, `docker compose up` supplies a default "
                "via docker-compose.override.yml; see .env.example for the "
                "variables this service reads.",
            )
        return self.database_url

    def require_kafka_bootstrap_servers(self) -> list[str]:
        if not self.kafka_bootstrap_servers:
            raise RuntimeError(
                "KAFKA_BOOTSTRAP_SERVERS is not set. Provide it in the environment "
                "(see .env.example).",
            )
        servers = [s.strip() for s in self.kafka_bootstrap_servers.split(",") if s.strip()]
        if not servers:
            raise RuntimeError(
                "KAFKA_BOOTSTRAP_SERVERS is set but empty after parsing.",
            )
        return servers


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
