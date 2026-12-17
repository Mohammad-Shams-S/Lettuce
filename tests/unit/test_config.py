import pytest

from lettuce.common.config import Settings


def make_settings(**overrides) -> Settings:
    defaults = dict(
        database_url="postgresql://lettuce:lettuce@postgres:5432/lettuce",
        kafka_bootstrap_servers="kafka:29092",
    )
    return Settings(_env_file=None, **{**defaults, **overrides})


def test_defaults():
    s = make_settings()
    assert s.kafka_topic == "checks"
    assert s.kafka_consumer_group == "lettuce-writer"
    assert s.check_timeout_seconds == 10.0
    assert s.api_port == 8000


def test_require_database_url():
    assert make_settings().require_database_url().startswith("postgresql://")


def test_require_database_url_raises_when_missing():
    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        make_settings(database_url=None).require_database_url()


def test_kafka_bootstrap_list_splits_and_strips():
    s = make_settings(kafka_bootstrap_servers=" broker1:9092 , broker2:9092 ,")
    assert s.require_kafka_bootstrap_servers() == ["broker1:9092", "broker2:9092"]


def test_require_kafka_raises_when_missing():
    with pytest.raises(RuntimeError, match="KAFKA_BOOTSTRAP_SERVERS"):
        make_settings(kafka_bootstrap_servers=None).require_kafka_bootstrap_servers()
