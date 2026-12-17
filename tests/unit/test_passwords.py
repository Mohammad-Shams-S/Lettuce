import pytest

from lettuce.api.auth import parse_seed_users
from lettuce.api.passwords import hash_password, verify_password


def test_hash_and_verify_round_trip():
    hashed = hash_password("s3cret")
    assert hashed != "s3cret"
    assert verify_password("s3cret", hashed) is True
    assert verify_password("wrong", hashed) is False


def test_verify_rejects_malformed_hash():
    assert verify_password("x", "not-a-bcrypt-hash") is False


def test_parse_seed_users_none_or_empty():
    assert parse_seed_users(None) == []
    assert parse_seed_users("") == []
    assert parse_seed_users(" , ") == []


def test_parse_seed_users_valid():
    assert parse_seed_users("alice:secret,bob:hunter2") == [
        ("alice", "secret"),
        ("bob", "hunter2"),
    ]


def test_parse_seed_users_password_with_colon():
    assert parse_seed_users("alice:a:b:c") == [("alice", "a:b:c")]


@pytest.mark.parametrize("raw", ["alice", ":secret", "alice:", "alice:secret,broken"])
def test_parse_seed_users_invalid(raw):
    with pytest.raises(ValueError):
        parse_seed_users(raw)


def test_parse_seed_users_password_too_long():
    with pytest.raises(ValueError, match="72-byte"):
        parse_seed_users("alice:" + "x" * 73)
