import hashlib
from datetime import UTC, datetime, timedelta

from lettuce.api.tokens import TokenCache, TokenInfo, generate_token, hash_token


def test_generate_token_is_random_and_url_safe():
    a, b = generate_token(), generate_token()
    assert a != b
    assert len(a) >= 40
    assert set(a) <= set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


def test_hash_token_is_stable_sha256():
    assert hash_token("abc") == hashlib.sha256(b"abc").hexdigest()


def test_cache_hit_and_expiry():
    cache = TokenCache(max_entries=8)
    now = datetime.now(UTC)
    info = TokenInfo(username="alice", expires_at=now + timedelta(minutes=5))
    cache.put("h1", info, now)
    assert cache.get("h1", now) == info
    assert cache.get("h1", now + timedelta(minutes=6)) is None  # expired on read


def test_cache_eviction_drops_oldest():
    cache = TokenCache(max_entries=2)
    now = datetime.now(UTC)
    future = now + timedelta(minutes=5)
    cache.put("a", TokenInfo(username="u", expires_at=future), now)
    cache.put("b", TokenInfo(username="u", expires_at=future), now)
    cache.put("c", TokenInfo(username="u", expires_at=future), now)
    assert cache.get("a", now) is None
    assert cache.get("c", now) is not None
