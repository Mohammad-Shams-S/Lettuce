import hashlib
import secrets
from datetime import UTC, datetime, timedelta

import asyncpg
from pydantic import BaseModel, ConfigDict


def generate_token() -> str:
    return secrets.token_urlsafe(32)


def hash_token(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class TokenInfo(BaseModel):
    model_config = ConfigDict(frozen=True)

    username: str
    expires_at: datetime


class TokenCache:
    """Bounded in-process cache of token_hash -> TokenInfo.

    Only positive lookups are cached (valid, unexpired tokens). Cache misses
    fall through to Postgres. Eviction: drop expired entries first, then the
    oldest inserted entries until within capacity.
    """

    def __init__(self, max_entries: int) -> None:
        self._max = max_entries
        self._data: dict[str, TokenInfo] = {}

    def get(self, token_hash: str, now: datetime) -> TokenInfo | None:
        info = self._data.get(token_hash)
        if info is None:
            return None
        if info.expires_at <= now:
            self._data.pop(token_hash, None)
            return None
        return info

    def put(self, token_hash: str, info: TokenInfo, now: datetime) -> None:
        if len(self._data) >= self._max:
            # drop expired first
            for k in [k for k, v in self._data.items() if v.expires_at <= now]:
                self._data.pop(k, None)
            # still full → drop the oldest insertions (dict preserves insertion order)
            while len(self._data) >= self._max:
                self._data.pop(next(iter(self._data)))
        self._data[token_hash] = info

    def remove(self, token_hash: str) -> None:
        self._data.pop(token_hash, None)

    def clear(self) -> None:
        self._data.clear()


async def issue_token(
    conn: asyncpg.Connection,
    user_id: str,
    ttl_seconds: int,
) -> tuple[str, datetime]:
    raw = generate_token()
    expires_at = datetime.now(UTC) + timedelta(seconds=ttl_seconds)
    await conn.execute(
        "INSERT INTO api_tokens (token_hash, user_id, expires_at) VALUES ($1, $2, $3)",
        hash_token(raw),
        user_id,
        expires_at,
    )
    return raw, expires_at


async def lookup_token(
    conn: asyncpg.Connection,
    token_hash: str,
    now: datetime,
) -> TokenInfo | None:
    row = await conn.fetchrow(
        """
        SELECT u.username, t.expires_at
        FROM api_tokens t
                 JOIN api_users u ON u.id = t.user_id
        WHERE t.token_hash = $1
          AND t.expires_at > $2
          AND NOT u.disabled
        """,
        token_hash,
        now,
    )
    if row is None:
        return None
    return TokenInfo(username=row["username"], expires_at=row["expires_at"])


async def revoke_token(conn: asyncpg.Connection, token_hash: str) -> None:
    await conn.execute("DELETE FROM api_tokens WHERE token_hash = $1", token_hash)


async def purge_expired_tokens(conn: asyncpg.Connection, now: datetime) -> int:
    result = await conn.execute(
        "DELETE FROM api_tokens WHERE expires_at <= $1",
        now,
    )
    # asyncpg returns "DELETE n"
    return int(result.split()[-1])
