import logging
from typing import Annotated

import asyncpg
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from lettuce.api.deps import PoolDep
from lettuce.api.passwords import hash_password, verify_password
from lettuce.api.tokens import issue_token
from lettuce.common.config import Settings, get_settings

logger = logging.getLogger(__name__)

basic_scheme = HTTPBasic()
_DUMMY_HASH = hash_password("lettuce-dummy-password")


def parse_seed_users(raw: str | None) -> list[tuple[str, str]]:
    """Parse ``alice:secret,bob:hunter2``. Passwords may contain ':' (split on first)."""
    if not raw:
        return []
    entries: list[tuple[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        username, sep, password = item.partition(":")
        if not sep or not username or not password:
            raise ValueError(f"invalid API_SEED_USERS entry: {item!r}")
        if len(password.encode("utf-8")) > 72:
            raise ValueError(f"password for {username!r} exceeds bcrypt's 72-byte limit")
        entries.append((username, password))
    return entries


async def seed_users(conn: asyncpg.Connection, settings: Settings) -> None:
    for username, password in parse_seed_users(settings.api_seed_users):
        exists = await conn.fetchval(
            "SELECT 1 FROM api_users WHERE username = $1", username
        )
        if exists:
            continue
        await conn.execute(
            "INSERT INTO api_users (username, password_hash) VALUES ($1, $2)",
            username,
            hash_password(password),
        )
        logger.info("seeded API user %r", username)


async def authenticate(
    credentials: Annotated[HTTPBasicCredentials, Depends(basic_scheme)],
    pool: PoolDep,
) -> dict:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, password_hash, disabled FROM api_users WHERE username = $1",
            credentials.username,
        )
    if row is None:
        verify_password(credentials.password, _DUMMY_HASH)
        valid = False
    else:
        valid = (not row["disabled"]) and verify_password(
            credentials.password, row["password_hash"]
        )
    if not valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
            headers={"WWW-Authenticate": "Basic"},
        )
    settings = get_settings()
    async with pool.acquire() as conn:
        raw, expires_at = await issue_token(conn, row["id"], settings.api_token_ttl_seconds)
    return {
        "token": raw,
        "token_type": "bearer",
        "expires_at": expires_at,
        "username": credentials.username,
    }