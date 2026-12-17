from datetime import UTC
from typing import Annotated

import asyncpg
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from lettuce.api.tokens import TokenCache, TokenInfo, hash_token, lookup_token

bearer_scheme = HTTPBearer(auto_error=False)


async def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


PoolDep = Annotated[asyncpg.Pool, Depends(get_pool)]


async def get_current_token(
    request: Request,
    pool: PoolDep,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
) -> TokenInfo:
    from datetime import datetime

    from fastapi import HTTPException, status

    if credentials is None or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )

    now = datetime.now(UTC)
    cache: TokenCache = request.app.state.token_cache
    token_hash = hash_token(credentials.credentials)

    info = cache.get(token_hash, now)
    if info is not None:
        return info

    async with pool.acquire() as conn:
        info = await lookup_token(conn, token_hash, now)
    if info is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    cache.put(token_hash, info, now)
    return info


TokenDep = Annotated[TokenInfo, Depends(get_current_token)]
