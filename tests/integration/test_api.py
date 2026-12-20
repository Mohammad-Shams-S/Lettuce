import base64
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg
import httpx
import pytest
import pytest_asyncio

from lettuce.api.app import app
from lettuce.api.feed import FeedBroker
from lettuce.api.passwords import hash_password
from lettuce.api.tokens import TokenCache

pytestmark = pytest.mark.integration

_TEST_PASSWORD = "test-password"
_TEST_HASH = hash_password(_TEST_PASSWORD, rounds=4)


class _FakeRequest:
    async def is_disconnected(self) -> bool:
        return False


@pytest.fixture
def configured_app(db_pool: asyncpg.Pool):
    app.state.pool = db_pool
    app.state.token_cache = TokenCache(max_entries=100)
    app.state.feed_broker = FeedBroker()
    yield app


@pytest_asyncio.fixture
async def client(configured_app):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=configured_app),
        base_url="http://test",
    ) as c:
        yield c


@pytest_asyncio.fixture
async def seeded_user(db_pool: asyncpg.Pool) -> tuple[str, str]:
    username = f"u-{uuid.uuid4().hex[:8]}"
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO api_users (username, password_hash, ephemeral) VALUES ($1, $2, FALSE)",
            username,
            _TEST_HASH,
        )
    return username, _TEST_PASSWORD


@pytest_asyncio.fixture
async def auth_header(client, seeded_user) -> dict[str, str]:
    username, password = seeded_user
    creds = base64.b64encode(f"{username}:{password}".encode()).decode()
    r = await client.post("/auth/login", headers={"Authorization": f"Basic {creds}"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['token']}"}


@pytest_asyncio.fixture
async def seeded_target(db_pool: asyncpg.Pool) -> uuid.UUID:
    tid = uuid.uuid4()
    base = datetime.now(UTC)
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO targets (id, url, name, interval_seconds) VALUES ($1, $2, $3, 30)",
            tid,
            f"https://example.com/{tid.hex[:6]}",
            f"t-{tid.hex[:6]}",
        )
        for i, code in enumerate([200, 500, 200]):
            await conn.execute(
                """
                INSERT INTO checks (event_id, target_id, checked_at, response_time_ms, status_code)
                VALUES ($1, $2, $3, $4, $5)
                """,
                uuid.uuid4(),
                tid,
                base + timedelta(seconds=i),
                100 + i,
                code,
            )
    return tid


# --- health / auth ---------------------------------------------------------


async def test_healthz_open(client):
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


async def test_targets_requires_auth(client):
    r = await client.get("/targets")
    assert r.status_code == 401


async def test_targets_rejects_bad_token(client):
    r = await client.get("/targets", headers={"Authorization": "Bearer not-a-token"})
    assert r.status_code == 401


async def test_login_bad_credentials(client, seeded_user):
    username, _ = seeded_user
    creds = base64.b64encode(f"{username}:wrong".encode()).decode()
    r = await client.post("/auth/login", headers={"Authorization": f"Basic {creds}"})
    assert r.status_code == 401


async def test_logout_invalidates_token(client, seeded_user):
    username, password = seeded_user
    creds = base64.b64encode(f"{username}:{password}".encode()).decode()
    login = await client.post("/auth/login", headers={"Authorization": f"Basic {creds}"})
    token = login.json()["token"]
    headers = {"Authorization": f"Bearer {token}"}
    assert (await client.get("/targets", headers=headers)).status_code == 200
    assert (await client.post("/auth/logout", headers=headers)).status_code == 204
    assert (await client.get("/targets", headers=headers)).status_code == 401


async def test_account_endpoint(client, auth_header, seeded_user):
    username, _ = seeded_user
    r = await client.get("/auth/account", headers=auth_header)
    assert r.status_code == 200
    body = r.json()
    assert body["username"] == username
    assert body["ephemeral"] is False


# --- targets / checks / stats ---------------------------------------------


async def test_targets_returns_latest(client, auth_header, seeded_target):
    r = await client.get("/targets", headers=auth_header)
    assert r.status_code == 200
    items = r.json()["items"]
    match = [i for i in items if i["id"] == str(seeded_target)]
    assert len(match) == 1
    latest = match[0]["latest"]
    assert latest["status_code"] == 200
    assert latest["ok"] is True


async def test_checks_pagination_walks_without_overlap(client, auth_header, seeded_target):
    r1 = await client.get(f"/targets/{seeded_target}/checks?limit=2", headers=auth_header)
    assert r1.status_code == 200
    p1 = r1.json()
    assert len(p1["items"]) == 2
    assert p1["next_cursor"] is not None

    r2 = await client.get(
        f"/targets/{seeded_target}/checks?limit=2&cursor={p1['next_cursor']}",
        headers=auth_header,
    )
    p2 = r2.json()
    assert len(p2["items"]) == 1
    ids = {i["event_id"] for i in p1["items"]} | {i["event_id"] for i in p2["items"]}
    assert len(ids) == 3  # no overlap, all three returned


async def test_checks_unknown_target_404(client, auth_header):
    r = await client.get(f"/targets/{uuid.uuid4()}/checks", headers=auth_header)
    assert r.status_code == 404


async def test_checks_rejects_unknown_query(client, auth_header, seeded_target):
    r = await client.get(f"/targets/{seeded_target}/checks?bogus=1", headers=auth_header)
    assert r.status_code == 422


async def test_stats_availability(client, auth_header, seeded_target):
    r = await client.get(f"/targets/{seeded_target}/stats", headers=auth_header)
    assert r.status_code == 200
    body = r.json()
    assert body["total_checks"] == 3
    assert body["available_checks"] == 2  # one 500
    assert body["availability_percent"] == pytest.approx(66.67, abs=0.01)
    assert body["response_time_ms"]["min_ms"] == 100
    assert body["response_time_ms"]["max_ms"] == 102


async def test_feed_query_validation(client, auth_header, seeded_target):
    r = await client.get(f"/targets/{seeded_target}/feed?heartbeat=5", headers=auth_header)
    assert r.status_code == 422
    r2 = await client.get(f"/targets/{seeded_target}/feed?mode=bogus", headers=auth_header)
    assert r2.status_code == 422
