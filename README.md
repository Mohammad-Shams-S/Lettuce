# Lettuce

A website availability monitor.

```checker ──▶ Kafka ──▶ writer ──▶ PostgreSQL ──▶ API```

- **checker** — reads `config/targets.yaml`, runs one asyncio task per target, publishes a `CheckEvent` to the `checks` topic after each check.
- **writer** — consumes the topic, upserts the target, inserts the check (idempotent on `event_id`), and `pg_notify`s the live feed.
- **api** — FastAPI over asyncpg. Lists targets, serves history and aggregates, and streams an SSE live feed.

## What a check records

- target URL and id, target name, time the check started (UTC)
- HTTP response time in ms (null on transport failure)
- HTTP status code (null on transport failure)
- optional regex match against the body (`regex_matched`, null when the target has no regex)
- failure reason for transport failures: `dns`, `timeout`, `connection_refused`, `tls`, `too_many_redirects`, `other`
- optional `expected_status` — when set on a target, `ok` means "status matches expectation", otherwise 2xx–4xx counts as ok

Each target has its own `interval_seconds` (5–300), optional `regex`, and optional `expected_status`.

## Running

Prerequisites: Docker (with Compose v2). `uv` is only needed for tests and local development.

```bash
docker compose up
```

That's it. On a clean clone, no .env file is needed: docker-compose.yaml holds non-secret defaults and docker-compose.override.yaml (auto-loaded by Compose) supplies dev defaults for the secrets. A demo user admin / admin-password is seeded. Wait for checks to accumulate — the sample targets run every 15–60 seconds.

### Services:


API: `http://127.0.0.1:8000` — Swagger UI at `/docs`, OpenAPI spec at `/openapi.json`.

##  Overriding defaults
Copy `.env.example` to `.env` and uncomment what you want to change. Compose reads `.env` for `${VAR:-default}` interpolation in both Compose files.

##  Production mode
Do not load the override — supply secrets from the environment instead:

```bash
docker compose -f docker-compose.yaml up
```
`DATABASE_URL` (and the other required values) must be provided; the services fail with a clear message otherwise. There is no default password on this path.

## Changing targets
`config/targets.yaml` is baked into the checker image. To change it:

```bash
docker compose build checker
docker compose up -d --force-recreate checker
```

## API

Authentication. `POST /auth/login` with HTTP Basic credentials returns a bearer token. Every data endpoint requires `Authorization: Bearer <token>`. `/healthz`, `/docs`, `/openapi.json`, `/redoc` are open.

### Obtain a token (bash):

```bash
curl -s -u admin:admin-password -X POST http://127.0.0.1:8000/auth/login | jq -r .token > /tmp/token
TOKEN=$(cat /tmp/token)
```
### PowerShell:

```powershell
$creds = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("admin:admin-password"))
$tok = (Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/auth/login" -Headers @{Authorization="Basic $creds"}).token
```

## List targets with their latest result
```bash
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8000/targets | jq
```
## History for one target — time range, keyset pagination
```bash
TARGET=$(curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8000/targets | jq -r '.items[0].id')

curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8000/targets/$TARGET/checks?from=2026-12-16T00:00:00Z&limit=50" | jq

# next page: take .next_cursor from the previous response
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8000/targets/$TARGET/checks?limit=50&cursor=<next_cursor>" | jq
```
`from` inclusive, `to` exclusive. `limit` is 1–500 (default 100). A bad cursor returns 400; an unknown target returns 404; an invalid query parameter returns 422.

## Aggregates for one target
```bash
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8000/targets/$TARGET/stats?from=2026-12-16T00:00:00Z" | jq
```
Response includes `total_checks`, `available_checks`, `availability_percent` and `response_time_ms` with `avg`, `min`, `max`, `p50`, `p95`.

## Live feed (SSE)
Streams the target's latest state on connect, then on every `is_ok` change (`mode=changes`, the default) or every new check (`mode=all`). Optional heartbeat_seconds (5–60) re-emits the last state periodically to keep proxies from closing the connection.

```bash
curl -N -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8000/targets/$TARGET/feed"
curl -N -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8000/targets/$TARGET/feed?mode=all"
curl -N -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8000/targets/$TARGET/feed?mode=all&heartbeat_seconds=15"
```

## Other endpoints

|Method   |Path   |Notes   |
|---|---|---|
|GET   |`/healthz`   |200 if the DB is reachable, 503 otherwise   |
|POST   |`/auth/login`   |HTTP Basic → `{token, token_type, expires_at, username}`   |
|POST   |`/auth/logout`   |204; revokes the current token (DB + cache)   |
|GET   |`/auth/me`   |`{username, expires_at}`   |
|GET   |`/auth/account`   |`{id, username, ephemeral, disabled, created_at}`   |
|GET   |`/targets`   |latest result per target, ordered by name   |
|GET   |`/targets/{id}/checks`   |history, keyset pagination   |
|GET   |`/targets/{id}/stats`   |aggregates over a range   |
|GET      |`/targets/{id}/feed`   |SSE live state   |

## Configuration
All environment variables are optional; defaults live in `docker-compose.yaml` (non-secret) and `docker-compose.override.yaml` (dev secret values).
	
## Tests
```bash
uv sync --frozen --all-extras
uv run pytest tests/unit -q           # ~115 tests, no Docker needed
uv run pytest tests/integration -q    # ~30 tests, needs Docker
```
Integration tests use Testcontainers (Postgres 16 and Kafka containers started per session), a fresh database per test (`CREATE DATABASE` → apply migrations → `DROP DATABASE … WITH (FORCE)`), and a unique Kafka topic per test. First run pulls the container images; subsequent runs are seconds.

## Lint, format check, type check:

```bash
uv run ruff check .
uv run ruff format --check .
uv run pyrefly check
```
All together locally: `powershell -File scripts/ci.ps1` (add `-Fix` to apply ruff fixes first — check mode is what CI runs).

## Project layout
```text
src/lettuce/
  common/       config, events (CheckResult/CheckEvent), targets, db, logging
  checker/      app (wiring), runner (scheduling + publisher), probe
  writer/       app (consume loop), store (SQL + notify)
  api/          app (routes), feed (SSE + broker + listener), auth,
                tokens, passwords, schemas, deps
  migrations/   __main__.py runner + sql/0001..0008
config/         targets.yaml
tests/unit/     no Docker
tests/integration/  Testcontainers, fresh DB per test
```
## Design decisions
See DECISIONS.md.

## Attribution
No code was copied or adapted from external sources. AI coding assistants were used during development; every part of the codebase has been reviewed by humans. 

