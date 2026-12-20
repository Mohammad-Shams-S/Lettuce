# Decisions

This file records the open choices the brief left to us, the options we considered,
and why we picked what we picked. It also lists the questions we asked or would
have asked, and what we would do next.

The brief's fixed constraints are listed first so it is clear which choices were
ours. Everything after that is a decision, with a pointer to the code that
implements it.

---

## 1. Constraints

- Python ≥ 3.11, async throughout; no blocking calls on the event loop.
- Async PostgreSQL driver, async Kafka client, async HTTP client, async REST framework.
- No ORM: raw SQL with a driver.
- Versioned SQL migrations, applied at startup or by a one-off Compose service.
- Configuration via env vars or a config file; no secrets committed.
- Apache Kafka, single broker, KRaft mode, no ZooKeeper. Explain the choice.
- PostgreSQL 15+. Extensions allowed if justified.
- One `docker compose up` on a clean machine with only Docker installed.
- Open-source infrastructure only; nothing hosted or paid.
- Deliverables: installable `pyproject.toml` project with a lockfile, Compose file
  with health checks and sample targets, unit tests, integration tests against real
  Kafka and PostgreSQL, CI on every push, README, this file, attribution.
- Constraints: Python only for the services, no ORM, no hosted services, short Dockerfiles.

---

## 2. Shape of the system
```
checker ──events──▶ Kafka (topic: checks) ──events──▶ writer ──rows──▶ 
PostgreSQL ──queries──▶ API
│
└─ NOTIFY ─▶ PgListener ─▶ FeedBroker ─▶ SSE clients
```

Three Python services and two infrastructure services, all separate processes.
They share only Kafka and PostgreSQL. The checker never touches the database;
the API never touches Kafka. The `migrations` and `kafka-init` services are
one-off barriers (they exit 0 before the long-running services start).

---

## 3. Packaging and images

**One package, one Dockerfile, one image built per service.**
`pyproject.toml` declares per-service extras (`checker`, `writer`, `api`,
`migrations`). `Dockerfile` takes `ARG SERVICE` and runs
`uv sync --frozen --no-dev --extra ${SERVICE}`; Compose sets `build.args.SERVICE`
and `command: python -m lettuce.<svc>`.

- Why: the four services are entry points into one codebase with one shared
  dependency core (`pydantic`, `pydantic-settings`, `uuid6`) and genuinely
  different third-party dependencies (the API image has no `httpx`/`aiokafka`;
  the checker has no `fastapi`/`asyncpg`). Extras give that isolation with one
  manifest and one Dockerfile.
- Rejected: per-service Dockerfiles (four builds, four lockfile installs, and a
  shared base image to avoid installing the same wheel four times — more build
  ordering, no benefit); a multi-package uv workspace (same isolation, but four
  Dockerfiles, five manifests, and an all-members-copy/delete step in Docker).
- Trade-off: every image contains all of `lettuce/` source, only its own
  dependencies. Source in the image is not treated as a security boundary.

**uv in Docker, pinned.** `COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /uvx /bin/`
(pinned because the lockfile schema is version-sensitive), `UV_LINK_MODE=copy`,
BuildKit cache mount for `/root/.cache/uv`, non-root uid 10001, no apt packages.

**Python version.** `requires-python = ">=3.11"`, `.python-version` and the
Dockerfile and CI all use 3.12. (Earlier drift: uv followed a 3.15
`.python-version` while the image shipped 3.12.)

---

## 4. Kafka setup

**Distribution: `apache/kafka:3.8.1`, single broker, KRaft.**
Official image, no vendor extras, KRaft is first-class. `CLUSTER_ID` is pinned
because KRaft refuses to format without it. `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`,
`KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1` and friends are set for a
single-node cluster.

**Two listeners.** `PLAINTEXT://localhost:9092` for host tools and tests,
`INTERNAL://kafka:29092` for containers. Advertised-listener gotcha: a Kafka
client connects to the bootstrap address, then switches to whatever the broker
advertises — so `localhost` alone breaks container-to-container traffic and
`kafka:29092` alone breaks host tools.

**Explicit topic, auto-create off.** `kafka-init` runs
`kafka-topics.sh --create --if-not-exists --topic checks --partitions 3
--replication-factor 1` and exits. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`.
Why: auto-created topics get broker defaults (partition count, retention);
explicit creation makes the topic part of the Compose file and means it exists
before any service starts. Three partitions gives headroom for a future
multi-writer consumer group.

**Messages keyed by target id.** `key=str(target.id).encode("utf-8")` in
`checker/runner.py`. All checks for one target land in the same partition, so
the writer sees them in order per target. The key is the id, not the URL: since
§6.1 makes the URL a mutable attribute, keying by URL would move a target's
checks to a different partition after a URL edit.

---

## 5. Configuration and running

**Environment-driven, with a dev override file.** `Settings`
(`common/config.py`) reads env vars; endpoints are optional there and each
service calls a `require_*()` helper at startup, so the checker doesn't need
`DATABASE_URL` and the API doesn't need `KAFKA_BOOTSTRAP_SERVERS`. Missing
required values raise a clear `RuntimeError` naming the variable and pointing
at `.env.example`.

**How `docker compose up` works on a clean clone.** `docker-compose.yaml` holds
non-secret defaults (`KAFKA_BOOTSTRAP_SERVERS=kafka:29092`, `KAFKA_TOPIC=checks`,
`LOG_LEVEL=INFO`, …)
and leaves secrets empty (`${DATABASE_URL:-}`). `docker-compose.override.yaml`
— auto-loaded by Compose when no `-f` is passed — supplies dev defaults for the
secrets (`POSTGRES_PASSWORD=lettuce-dev-password`, the matching `DATABASE_URL`,
`API_SEED_USERS=admin:admin-password`). No `.env` file is required.

- Production: `docker compose -f docker-compose.yaml up` — no override, no
  secret defaults, services refuse to start with a clear error.
- Override locally: copy `.env.example` to `.env` and uncomment.

Considered: an explicit `LETTUCE_DEV=1` flag gating defaults. Rejected —
Compose interpolation can't feed a flag set inside the compose file back into
other interpolation, and a default-on-clean-clone *is* dev mode by definition.

**Migrations as a one-off service.** `migrations` runs
`python -m lettuce.migrations` and exits; the long-running services depend on
`service_completed_successfully`. Removes the writer-vs-API startup race and
makes a migration failure visible (the barrier stops the stack).
`migrations` depends on Postgres and on `kafka-init` (which itself waits for a
healthy Kafka); it does not use Kafka directly — the dependency is the startup
order, not a runtime need.

**Health checks.** Kafka via `kafka-broker-api-versions.sh`, Postgres via
`pg_isready`, API via `/healthz` (added to Compose after review). Checker and
writer have no health endpoint; they have no listening port. `restart:
unless-stopped` on long-running services, `restart: "no"` on one-offs.

---

## 6. Data model and schema

### 6.1 Target identity

**`id` is a UUID; the name is the identity.** `TargetConfig.id` is optional in
`config/targets.yaml`; default is `uuid5(NAMESPACE_URL, name)`, where `name`
defaults to the URL. `url` is a mutable attribute; `UNIQUE(url)` was dropped
in migration `0008`.

- Why: editing a target's URL while keeping its name is a common operation. With `uuid5(url)` it made a new id under an existing name, the
  writer's upsert conflicted on `targets.name`, the integrity error was
  treated as permanent, and every event for that target was dropped
  (caught by an AI-assisted review of 18 Dec 2026 — §17). Making the name the identity means:
  URL edit → same id → `ON CONFLICT (id) DO UPDATE` updates the URL, history
  preserved. Rename with a pinned `id:` → same id → history preserved.
  Rename without pinning → a new target; the old row stays stale (see §8 and §16).
- `UNIQUE(name)` stays (it's the identity); `UNIQUE(url)` was dropped because a
  rename (new id, same URL) would otherwise collide with the now-stale row of
  the previous name. The config loader still rejects two entries with the same
  URL (`TargetsFile._unique`, unit-tested) — the DB-level constraint is gone,
  the loader-level check is not.
- Unnamed targets (name defaults to URL) get the same ids as the previous
  `uuid5(url)` scheme, so nothing changes for them.
- Rejected: name as primary key (renames cascade, Kafka key stability);
  random uuid4 (new target on every restart).

### 6.2 Check idempotency

**`checks.event_id` UUIDv7 is the primary key and the idempotency key.**
Generated by the checker (`uuid6.uuid7`, since stdlib `uuid` has no v7 before
3.14), carried through Kafka, inserted with `ON CONFLICT (event_id) DO NOTHING`.
v7 is time-ordered → good PK index locality.

- Rejected: `UNIQUE (target_id, checked_at)` — it rejects legitimate
  same-timestamp checks and doesn't catch redeliveries.

### 6.3 Outcome model

**Exactly one of `status_code` or `failure_reason`.** Enforced twice: Pydantic
`model_validator` on `CheckResult` (`common/events.py`) and the DB CHECK
`checks_outcome_consistent`. An HTTP 500 is a *completed* check
(`status_code=500`, `failure_reason=NULL`); `failure_reason` is only for
transport failures (`dns`, `timeout`, `connection_refused`, `tls`,
`too_many_redirects`, `other`).

- Why: availability and HTTP outcome are two axes; collapsing them loses the
  distinction. Availability is a query-time definition, not a storage decision.
- `expected_status` (optional, 100–599) on targets is **snapshotted onto
  `checks`** — `is_ok()` evaluates against the expectation that applied at
  check time; history is immutable; no joins in the API's aggregate.
- **`is_ok()` is a method on `CheckResult`**: transport failure or no status →
  false; `expected_status` set → `status_code == expected_status`; else
  `200 ≤ status_code < 500`.
- `ok` is a `@computed_field` only on the API shapes (`CheckItem`,
  `LatestCheck`, `TargetFeedEvent`). The Kafka event has no `ok` — it stays
  derived, and `CheckEvent`'s `extra="forbid"` round-trip is unaffected.
- Rejected: discriminated-union outcome (`HttpOutcome | TransportFailure`) —
  cleaner typing, but a breaking change to the Kafka JSON format.

### 6.4 Index, migrations, growth

**One index, shaped for the queries.** `checks_target_checked_at_desc_idx` on
`(target_id, checked_at DESC) INCLUDE (status_code, response_time_ms,
regex_matched, failure_reason, expected_status)` (migration `0007` added
`expected_status` and `event_id`; without them the stats and history queries
couldn't get index-only scans — a 30-day aggregate for a 60 s target went from
163 ms to ~8–9 ms, an AI-assisted review of 18 Dec 2026, cold-to-warm-cache
range 2–18× — and migration `0009` dropped `event_id` back out: only the history
query reads it, on ≤ 501 rows per page, and it cost 16 bytes per index entry).

**Migrations** `0001` the initial setup, `0002` target UUID ids (destructive — `DROP TABLE IF EXISTS`),
`0003` api_users, `0004` api_tokens, `0005` ephemeral flag, `0006`
expected_status, `0007` index include, `0008` drop UNIQUE(url), `0009` drop
`event_id` from the index include list. The runner
(`migrations/__main__.py`) records versions in `schema_migrations`, applies
one transaction per file, ships the SQL as package data (hatch
`force-include`), version = filename stem.

**No partitioning, no retention — documented as next steps.** One unpartitioned
table; monthly `RANGE (checked_at)` partitioning with `DETACH`/archive is the
plan (§16). An AI-assisted review of 18 Dec 2026 measured ~270 B/check with both indexes
after 0007 (~254 B after 0009, from the 16 B/entry event_id savings); 1,000
targets at 60 s = ~130M rows over 90 days. That order of magnitude is why
partitioning and retention are on the list.

---

## 7. Checker

**One long-lived task per target.** `run_target` (`checker/runner.py`) is a
loop: check → enqueue → sleep `interval − elapsed`. Measured: ~10 ms per tick
late on a 15 s target (event-loop scheduling), bounded but not zero. Initial jitter
`uniform(0, min(interval, 5))` to avoid a thundering herd on startup. A slow
target delays only itself. Durations use `perf_counter`; timestamps
`datetime.now(UTC)`.

- Rejected: fire-and-forget per-tick tasks — weak-ref GC of unawaited tasks,
  unretrieved exceptions, overlap when a check runs longer than the interval,
  and a manual shutdown problem.

**Publishing is decoupled from scheduling.** `run_target` puts a `PendingEvent`
on a bounded `asyncio.Queue` (`put_nowait`; on full, log + drop) and schedules
the next check immediately; a separate `publisher` task drains the queue and
retries sends. Caught by an AI-assisted review of 18 Dec 2026: with `send_and_wait` inline,
a Kafka outage stalled the schedule (55.9 s gap for a 15 s target, results
discarded). After the fix: a broker stopped for 53 s, no check missed, all
results stored once it returned.
Shutdown drains the queue for up to 10 s before cancelling the publisher.

**HTTP and failure classification.** `httpx.AsyncClient(follow_redirects=True,
User-Agent=…)`, per-request timeout. Catches `(httpx.HTTPError,
httpx.InvalidURL, OSError)`; `classify_failure` walks the exception cause chain
(`ssl.SSLError` → TLS, `socket.gaierror` → DNS, `ConnectionRefusedError` →
refused) and falls back to message text, else `other`. The checker is DB-free:
it reads `config/targets.yaml` only.

**Target URL validation.** `HttpUrl` via a Pydantic `TypeAdapter` — `urlparse`
alone accepts `https://go ogle.com`. The original string is stored (no
normalization surprises). `https://does-not-exist.invalid` passes validation —
DNS failure is a check-time outcome, not a config error.

---

## 8. Writer and delivery semantics

**At-least-once with idempotent writes.** `acks=all` on the producer;
consumer group `lettuce-writer`, `enable_auto_commit=False`,
`auto_offset_reset="earliest"`; offset committed *after* the row is stored;
`INSERT … ON CONFLICT (event_id) DO NOTHING RETURNING event_id`. An
AI-assisted review of 18 Dec 2026 ran Postgres down for 45 s → 54 events in
Kafka, 54 rows afterwards, nothing lost or duplicated. Duplicate deliveries (`RETURNING` empty) do not re-notify.

**Error classification in the consume loop** (`writer/app.py`):
- `InterfaceError`, `DataError`, `IntegrityConstraintViolationError` →
  non-retryable: log, drop, commit (a bug in our SQL or a bad payload must not
  block the partition).
- Other `PostgresError` / unknown → exponential backoff 1→30 s, not committed
  (redelivered after restart).
- Malformed JSON / `ValidationError` → log, `continue` **without commit**
  (the payload is re-presented only if a later commit doesn't cover it —
  intentional: don't durably commit a broken message).
- Tombstone (`msg.value is None`) → log, commit, continue.
- `_next_message` races `consumer.getone()` against the stop event with
  `asyncio.wait(FIRST_COMPLETED)` — prompt shutdown instead of waiting for the
  next message. (The malformed/tombstone branches previously skipped the
  commit by `continue`; that's now explicit.)

**Target name/id conflict.** The target upsert is `ON CONFLICT (id) DO UPDATE`.
If the incoming id has no db row but the name is already used by a *different*
id (pinning a new `id:` on an existing name, or running against a database
created before migration 0008), the insert hits `UNIQUE(name)` instead — a
`UniqueViolationError` that `ON CONFLICT (id)` doesn't absorb. `CheckStore`
raises this as `TargetConflictError`; `writer/app.py` catches it before the
generic integrity branch, logs **CRITICAL** with both ids and the recovery hint,
and drops + commits the event. The writer keeps running; every subsequent
event for that target follows the same path until the config is fixed. The
"stop the writer and signal the checker" variant was considered and not
implemented — it needs a control channel between components (§16). The
default rename path (same id, different name → `ON CONFLICT (id) DO UPDATE`)
is untouched.

**`CheckStore` (`writer/store.py`).** In-process cache
`target_id → (url, name, interval_seconds, regex, expected_status)`; the target
upsert (`ON CONFLICT (id) DO UPDATE`) runs only when the tuple changes — so a
config edit reaches `targets` without a writer restart (caught by an
AI-assisted review of 18 Dec 2026: previously the cache never re-upserted). `pg_notify` fires only when
`INSERT … RETURNING` produced a row (skips Kafka redeliveries).

**Known limitations recorded:** removed targets stay in `targets` (no
`last_seen_at` cleanup); the ephemeral-user purge on API restart invalidates
tokens (see §10); `extra="forbid"` on `CheckEvent` means a new field requires
lockstep checker/writer deploy (a schema version field was considered and
rejected — strict parsing plus a new topic for breaking changes is the plan).

---

## 9. API

**FastAPI + asyncpg pool, raw SQL.** All endpoint SQL is in `api/app.py`.
`/openapi.json` and `/docs` are generated.

**Latest result per target**: `LEFT JOIN LATERAL (SELECT … ORDER BY checked_at
DESC LIMIT 1)` on the composite index; `ORDER BY t.name`. No denormalized
`latest_checks` table — the lateral probe is one index seek per target and
grows with the number of targets, not the number of checks (0.1–0.7 ms at
1.4M rows, after migration 0007 — index-only; an AI-assisted review of
18 Dec 2026).

**Keyset pagination** on `(checked_at, event_id)` with an opaque base64 cursor
(`checked_at` ISO + `event_id`), `(checked_at, event_id) < ($k, $k+1)`,
fetch `limit + 1` to know if there's a next page. `from` inclusive / `to`
exclusive; naive datetimes treated as UTC; `from ≥ to` → 422; bad cursor →
400; unknown target → 404. Rejected: `LIMIT/OFFSET` (linear scan; a
cursor 259k rows deep is still ~0.1 ms with keyset — AI-assisted review of
18 Dec 2026).

**Stats**: `count(*)`, `available_checks` with a `FILTER` matching `is_ok()`
in SQL (same predicate as the model), `avg/min/max`, `percentile_cont(0.5/0.95)`
over non-null `response_time_ms`. Long ranges stay expensive (exact percentiles
need a sort) — roll-ups are the next step.

**Query validation by model**: `ChecksQuery`, `StatsQuery`, `FeedQuery` have
`extra="forbid"`, so `?heartbeat=5` or `?bogus=1` is a 422 instead of silently
ignored. `/targets` and `/healthz` have no query params and no model (unknown
params there are ignored — the remaining gap).

**Availability definition**: `failure_reason IS NULL AND status_code IS NOT
NULL AND (expected_status IS NOT NULL ? status_code = expected_status :
status_code BETWEEN 200 AND 499)` — 2xx–4xx is up by default, a failed regex
match does not make a target down. This is a product decision, stated here
because the brief leaves it open.

**OOP shape of the models**: `CheckResult` base (fields + UTC normalisation +
outcome validator + `is_ok()`), subclasses `CheckEvent` (wire, `extra="forbid"`),
`CheckItem`, `LatestCheck`, `TargetFeedEvent`. `TargetBase` → `TargetConfig` /
`TargetSummary`. `TokenInfo` → `TokenResponse` / `MeResponse`. Generic
`ListResponse[T]`. Inheritance is only for shared *behavior*; a
Protocol-traits + service-objects refactor was considered and deliberately not
done.

---

## 10. Auth (beyond the brief)

The brief does not ask for auth. It was added as a production-minded extra;
`/healthz`, `/docs`, `/openapi.json`, `/redoc` stay open.

- **Opaque bearer tokens**, `secrets.token_urlsafe(32)`; only the **SHA-256
  hex digest** is stored (`api_tokens.token_hash` PK); the raw token is
  returned once at login. Absolute TTL (`API_TOKEN_TTL_SECONDS`, default 3600).
- **In-process cache** (`TokenCache`, `API_TOKEN_CACHE_MAX` default 1024):
  positive hits only, expired-first then insertion-order eviction; DB lookup
  only on miss. Trade-off: per-process — logout/disable is honoured on other
  replicas only when the cache entry expires.
- **bcrypt** for passwords (cost 12); dummy hash verify for unknown usernames
  (timing); `asyncio.to_thread` for both verify and hash so the event loop
  isn't blocked (~250 ms per verify).
- **Seeded ephemeral accounts**: `API_SEED_USERS=user:pass,…`; created at API
  startup with `ephemeral=true` and `ON CONFLICT (username) DO NOTHING` + log;
  startup purges all ephemeral users first (tokens cascade). A promoted account (`ephemeral=false`) survives restarts and the
  seed becomes a logged no-op. Trade-off: a restart logs everyone out, and a
  second replica would purge the first's ephemeral user. That's the dev-account
  semantics; production would promote the account or not use seeding.
- `GET /auth/account` returns `{id, username, ephemeral, disabled, created_at}`.

---

## 11. Live feed (SSE, beyond the brief)

**Postgres LISTEN/NOTIFY, not polling.** Writer `pg_notify('checks_changed',
CheckNotification JSON)` on commit → `PgListener` (dedicated connection,
`add_listener`, reconnect 2 s backoff, 5 s `SELECT 1` ping, `_ready` event,
`wait_ready()`, `__aenter__` cleans up if startup fails) → `FeedBroker`
(`target_id → set[Queue]`, maxsize 100, drop-oldest) → one generator per SSE
connection (`stream_feed`). Polling the DB was built first and replaced.

- **`mode`**: `changes` (default) = initial state + when `is_ok` flips; `all` =
  initial state + every new check (deduped by `checked_at` — closes the
  subscribe-before-fetch race). `heartbeat_seconds` (5–60) is orthogonal: it
  re-emits the last state to keep proxies from closing idle streams.
  Considered and rejected: a sentinel value (`heartbeat=0` = every check) —
  invisible to the schema and hostile to readers; and mutually-exclusive
  options — they solve different problems and can be combined.
- **Disconnect**: uvicorn cancels the request task → `CancelledError` out of
  `queue.get()`, `finally` unsubscribes; `request.is_disconnected()` checked
  opportunistically. No server-initiated close protocol — the client closes
  the socket.
- **Known trade-offs**: latest-state semantics (a flip entirely between two
  checks is invisible); NOTIFY is best-effort (missed if the listener is down;
  clients converge via heartbeat or the next check); per-process fan-out (each
  replica has its own listener and broker); browser `EventSource` cannot set
  `Authorization` headers (use `fetch` streaming or cookie auth if a browser
  client is ever needed). Payload limit 8 KB — our notification is ~300 B.

---

## 12. Networking and IPv4-only publishing

The API binds inside the container on `0.0.0.0:8000` (hardcoded — see §5 on why
`API_HOST`/`API_PORT` were removed). Compose publishes that port on the host as
`127.0.0.1:8000:8000` only.

- `docker compose up` publishes IPv4 loopback only. On a Linux host with IPv6
  disabled, Docker cannot bind `[::1]:8000` — this would fail the brief's
  one-command start. Publishing one IPv4 loopback entry avoids that class of
  problem entirely.
- `API_HOST=::` inside the container was tried and rejected: `IPV6_V6ONLY`
  defaults differ by environment and uvicorn may set it, producing a v6-only
  socket that Docker's IPv4 bridge forwarding can't reach.
- IPv6 in production is delegated to a reverse proxy (also terminates TLS and
  sets `proxy_buffering off` for SSE) — one listener on both families in front
  of an IPv4-loopback app is the normal arrangement.
- Docker Desktop for Windows publishes IPv4 only; `localhost` resolves to
  `::1` first there, and clients that don't do Happy Eyeballs (notably Windows
  PowerShell's `Invoke-RestMethod`) stall on the dead attempt — dev commands
  use `127.0.0.1`.

---

## 13. Tests and CI

**Unit** (`tests/unit`, no Docker): models (event round-trip, outcome
invariant, `is_ok`, `expected_status`, `extra="forbid"`, UTC), config helpers,
targets loader (URL/regex/interval/id/name/duplicates, uuid5 determinism),
probe via `httpx.MockTransport` (status/regex/timeout/DNS/refused/TLS/
redirects/other), failure classifier, writer `consume` with fakes, checker
`run_target` (queue-full doesn't stop the schedule) and `publisher` retries,
feed broker and `should_emit`, passwords/seed parsing, token hash/cache, API
cursor helpers and query models, `ok` computed field.

**Integration** (`tests/integration`, Testcontainers): session-scoped Postgres
16 and Kafka containers; **fresh database per test** (`CREATE DATABASE` →
apply all migrations → `DROP DATABASE … WITH (FORCE)`); unique Kafka topic per
test. Covers migrations (tables, idempotency, all files recorded, CHECK
constraints), writer store (create, idempotent, config update through one
store, URL change keeps id and history, expected_status snapshot, DNS
failure), Kafka pipeline (produce → consume → store, redelivery idempotent,
the writer's real `consume()` loop with a consumer group; the Kafka container
is Testcontainers' default `confluentinc/cp-kafka:7.6.0` — the Kafka protocol
surface these tests cover is the same as the shipped `apache/kafka:3.8.1`), API via
`httpx.ASGITransport` (health, auth 401/login/logout/account, targets latest,
keyset pagination, 404, 422, stats, feed query validation), feed pipeline
(PgListener delivers, stream initial + change, suppresses non-change).

**CI** (`.github/workflows/ci.yaml`): two jobs on every push and PR —
`static-and-unit` (ruff check, ruff format --check, pyrefly, unit tests,
`docker compose build`) and `integration` (Testcontainers; no compose). CI runs
`--check` mode only; locally, run `uv run ruff check . --fix` and
`uv run ruff format .` before pushing to satisfy the checks.

**Tooling**: uv (lockfile, `uv sync --frozen`), ruff (lint + format), pyrefly
(type check), pytest + pytest-asyncio (auto mode, function-scoped fixture loop).

---

## 14. Rejected or reversed along the way

- Multi-package uv workspace / four Dockerfiles → extras + one Dockerfile.
- `UNIQUE (target_id, checked_at)` idempotency → `event_id` PK.
- BIGSERIAL target ids → UUID; `uuid5(url)` → `uuid5(name)` (identity = name).
- Name as primary key → name is a unique mutable label.
- `schema_version` event field → `extra="forbid"` plus a new topic for breaking changes.
- Discriminated-union outcome → flat model + validator + DB CHECK.
- Polling SSE feed → LISTEN/NOTIFY; sentinel heartbeat → orthogonal `mode`.
- IPv6 publishing → IPv4 loopback only; IPv6 delegated to a reverse proxy (§12).
- Protocol-traits + services OOP refactor → considered, deliberately not done.
- Unbounded `commit()` retry → log and rely on redelivery; permanent DB errors
  classified and dropped.
- Shared session DB vs. fresh DB per integration test → fresh DB per test.
- Availability `< 500` → expected_status-aware predicate shared by Python and SQL.
- Checker `send_and_wait` inline → bounded queue + publisher task.
- Checker reconciling `targets.yaml` against the `targets` table at startup →
  not implemented; the checker stays DB-free and the writer handles the
  `UNIQUE(name)` conflict (`TargetConflictError`; §8). The full bidirectional
  control channel is in §16.

---

## 15. Questions we asked or would have asked

- Which Kafka distribution for single-node KRaft? (Chose the official
  `apache/kafka` image; no vendor extras.)
- How long must data be retained? What target count and interval mix? (Shapes
  partitioning and roll-up decisions — §16.)
- Is a 4xx "up"? Should a regex mismatch count as down? (Chose: 2xx–4xx up
  unless `expected_status` is set; regex mismatch does not affect availability.)
- Must targets change at runtime? (Currently: edit YAML, rebuild checker;
  writer picks up config changes from events without restart; a periodic reload
  is on the list.)
- Is authentication wanted? (Brief doesn't ask; added as an extra.)
- Is schema evolution compatibility required? (Chose: `extra="forbid"`;
  breaking changes go to a new topic / schema registry.)
- Token TTL and cross-replica revocation requirements?
- Target deletion semantics? (Chose `ON DELETE CASCADE`; no deletion UI.)
- Response-time definition: whole GET including redirects and body, timeout
  per phase, null on failure — acceptable?
- Would a control channel and admin API between the components be in scope?
  (Not implemented; §16.)

---

## 16. What we would do next

- **Partition `checks` by month** (`RANGE (checked_at)`), retention via
  `DETACH`/archive; PK becomes `(event_id, checked_at)`; pre-create partitions.
- **Roll-ups** for long ranges: per `(target_id, bucket)` store `count`,
  `available_count`, `sum_response_time_ms`, `min`, `max` — all exact and
  composable (avg = sum / count, min = min over buckets, max = max over buckets)
  — plus a **response-time histogram** per bucket; percentiles from the
  histogram are approximate (a histogram composes exactly, an exact percentile
  cannot be derived from per-bucket percentiles). A bounded default `from` for
  `/stats` is the cheap alternative; exact `percentile_cont` on months of rows
  needs a sort larger than `work_mem`.
- **DLQ topic** for malformed / permanently failing events instead of
  drop-and-commit; Kafka→DB reconciliation job for the produce→commit window.
- **Target lifecycle**: `last_seen_at` on `targets`, API flag for stale/removed
  targets; periodic target reload in the checker; mount `config/targets.yaml`
  read-only instead of baking it into the image.
- **Token/auth hardening**: sliding expiry/refresh, cross-replica cache
  invalidation (Redis pub/sub), login rate limiting, user-management CLI
  (rotate/reset/promote), HTTPS termination at a reverse proxy.
- **SSE**: event-tail mode (`mode=all` per check is latest-state with dedupe —
  a per-check stream is a different shape), fallback polling on listener
  outage, cross-replica fan-out via Redis/NATS, `Last-Event-ID` resume.
- **Checker under load**: deliberate `httpx.Limits`, spread first checks over
  the full interval rather than 5 s, response body size cap before regex
  evaluation (`client.stream` + max bytes).
- **Writer**: batch inserts/commits; consumer-lag metrics; multi-writer
  consumer group (the 3 partitions are already there).
- **Observability**: JSON logs, request IDs, `/metrics`.
- **Schema evolution**: new topic per incompatible version; schema registry if
  multiple teams consume.
- **CI extras**: coverage, image publishing (GHCR), pre-commit hooks.
- **Control channel and admin API.** A bidirectional channel between the
  components would let the checker submit `targets.yaml` to the writer for
  validation before any check runs, and let the writer signal accept/reject so
  the checker exits on bad config rather than the writer discovering a conflict
  on the first event. An admin section on the API could expose component
  liveness (consumer lag, listener state, checker last-seen) and accept commands
  (validate config, pause a target). Today the `TargetConflictError` (§8) is
  loud and drops the offending event, but only after the fact, in the writer's
  log.
- **Migrations 0001+0002**: nothing was ever released — could be folded into
  one and the `DROP TABLE` disappear from the history. Kept immutable for
  honesty; a clean start would fold them.

---

## 17. Attribution

No code was copied or adapted from external sources. AI coding assistants
were used during development; every part of the codebase has been reviewed and
can be explained.

Quantitative claims in this file attributed to an "AI-assisted review of
18 Dec 2026" — the 1.4M-row EXPLAIN figures, the 54-of-54 DB-outage test, the
55.9 s Kafka-outage gap, the byte-per-check figures — were produced by a
Claude-based code review run against this repository on that date, on a laptop
with 1.4 million synthetic rows. They are cited as the source of the design
changes noted alongside them.