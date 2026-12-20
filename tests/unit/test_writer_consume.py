import asyncio
import logging
from types import SimpleNamespace

import asyncpg

from lettuce.common.events import CheckEvent
from lettuce.writer.app import _next_message, consume


class FakeConsumer:
    def __init__(self, messages, stop: asyncio.Event):
        self._messages = list(messages)
        self._stop = stop
        self.commits = 0

    async def getone(self):
        if self._messages:
            return self._messages.pop(0)
        self._stop.set()
        return None

    async def commit(self):
        self.commits += 1


class FakeStore:
    def __init__(self, fail_times: int = 0):
        self.events: list[CheckEvent] = []
        self._fail_times = fail_times

    async def store(self, event: CheckEvent) -> None:
        if self._fail_times > 0:
            self._fail_times -= 1
            raise asyncpg.PostgresError("db down")
        self.events.append(event)


def message_for(event: CheckEvent) -> SimpleNamespace:
    return SimpleNamespace(topic="checks", offset=0, value=event.to_bytes())


async def test_next_message_returns_record(make_event):
    stop = asyncio.Event()
    rec = message_for(make_event())
    got = await _next_message(FakeConsumer([rec], stop), stop)
    assert got is rec


async def test_next_message_returns_none_when_stopped(make_event):
    stop = asyncio.Event()
    stop.set()
    assert await _next_message(FakeConsumer([], stop), stop) is None


async def test_consume_stores_and_commits(make_event):
    stop = asyncio.Event()
    event = make_event()
    consumer = FakeConsumer([message_for(event)], stop)
    store = FakeStore()
    await consume(consumer, store, stop)
    assert store.events == [event]
    assert consumer.commits == 1


async def test_malformed_event_is_skipped(make_event):
    stop = asyncio.Event()
    good = make_event()
    bad = SimpleNamespace(topic="checks", offset=0, value=b"not json")
    consumer = FakeConsumer([bad, message_for(good)], stop)
    store = FakeStore()
    await consume(consumer, store, stop)
    assert store.events == [good]
    assert consumer.commits == 1  # only the good event reaches commit


async def test_transient_db_error_is_retried(make_event, monkeypatch):
    async def fake_sleep(_delay):
        return None

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    stop = asyncio.Event()
    event = make_event()
    consumer = FakeConsumer([message_for(event)], stop)
    store = FakeStore(fail_times=1)
    await consume(consumer, store, stop)
    assert store.events == [event]
    assert consumer.commits == 1


async def test_consume_logs_critical_on_target_conflict(make_event, caplog):
    from lettuce.writer.store import TargetConflictError

    stop = asyncio.Event()

    class ConflictStore:
        async def store(self, event):
            raise TargetConflictError("name already used by another id")

    class OneShotConsumer:
        def __init__(self, msg):
            self._msg = msg
            self.commits = 0

        async def getone(self):
            return self._msg

        async def commit(self):
            self.commits += 1
            stop.set()  # ← the fix: stop the loop after one iteration

    event = make_event()
    msg = SimpleNamespace(topic="checks", offset=0, value=event.to_bytes())
    consumer = OneShotConsumer(msg)

    with caplog.at_level(logging.CRITICAL, logger="lettuce.writer.app"):
        await consume(consumer, ConflictStore(), stop)

    assert any("target config conflict" in r.message for r in caplog.records)
    assert consumer.commits == 1
