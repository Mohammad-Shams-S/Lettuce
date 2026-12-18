import asyncio

from lettuce.checker.runner import PendingEvent, publisher, run_target
from lettuce.common.events import CheckEvent
from lettuce.common.targets import TargetConfig


async def test_run_target_keeps_checking_when_queue_is_full(monkeypatch):
    calls = 0

    async def fake_check(client, target, *, timeout_seconds, checked_at):
        nonlocal calls
        calls += 1
        return CheckEvent(
            target_id=target.id,
            target_url=target.url,
            target_name=target.name,
            checked_at=checked_at,
            interval_seconds=target.interval_seconds,
            status_code=200,
        )

    async def fast_sleep(_delay: float) -> None:
        await asyncio.sleep(0)  # yield to the loop, don't actually wait

    monkeypatch.setattr("lettuce.checker.runner.check_target", fake_check)

    target = TargetConfig(url="https://example.com", interval_seconds=5)  # valid int
    queue: asyncio.Queue[PendingEvent] = asyncio.Queue(maxsize=1)

    task = asyncio.create_task(
        run_target(
            target,
            client=None,  # pyrefly: ignore[bad-argument-type]
            queue=queue,
            timeout_seconds=1,
            sleep=fast_sleep,
        )
    )
    try:
        await asyncio.sleep(0.1)
        assert calls >= 2  # kept checking despite the full queue
        assert queue.qsize() == 1  # overflow dropped silently, no crash
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_publisher_retries_failed_sends():
    attempts = 0

    class FlakyProducer:
        async def send_and_wait(self, topic, payload, *, key=None):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise RuntimeError("broker unavailable")

    queue: asyncio.Queue[PendingEvent] = asyncio.Queue()
    await queue.put(PendingEvent(key=b"https://example.com", payload=b"{}"))

    task = asyncio.create_task(publisher(FlakyProducer(), queue, "checks", retry_delay=0.01))
    try:
        for _ in range(100):
            if attempts >= 3:
                break
            await asyncio.sleep(0.01)
        assert attempts == 3
        assert queue.empty()
        await asyncio.wait_for(queue.join(), timeout=1.0)  # task_done was called
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
