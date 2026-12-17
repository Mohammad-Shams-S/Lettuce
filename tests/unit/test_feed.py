from datetime import UTC, datetime
from uuid import uuid4

from lettuce.api.feed import FeedBroker, should_emit
from lettuce.common.events import CheckNotification

NOW = datetime(2026, 12, 16, tzinfo=UTC)


def make_notification(target_id, status_code=200):
    return CheckNotification(
        target_id=target_id,
        checked_at=NOW,
        response_time_ms=10,
        status_code=status_code,
    )


def test_broker_publishes_to_subscribers_of_same_target():
    broker = FeedBroker()
    tid = uuid4()
    q = broker.subscribe(tid)
    broker.publish(make_notification(tid))
    assert q.get_nowait().target_id == tid


def test_broker_isolates_targets():
    broker = FeedBroker()
    a, b = uuid4(), uuid4()
    qa, qb = broker.subscribe(a), broker.subscribe(b)
    broker.publish(make_notification(a))
    assert qa.qsize() == 1
    assert qb.qsize() == 0


def test_broker_drops_oldest_on_overflow():
    broker = FeedBroker(queue_maxsize=2)
    tid = uuid4()
    q = broker.subscribe(tid)
    broker.publish(make_notification(tid, status_code=200))
    broker.publish(make_notification(tid, status_code=500))
    broker.publish(make_notification(tid, status_code=503))
    assert q.qsize() == 2
    first = q.get_nowait()
    assert first.status_code == 500
    second = q.get_nowait()
    assert second.status_code == 503


def test_broker_unsubscribe_is_clean():
    broker = FeedBroker()
    tid = uuid4()
    q = broker.subscribe(tid)
    broker.unsubscribe(tid, q)
    broker.publish(make_notification(tid))
    assert q.empty()


T = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


def test_changes_mode_emits_on_ok_flip():
    assert (
        should_emit(
            mode="changes",
            event_ok=False,
            last_ok=True,
            event_checked_at=T,
            last_checked_at=T,
        )
        is True
    )


def test_changes_mode_skips_same_ok():
    assert (
        should_emit(
            mode="changes",
            event_ok=True,
            last_ok=True,
            event_checked_at=T,
            last_checked_at=T,
        )
        is False
    )


def test_changes_mode_first_event_emits():
    assert (
        should_emit(
            mode="changes",
            event_ok=True,
            last_ok=None,
            event_checked_at=T,
            last_checked_at=None,
        )
        is True
    )


def test_all_mode_emits_new_check_same_ok():
    T2 = datetime(2026, 12, 16, 12, 1, tzinfo=UTC)
    assert (
        should_emit(
            mode="all",
            event_ok=True,
            last_ok=True,
            event_checked_at=T2,
            last_checked_at=T,
        )
        is True
    )


def test_all_mode_dedupes_same_check():
    assert (
        should_emit(
            mode="all",
            event_ok=True,
            last_ok=True,
            event_checked_at=T,
            last_checked_at=T,
        )
        is False
    )


def test_all_mode_first_event_emits():
    assert (
        should_emit(
            mode="all",
            event_ok=True,
            last_ok=None,
            event_checked_at=T,
            last_checked_at=None,
        )
        is True
    )
