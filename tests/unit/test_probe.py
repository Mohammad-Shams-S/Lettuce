import ssl
from datetime import datetime, timezone

import httpx

from lettuce.checker.probe import check_target, classify_failure
from lettuce.common.events import CheckEvent, FailureReason
from lettuce.common.targets import TargetConfig

CHECKED_AT = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


async def _run(handler, target: TargetConfig) -> CheckEvent:
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), follow_redirects=True
    ) as client:
        return await check_target(
            client, target, timeout_seconds=5, checked_at=CHECKED_AT
        )


async def test_successful_check(make_target):
    event = await _run(lambda r: httpx.Response(200, text="ok"), make_target())
    assert event.status_code == 200
    assert event.failure_reason is None
    assert event.regex_matched is None
    assert event.response_time_ms is not None and event.response_time_ms >= 0
    assert event.checked_at == CHECKED_AT
    assert event.target_url == "https://example.com"
    assert event.target_name == "https://example.com"
    assert event.interval_seconds == 30


async def test_http_500_is_completed_check(make_target):
    event = await _run(lambda r: httpx.Response(500), make_target())
    assert event.status_code == 500
    assert event.failure_reason is None


async def test_regex_match_true(make_target):
    event = await _run(
        lambda r: httpx.Response(200, text="hello world"),
        make_target(regex="hello"),
    )
    assert event.regex_matched is True


async def test_regex_match_false(make_target):
    event = await _run(
        lambda r: httpx.Response(200, text="nope"),
        make_target(regex="hello"),
    )
    assert event.regex_matched is False


async def test_timeout(make_target):
    def handler(_request):
        raise httpx.ReadTimeout("too slow")

    event = await _run(handler, make_target())
    assert event.failure_reason is FailureReason.TIMEOUT
    assert event.status_code is None
    assert event.response_time_ms is None


async def test_connect_error_dns(make_target):
    def handler(_request):
        err = httpx.ConnectError("dns failed")
        err.__cause__ = __import__("socket").gaierror(-2, "Name or service not known")
        raise err

    event = await _run(handler, make_target())
    assert event.failure_reason is FailureReason.DNS


async def test_connect_error_refused(make_target):
    def handler(_request):
        err = httpx.ConnectError("refused")
        err.__cause__ = ConnectionRefusedError(111, "Connection refused")
        raise err

    event = await _run(handler, make_target())
    assert event.failure_reason is FailureReason.CONNECTION_REFUSED


async def test_connect_error_tls(make_target):
    def handler(_request):
        err = httpx.ConnectError("tls")
        err.__cause__ = ssl.SSLError("certificate verify failed")
        raise err

    event = await _run(handler, make_target())
    assert event.failure_reason is FailureReason.TLS


async def test_too_many_redirects(make_target):
    def handler(_request):
        raise httpx.TooManyRedirects("loop")

    event = await _run(handler, make_target())
    assert event.failure_reason is FailureReason.TOO_MANY_REDIRECTS


async def test_unknown_error_is_other(make_target):
    def handler(_request):
        raise httpx.HTTPError("something strange")

    event = await _run(handler, make_target())
    assert event.failure_reason is FailureReason.OTHER


def test_text_fallback_dns():
    assert classify_failure(httpx.ConnectError("Name or service not known")) is FailureReason.DNS


def test_text_fallback_refused():
    assert classify_failure(httpx.ConnectError("Connection refused")) is FailureReason.CONNECTION_REFUSED


def test_cause_chain_beats_text():
    err = httpx.ConnectError("connect failed")
    err.__cause__ = ssl.SSLError("certificate verify failed")
    assert classify_failure(err) is FailureReason.TLS