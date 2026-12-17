import logging
import re
import socket
import ssl
import time
from collections.abc import Iterator
from datetime import datetime

import httpx

from lettuce.common.events import CheckEvent, FailureReason
from lettuce.common.targets import TargetConfig

logger = logging.getLogger(__name__)


def _iter_causes(exc: BaseException) -> Iterator[BaseException]:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def classify_failure(exc: BaseException) -> FailureReason:
    if isinstance(exc, httpx.TimeoutException):
        return FailureReason.TIMEOUT
    if isinstance(exc, httpx.TooManyRedirects):
        return FailureReason.TOO_MANY_REDIRECTS

    if isinstance(exc, httpx.ConnectError):
        for cause in _iter_causes(exc):
            if isinstance(cause, ssl.SSLError):
                return FailureReason.TLS
            if isinstance(cause, socket.gaierror):
                return FailureReason.DNS
            if isinstance(cause, ConnectionRefusedError):
                return FailureReason.CONNECTION_REFUSED

    message = " ".join(str(c) for c in _iter_causes(exc)).lower()
    if "certificate" in message or "ssl" in message or "tls" in message:
        return FailureReason.TLS
    if any(
        needle in message
        for needle in (
            "name or service not known",
            "nodename nor servname",
            "getaddrinfo",
            "name resolution",
        )
    ):
        return FailureReason.DNS
    if "connection refused" in message:
        return FailureReason.CONNECTION_REFUSED
    return FailureReason.OTHER


async def check_target(
    client: httpx.AsyncClient,
    target: TargetConfig,
    *,
    timeout_seconds: float,
    checked_at: datetime,
) -> CheckEvent:
    started = time.perf_counter()
    try:
        response = await client.get(target.url, timeout=timeout_seconds)
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        return CheckEvent(
            target_url=target.url,
            target_name=target.name,
            target_id=target.id,
            checked_at=checked_at,
            failure_reason=classify_failure(exc),
            expected_status=target.expected_status,
            interval_seconds=target.interval_seconds,
            regex=target.regex,
        )

    elapsed_ms = round((time.perf_counter() - started) * 1000)

    regex_matched: bool | None = None
    if target.regex is not None:
        regex_matched = re.search(target.regex, response.text) is not None

    return CheckEvent(
        target_url=target.url,
        target_name=target.name,
        target_id=target.id,
        checked_at=checked_at,
        response_time_ms=elapsed_ms,
        status_code=response.status_code,
        regex_matched=regex_matched,
        expected_status=target.expected_status,
        interval_seconds=target.interval_seconds,
        regex=target.regex,
    )
