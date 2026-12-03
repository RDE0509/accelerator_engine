"""Retry policy: transient errors only, waits from config (default 1, 5, 15 minutes)."""

from __future__ import annotations

import socket
import time
from collections.abc import Callable

from rda.core.errors import TransientError
from rda.core.logging import get_logger

log = get_logger(__name__)


def is_transient(exc: BaseException) -> bool:
    """Classify an exception as transient. Validation, schema, permission and rule failures are never transient."""
    if isinstance(exc, TransientError):
        return True
    if isinstance(exc, (TimeoutError, socket.timeout, ConnectionResetError, ConnectionRefusedError)):
        return True
    try:
        from sqlalchemy.exc import DisconnectionError, OperationalError

        if isinstance(exc, DisconnectionError):
            return True
        if isinstance(exc, OperationalError):
            text = str(exc).lower()
            return any(
                k in text
                for k in (
                    "timeout",
                    "connection reset",
                    "could not connect",
                    "server closed the connection",
                    "connection refused",
                )
            )
    except ImportError:  # pragma: no cover
        pass
    try:
        from botocore.exceptions import ClientError, EndpointConnectionError

        if isinstance(exc, EndpointConnectionError):
            return True
        if isinstance(exc, ClientError):
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            return 500 <= int(status) < 600
    except ImportError:  # pragma: no cover
        pass
    return False


def with_retries[T](
    fn: Callable[[], T],
    waits: list[int],
    *,
    sleep: Callable[[float], None] = time.sleep,
    label: str = "operation",
) -> T:
    """Run fn; on a transient error wait waits[i] seconds and retry, at most len(waits) times."""
    attempt = 0
    while True:
        try:
            return fn()
        except Exception as exc:
            if not is_transient(exc) or attempt >= len(waits):
                raise
            wait = waits[attempt]
            attempt += 1
            log.warning(
                "transient error, retrying",
                extra={"label": label, "attempt": attempt, "wait_s": wait, "error": type(exc).__name__},
            )
            sleep(wait)
