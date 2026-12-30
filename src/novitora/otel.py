# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Hands what the library does on to OpenTelemetry, for the monitoring that your program has already.

>>> from novitora import Novitora
>>> from novitora.otel import open_telemetry
>>> client = Novitora(on_event=open_telemetry())

It needs ``pip install "novitora[otel]"``, and does nothing until your program has set up OpenTelemetry.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Tuple, Union

try:
    from opentelemetry import context, trace
    from opentelemetry.context import Context
    from opentelemetry.trace import Span, SpanKind, StatusCode, TracerProvider
except ImportError as error:
    raise ImportError('novitora.otel needs one more package: pip install "novitora[otel]".') from error

from ._events import CallEvent, NovitoraEvent, OnEvent, RetryEvent, RunEvent
from ._version import __version__

__all__ = ["open_telemetry"]

MOST_OPEN = 1000
"""A download that nobody reads to its end never ends here either. So many may wait, then the oldest is forgotten."""
MS = 1_000_000
"""OpenTelemetry counts in nanoseconds."""


class Try(NamedTuple):
    began: int
    ended: int
    next: int
    """When the next one began."""
    event: RetryEvent


def open_telemetry(tracer_provider: Optional[TracerProvider] = None) -> OnEvent:
    """Gives a function for ``on_event``.

    A ``run()`` becomes a span, below it is one for each request, and below that one for each of its tries, with the
    names that OpenTelemetry has for HTTP. The whole address is left out on purpose: whoever knows a link has the
    file.
    """
    tracer = trace.get_tracer("novitora", __version__, tracer_provider)
    runs: Dict[int, Span] = {}
    tries: Dict[int, List[Try]] = {}
    lock = threading.Lock()  # the parts of a big file go in threads

    def on_run(event: RunEvent) -> None:
        if event["state"] == "started":
            tool = event["tool"]
            runs[event["run"]] = tracer.start_span(f"novitora {tool}", attributes={"novitora.tool": tool})
            return
        span = runs.pop(event["run"], None)
        if span is None:
            return
        span.set_attributes(
            known(
                {
                    "novitora.state": event["state"],
                    "novitora.job.id": event.get("job_id"),
                    "novitora.batch.id": event.get("batch_id"),
                    "error.type": event.get("code") or event.get("error"),
                }
            )
        )
        if "error" in event and event["state"] != "stopped":
            span.set_status(StatusCode.ERROR)
        span.end()

    def on_retry(event: RetryEvent) -> None:
        ended = time.time_ns()
        one = Try(ended - event["ms"] * MS, ended, ended + event["wait_ms"] * MS, event)
        with lock:
            tries.setdefault(event["call_id"], []).append(one)
            if len(tries) > MOST_OPEN:
                del tries[next(iter(tries))]

    def on_call(event: CallEvent) -> None:
        ended = time.time_ns()
        with lock:
            failed = tries.pop(event["call_id"], [])
        began = min(ended - event["ms"] * MS, failed[0].began if failed else ended)
        above = runs.get(event["run"])
        parent = trace.set_span_in_context(above) if above else context.get_current()
        attributes = known(
            {
                "novitora.attempts": event["attempts"],
                "novitora.request_id": event.get("request_id"),
                # A repeated DELETE that finds nothing has done its work.
                "error.type": type_of(event) if "error" in event else None,
            }
        )
        call = tracer.start_span(f"novitora {event.get('call', '')}", parent, start_time=began, attributes=attributes)
        inside = trace.set_span_in_context(call, parent)
        for at, one in enumerate(failed):
            on_try(one.event, at, type_of(one.event) or one.event["reason"], one.began, one.ended, inside)
        # It can have been stopped in the pause before the next try.
        if event["attempts"] > len(failed):
            last = min(failed[-1].next if failed else began, ended)
            on_try(event, len(failed), type_of(event), last, ended, inside)
        if "error" in event:
            call.set_status(StatusCode.ERROR)
        call.end(ended)

    def on_try(
        event: Union[CallEvent, RetryEvent], before: int, error: Optional[str], began: int, ended: int, parent: Context
    ) -> None:
        call = event.get("call", "")
        method, _, path = call.partition(" ")
        is_ours = path.startswith("/")
        address, port = parts_of(event.get("host", ""))
        attributes = known(
            {
                "http.request.method": method,
                "url.template": path if is_ours else None,
                "server.address": address,
                "server.port": port,
                "http.response.status_code": event.get("status"),
                "http.request.resend_count": before or None,
                "error.type": error,
                "novitora.request_id": event.get("request_id"),
            }
        )
        name = call if is_ours else method
        span = tracer.start_span(name, parent, kind=SpanKind.CLIENT, start_time=began, attributes=attributes)
        if error:
            span.set_status(StatusCode.ERROR)
        span.end(ended)

    def on_event(event: NovitoraEvent) -> None:
        if event["type"] == "run":
            on_run(event)
        elif event["type"] == "retry":
            on_retry(event)
        elif event["type"] == "call":
            on_call(event)

    return on_event


def parts_of(host: str) -> Tuple[Optional[str], int]:
    address, _, port = host.rpartition(":")
    return (address, int(port)) if port.isdecimal() else (host or None, 443)


def type_of(event: Union[CallEvent, RetryEvent]) -> Optional[str]:
    """As OpenTelemetry wants it: the status when that is the error, and else its class."""
    status = event.get("status")
    return str(status) if status is not None and status >= 300 else event.get("error")


def known(attributes: Mapping[str, Any]) -> Dict[str, Any]:
    return {name: value for name, value in attributes.items() if value is not None}
