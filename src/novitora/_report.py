# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

from contextlib import suppress
from datetime import datetime
from typing import Any, Mapping, NotRequired, Optional, TypedDict, cast

from ._errors import NovitoraError
from ._events import class_of, code_of, only_known
from ._steps import surroundings
from ._version import __version__


class ErrorReport(TypedDict):
    """What helps to find a fault, and nothing that is secret. Fields that are not known are left out, and new ones can
    come."""

    library: str
    version: str
    runtime: str
    """The language and the system, such as ``CPython/3.14.1; linux x86_64``."""
    error: str
    code: NotRequired[str]
    status: NotRequired[int]
    """The HTTP status."""
    request_id: NotRequired[str]
    job_id: NotRequired[str]
    batch_id: NotRequired[str]
    call: NotRequired[str]
    """The request that failed, without ids: ``POST /v1/tools/convert``."""
    attempts: NotRequired[int]
    ms: NotRequired[int]
    """How long the request took, with all tries, or for a job that failed the job."""


def duration_of(job: Mapping[str, Any]) -> Optional[float]:
    """Milliseconds from the moment it was accepted to its end."""
    with suppress(KeyError, TypeError, ValueError, AttributeError):
        began, ended = (
            datetime.fromisoformat(job[name].replace("Z", "+00:00")) for name in ("created_at", "finished_at")
        )
        return (ended - began).total_seconds() * 1000
    return None


def error_report(error: BaseException) -> ErrorReport:
    """What we need to look for a fault, for a mail to us or an issue: ``json.dumps(error_report(error))``. It has no
    key, no link, no file name and not the error's words, because those can repeat what you sent."""
    own = error if isinstance(error, NovitoraError) else NovitoraError()
    job = cast(Mapping[str, Any], own.job or {})
    request = own._request or {"ms": duration_of(job)}
    fields = {
        "library": "novitora-python",
        "version": __version__,
        "runtime": surroundings(),
        "error": class_of(error),
        "code": code_of(own),
        "status": getattr(own, "status", None),
        "request_id": getattr(own, "request_id", None),
        "job_id": job.get("id"),
        "batch_id": own.batch and own.batch["id"],
        **request,
    }
    names = "library version runtime error code status request_id job_id batch_id call attempts ms"
    return cast(ErrorReport, only_known(names, fields))
