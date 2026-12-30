# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""The official Python library for the Novitora API.

>>> from novitora import Novitora, from_path, save
>>> client = Novitora()  # reads NOVITORA_API_KEY
>>> job = client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"})
>>> save(client.download(job), "invoice.pdf")
"""

from . import types
from ._client import AsyncNovitora, Novitora, has_ended
from ._download import AsyncDownload, Download, DownloadSource, save
from ._errors import (
    APIConnectionError,
    APIError,
    APITimeoutError,
    AuthenticationError,
    ConflictError,
    InvalidRequestError,
    JobFailedError,
    JobWarningError,
    NotFoundError,
    NovitoraError,
    PaymentRequiredError,
    PermissionDeniedError,
    RateLimitError,
    ServerError,
    WebhookVerificationError,
)
from ._files import File, FileInput, LocalFile, from_path
from ._pages import AsyncPages, Page, Pages
from ._steps import RequestOptions
from ._streams import ByteStream, StreamFile, from_stream
from ._version import __version__
from ._webhook_handler import WebhookAnswer, WebhookStore, handle_webhook, handle_webhook_async
from ._webhooks import verify_webhook

__all__ = [
    "APIConnectionError",
    "APIError",
    "APITimeoutError",
    "AsyncDownload",
    "AsyncNovitora",
    "AsyncPages",
    "AuthenticationError",
    "ByteStream",
    "ConflictError",
    "Download",
    "DownloadSource",
    "File",
    "FileInput",
    "InvalidRequestError",
    "JobFailedError",
    "JobWarningError",
    "LocalFile",
    "NotFoundError",
    "Novitora",
    "NovitoraError",
    "Page",
    "Pages",
    "PaymentRequiredError",
    "PermissionDeniedError",
    "RateLimitError",
    "RequestOptions",
    "ServerError",
    "StreamFile",
    "WebhookAnswer",
    "WebhookStore",
    "WebhookVerificationError",
    "__version__",
    "from_path",
    "from_stream",
    "handle_webhook",
    "handle_webhook_async",
    "has_ended",
    "save",
    "types",
    "verify_webhook",
]
