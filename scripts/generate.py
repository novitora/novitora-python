#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Generates src/novitora/_types.py from openapi/openapi.json.

Usage:
    python scripts/generate.py            regenerate src/novitora/_types.py
    python scripts/generate.py --fetch    download the live spec into openapi/openapi.json first
    python scripts/generate.py --check    fail if src/novitora/_types.py is not what the spec produces
    python scripts/generate.py --live     fail if openapi/openapi.json differs from the live spec

The wire shapes of every response, of the conversion options and of each operation's options come from
the Novitora API's OpenAPI document as TypedDicts; nothing in _types.py is edited by hand. A spec operation
the table below does not name fails the run, so a new endpoint cannot slip past the client unnoticed. The
operations under /v1/operations/<name> are the exception: operations.run() takes any name, so a new one
needs no client change and only gets its options TypedDict here.
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "openapi" / "openapi.json"
NOTICE_MANIFEST = ROOT / "notices" / "ownership-notice.json"
OUT = ROOT / "src" / "novitora" / "_types.py"
SPEC_URL = os.environ.get("NOVITORA_SPEC_URL", "https://api.novitora.com/v1/openapi.json")

# (path, method, status) -> the TypedDict name for that JSON response.
RESPONSES = {
    ("/v1/convert/{source}/{target}", "post", "200"): "ConvertCompletedResponse",
    ("/v1/convert/{source}/{target}", "post", "202"): "ConvertAcceptedResponse",
    ("/v1/convert/{source}/{target}", "post", "422"): "ConvertFailedResponse",
    ("/v1/jobs/{fileId}", "get", "200"): "JobStatusResponse",
    ("/v1/jobs/{fileId}/files", "delete", "200"): "DeleteFilesResponse",
    ("/v1/credits", "get", "200"): "CreditsResponse",
    ("/v1/formats", "get", "200"): "FormatsResponse",
    ("/v1/sign", "get", "200"): "SignedUrlResponse",
    ("/v1/operations", "get", "200"): "OperationsResponse",
    ("/v1/operations/remove-metadata", "post", "200"): "RemoveMetadataResponse",
    ("/v1/webhooks", "post", "201"): "WebhookEndpointWithSecret",
    ("/v1/webhooks", "get", "200"): "WebhookEndpointList",
    ("/v1/webhooks/deliveries", "get", "200"): "WebhookDeliveryList",
    ("/v1/webhooks/deliveries/{id}/resend", "post", "202"): "WebhookResendResponse",
}
# Operations the client wraps that answer with no body.
NO_BODY = {("/v1/webhooks/{id}", "delete")}
# Operations the client deliberately does not wrap: the API's own OpenAPI documents, the whole one and
# the per-conversion slices of it.
IGNORED = {("/v1/openapi.json", "get"), ("/v1/openapi/{source}/to/{target}", "get")}
# POST /v1/operations/<name> answers as a conversion does, unless RESPONSES names its own answer; operations.run()
# wraps every one whose name it accepts (the client's _OPERATION pattern, repeated here), so any other name fails
# the run.
OPERATION_PREFIX = "/v1/operations/"
OPERATION_NAME = re.compile(r"[a-z0-9][a-z0-9-]*")
CONVERT = "/v1/convert/{source}/{target}"
# Form fields that are not options: the file, the address to fetch it from, and the per-job webhook.
NOT_OPTIONS = {"file", "files", "fileUrl", "outputFormat", "webhookUrl", "webhookSecret"}
# Nested object schemas that get their own name: (parent TypedDict, property) -> name.
NESTED = {
    ("ConvertCompletedResponse", "notice"): "Notice",
    ("ConvertAcceptedResponse", "notice"): "Notice",
    ("FormatsResponse", "conversions"): "ConversionPair",
    ("JobStatusResponse", "data"): "MetadataReport",
    ("RemoveMetadataResponse", "data"): "MetadataReport",
    ("RemoveMetadataResponse", "notice"): "Notice",
    ("MetadataReport", "removed"): "MetadataDetails",
    ("MetadataReport", "left"): "MetadataDetails",
    ("MetadataDetails", "fields"): "MetadataField",
    ("OperationsResponse", "operations"): "OperationInfo",
    ("WebhookEndpointList", "data"): "WebhookEndpoint",
    ("WebhookDeliveryList", "data"): "WebhookDelivery",
}

PRIMITIVES = {"string": "str", "integer": "int", "number": "float", "boolean": "bool"}


def fail(message: str) -> None:
    print(f"generate: {message}", file=sys.stderr)
    sys.exit(1)


def fetch_spec() -> str:
    # The API's edge refuses urllib's default "Python-urllib" user agent with 403.
    headers = {"accept": "application/json", "user-agent": "novitora-python-generator"}
    request = urllib.request.Request(SPEC_URL, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        spec = json.load(response)
    if "openapi" not in spec or "paths" not in spec:
        fail(f"{SPEC_URL} did not return an OpenAPI document")
    return json.dumps(spec, indent=2, ensure_ascii=False) + "\n"


class Writer:
    def __init__(self) -> None:
        self.classes: dict[str, str] = {}

    def annotation(self, schema: dict, owner: str, prop: str) -> str:
        if schema.get("nullable"):
            return f"Optional[{self.annotation({k: v for k, v in schema.items() if k != 'nullable'}, owner, prop)}]"
        if "enum" in schema:
            literal = "Literal[" + ", ".join(json.dumps(v) for v in schema["enum"]) + "]"
            # A form switch the API spells "true" or "false" also takes a bool, which the client sends as
            # that same word, so a caller can write True as it does for the options the API types boolean.
            return f"Union[bool, {literal}]" if sorted(schema["enum"]) == ["false", "true"] else literal
        kind = schema.get("type")
        if kind == "array":
            item = schema.get("items", {})
            if item.get("type") == "object":
                name = NESTED.get((owner, prop), f"{owner}{prop[:1].upper()}{prop[1:]}Item")
                return f"List[{self.typed_dict(name, item)}]"
            return f"List[{self.annotation(item, owner, prop)}]"
        if kind == "object":
            if "properties" not in schema:
                return "Dict[str, Any]"
            return self.typed_dict(NESTED.get((owner, prop), f"{owner}{prop[:1].upper()}{prop[1:]}"), schema)
        return PRIMITIVES.get(kind or "", "Any")

    def typed_dict(self, name: str, schema: dict) -> str:
        if name in self.classes:
            return name
        self.classes[name] = ""  # reserve the name before recursing
        required = set(schema.get("required", []))
        lines = [f"class {name}(TypedDict, total=False):"]
        doc = schema.get("description")
        if doc:
            lines.append(f'    """{doc.strip()}"""')
            lines.append("")
        for prop, prop_schema in sorted(schema.get("properties", {}).items()):
            annotation = self.annotation(prop_schema, name, prop)
            if prop in required:
                annotation = f"Required[{annotation}]"
            lines.append(f"    {prop}: {annotation}")
            if prop_schema.get("description"):
                lines.append(f'    """{prop_schema["description"].strip()}"""')
        if len(lines) == 1:
            lines.append("    pass")
        self.classes[name] = "\n".join(lines)
        return name


def pascal(name: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in name.replace("_", "-").split("-") if part)


def form_of(operation: dict) -> dict:
    return operation["requestBody"]["content"]["multipart/form-data"]["schema"]


TYPING_NAMES = ("Any", "Dict", "List", "Optional", "Union")


def render(spec: dict) -> str:
    writer = Writer()
    seen = set()
    operation_forms: dict[str, dict] = {}
    for path, operations in spec["paths"].items():
        for method, operation in operations.items():
            if (path, method) in IGNORED:
                continue
            if path.startswith(OPERATION_PREFIX) and method == "post":
                name = path[len(OPERATION_PREFIX) :]
                if not OPERATION_NAME.fullmatch(name):
                    fail(f"POST {path} is not an operation name operations.run() accepts; wrap it in the client.")
                operation_forms[name] = form_of(operation)
                for status, response in operation.get("responses", {}).items():
                    if (path, method, status) in RESPONSES:
                        seen.add((path, method))
                        schema = response["content"]["application/json"]["schema"]
                        writer.typed_dict(RESPONSES[(path, method, status)], schema)
                        continue
                    if (CONVERT, "post", status) in RESPONSES and response != spec["paths"][CONVERT]["post"][
                        "responses"
                    ].get(status):
                        fail(f"POST {path} answers {status} unlike a conversion; give it its own response types.")
                continue
            seen.add((path, method))
            for status, response in operation.get("responses", {}).items():
                key = (path, method, status)
                schema = response.get("content", {}).get("application/json", {}).get("schema")
                if key in RESPONSES and schema:
                    writer.typed_dict(RESPONSES[key], schema)
    wrapped = {(p, m) for p, m, _ in RESPONSES} | NO_BODY
    unknown = sorted(seen - wrapped)
    if unknown:
        fail(f"the spec has operations the client does not wrap: {unknown}. Add them to the client and RESPONSES.")
    missing = sorted(wrapped - seen)
    if missing:
        fail(f"operations the client wraps are gone from the spec: {missing}")

    form = form_of(spec["paths"][CONVERT]["post"])
    options = {
        "type": "object",
        "description": "Per-conversion options, named as the API names them. Which ones a pair takes is listed by "
        "formats.list(); the API refuses an option a pair does not take.",
        "properties": {k: v for k, v in form["properties"].items() if k not in NOT_OPTIONS},
    }
    writer.typed_dict("ConversionOptions", options)
    for name, operation_form in sorted(operation_forms.items()):
        writer.typed_dict(
            f"{pascal(name)}Options",
            {
                "type": "object",
                "description": f'Options of the {name} operation, for operations.run("{name}", options=...).',
                "properties": {k: v for k, v in operation_form["properties"].items() if k not in NOT_OPTIONS},
            },
        )

    body = "\n\n\n".join(writer.classes[name] for name in sorted(writer.classes))
    manifest = json.loads(NOTICE_MANIFEST.read_text(encoding="utf-8"))
    notice = manifest["notice"]
    spdx_lines = [
        f"# SPDX-License-Identifier: {notice['spdxLicense']}",
        *(f"# {line}" for line in notice["sourceHeaderLines"]),
    ]
    spdx_header = "\n".join(f"{line}  # noqa: E501" if len(line) > 120 else line for line in spdx_lines)
    header = (
        f"{spdx_header}\n"
        '"""Wire types of the Novitora API.\n\n'
        "Generated by scripts/generate.py from openapi/openapi.json. Do not edit: run\n"
        "`python scripts/generate.py` after the API's OpenAPI document changes.\n"
        '"""\n\n'
        "from __future__ import annotations\n\n"
        "import sys\n"
        f"from typing import {', '.join(name for name in TYPING_NAMES if name + '[' in body)}\n\n"
        "if sys.version_info >= (3, 11):\n"
        "    from typing import Literal, Required, TypedDict\n"
        "else:\n"
        "    from typing_extensions import Literal, Required, TypedDict\n\n"
        f"API_SPEC_VERSION = {json.dumps(spec.get('info', {}).get('version', 'unknown'))}\n"
        '"""The version of the OpenAPI document this library was built from."""\n'
    )
    names = ", ".join(json.dumps(n) for n in ["API_SPEC_VERSION", *sorted(writer.classes)])
    return f"{header}\n__all__ = [{names}]\n\n\n{body}\n"


def main() -> None:
    args = set(sys.argv[1:])
    if "--live" in args:
        if fetch_spec() != SPEC.read_text(encoding="utf-8"):
            print(
                f"generate: openapi/openapi.json differs from {SPEC_URL}. Run `python scripts/generate.py --fetch`, "
                "update the client for any new operation, and release.",
                file=sys.stderr,
            )
            sys.exit(2)
        print("generate: openapi/openapi.json matches the live spec")
        return
    if "--fetch" in args:
        SPEC.write_text(fetch_spec(), encoding="utf-8")
    text = render(json.loads(SPEC.read_text(encoding="utf-8")))
    if "--check" in args:
        if not OUT.exists() or OUT.read_text(encoding="utf-8") != text:
            fail("src/novitora/_types.py is out of date with openapi/openapi.json. Run `python scripts/generate.py`.")
        print("generate: src/novitora/_types.py is up to date")
        return
    OUT.write_text(text, encoding="utf-8")
    print(f"generate: wrote src/novitora/_types.py from spec version {json.loads(SPEC.read_text())['info']['version']}")


if __name__ == "__main__":
    main()
