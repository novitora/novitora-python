#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Writes the generated half of the library from openapi/openapi.json and names.json.

Usage:
    python scripts/generate.py            write src/novitora/types.py, _resources.py and _tools.py
    python scripts/generate.py --fetch    download the live document into openapi/openapi.json first
    python scripts/generate.py --check    fail if those files are not what the document and names.json produce
    python scripts/generate.py --live     fail if openapi/openapi.json differs from the live document

    types.py       the shapes of everything the API takes and answers, as TypedDicts. Loaded only when somebody uses it
    _resources.py  one method for each call in names.json, for both clients
    _tools.py      what run() and start() take for each tool, alone and in a batch, for editors and type checkers only

Nothing there is edited by hand. A call that is missing in names.json stops the generator, so a new call never gets a
public name by accident. names.json is the same file in every language; Python writes the names in snake_case.
"""

from __future__ import annotations

import json
import keyword
import os
import re
import subprocess
import sys
import textwrap
import urllib.request
from pathlib import Path
from typing import Any, NoReturn

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "openapi" / "openapi.json"
NAMES = ROOT / "names.json"
OUT = ROOT / "src" / "novitora"
NOTICE = json.loads((ROOT / "notices" / "ownership-notice.json").read_text(encoding="utf-8"))["notice"]
SPEC_URL = os.environ.get("NOVITORA_SPEC_URL", "https://api.novitora.com/v1/openapi.json")
TOOL = re.compile(r"^/v1/tools/([a-z0-9-]+)$")
BATCH = re.compile(r"^/v1/batches/([a-z0-9-]+)$")
"""Starts one tool on many files."""


def fail(message: str) -> NoReturn:
    print(f"generate: {message}", file=sys.stderr)
    raise SystemExit(1)


def snake(name: str) -> str:
    return re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", name).lower()


def pascal(name: str) -> str:
    return "".join(part.capitalize() for part in name.split("-"))


def ref_of(schema: Any) -> str | None:
    ref = schema.get("$ref") if isinstance(schema, dict) else None
    return ref.split("/")[-1] if ref else None


def doc(text: str | None, indent: str) -> str:
    clean = " ".join((text or "").replace("\\", "\\\\").replace('"""', "'''").split())
    if not clean:
        return ""
    clean += " " if clean.endswith('"') else ""
    lines = textwrap.wrap(clean, 116 - len(indent), break_long_words=False, break_on_hyphens=False)
    lines[0] = f'"""{lines[0]}'
    return "".join(f"{indent}{line}\n" for line in [*lines[:-1], f'{lines[-1]}"""'])


def type_of(schema: dict[str, Any], *, files: bool = False) -> str:
    if files and schema.get("x-group") == "file" and ("maxLength" in schema or schema.get("type") == "array"):
        return "Sequence[FileInput]" if schema.get("type") == "array" else "FileInput"
    if name := ref_of(schema):
        return name
    if options := schema.get("anyOf") or schema.get("oneOf"):
        return union([type_of(option, files=files) for option in options])
    if "enum" in schema:
        return f"Literal[{', '.join(repr(value) for value in schema['enum'])}]"
    kinds = schema.get("type")
    if isinstance(kinds, list):
        return union([type_of({**schema, "type": kind}, files=files) for kind in kinds])
    if kinds == "array":
        items = type_of(schema.get("items", {}), files=files)
        return f"Sequence[{items}]" if files else f"List[{items}]"
    if kinds == "object":
        extra = schema.get("additionalProperties")
        return f"Dict[str, {type_of(extra) if isinstance(extra, dict) and extra else 'Any'}]"
    return {"string": "str", "integer": "int", "number": "float", "boolean": "bool", "null": "None"}.get(kinds, "Any")


def union(kinds: list[str]) -> str:
    unique = list(dict.fromkeys(kinds))
    if len(unique) == 1:
        return unique[0]
    if "None" in unique:
        return f"Optional[{union([kind for kind in unique if kind != 'None'])}]"
    return f"Union[{', '.join(unique)}]"


def render_types(spec: dict[str, Any], calls: list[dict[str, Any]]) -> str:
    inputs = {body_of(call) for call in calls} - {None}
    # What an input is made of is an input too.
    for name in list(inputs):
        inputs |= set(re.findall(r'"#/components/schemas/(\w+)"', json.dumps(spec["components"]["schemas"][name])))
    out = [
        '"""The shapes of what the API takes and answers.\n\nEvery field of an answer is always there, but for those that came'
        " later: an answer you kept from before has none\nof them. New ones can come, so skip what you do not know. In what"
        " you send, every field may be left out here: the API\nlooks at that when the call is made.\n"
        '"""\n\n',
        "from __future__ import annotations\n\nimport sys\n",
        "from typing import Any, Dict, Generic, List, Literal, Optional, Sequence, TypeVar\n\n",
        "from ._files import FileInput\n\n",
        "if sys.version_info >= (3, 11):\n    from typing import TypedDict\nelse:\n    from typing_extensions import TypedDict\n\n",
        'Data = TypeVar("Data")\n\n\n',
    ]
    for name, schema in spec["components"]["schemas"].items():
        sent = name in inputs
        fields = schema.get("properties", {})
        if any(keyword.iskeyword(field) or not field.isidentifier() for field in fields):
            fail(f"{name} has a field that Python cannot write as a name")
        written = {}
        for field, value in fields.items():
            kind = "Optional[Data]" if name == "Job" and field == "data" else type_of(value, files=sent)
            written[field] = f"\n    {field}: {kind}\n{doc(value.get('description'), '    ')}"
        title = "JobOf" if name == "Job" else name
        base = "TypedDict"
        # A field that came later may be missing. It stands in a class of its own, so the others still count as always
        # there, for type checkers and for what reads these classes at run time: that does not see `NotRequired` here.
        late = [] if sent else [field for field in fields if field not in schema.get("required", [])]
        if late:
            base = f"_{title}Later"
            out.append(f"class {base}(TypedDict, total=False):\n")
            out.append('    """What came later: an answer you kept from before has none of it."""\n')
            out += [*[written.pop(field) for field in late], "\n\n"]
        out.append(
            f"class {title}({base}{', Generic[Data]' if name == 'Job' else ''}{', total=False' if sent else ''}):\n"
        )
        out.append(doc(schema.get("description"), "    ") or '    """What the API takes here."""\n')
        out += [*written.values(), "\n\n"]
        if name == "Job":
            out.append('Job = JobOf[Dict[str, Any]]\n"""One run of a tool. ``data`` has the facts it found."""\n\n\n')
    return "".join(out).rstrip() + "\n"


def check_names(spec: dict[str, Any]) -> None:
    """The document comes over the network, and its names become names in our code. So each one has to be a plain name: a
    piece of code would be published with the library. Texts are safe, because they only become comments."""

    def need(what: str, value: object, form: str) -> None:
        if not isinstance(value, str) or not re.fullmatch(form, value, re.ASCII):
            fail(f"the document has {what} that is no plain name: {json.dumps(value)}")

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            if "$ref" in value and not isinstance(value["$ref"], dict):
                need("a reference", value["$ref"], r"#/components/\w+/[\w-]+")
            if "x-data-schema" in value:
                need("a schema", ref_of(value["x-data-schema"]) or value["x-data-schema"], r"\w+")
            kinds = value.get("discriminator")
            for one in (kinds.get("mapping") or {}).values() if isinstance(kinds, dict) else ():
                need("a reference", one, r"(#/components/schemas/)?\w+")
        for one in value.values() if isinstance(value, dict) else value if isinstance(value, list) else ():
            walk(one)

    walk(spec)
    components = spec["components"]
    for part in components.values():
        for name in part:
            need("a component", name, r"[\w-]+")
    for name in components["schemas"]:
        need("a schema", name, r"[A-Za-z]\w*")
    parameters = list(components.get("parameters", {}).values())
    for path, methods in spec["paths"].items():
        need("an address", path, r"(/([\w.-]+|\{[a-z]\w*\}))+")
        for method, operation in methods.items():
            if method == "parameters":
                parameters += operation
            elif isinstance(operation, dict) and "operationId" in operation:
                need("a method", method, r"get|put|post|delete|patch|head|options")
                need("a call", operation["operationId"], r"\w+")
                parameters += operation.get("parameters", [])
    for one in parameters:
        if "$ref" not in one:
            need("a parameter", one.get("name"), r"[\w-]+" if one.get("in") == "header" else r"[A-Za-z]\w*")


def calls_of(spec: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {**operation, "id": operation["operationId"], "method": method.upper(), "path": path}
        for path, methods in spec["paths"].items()
        for method, operation in methods.items()
        if isinstance(operation, dict) and "operationId" in operation
    ]


def tool_of(call: dict[str, Any], address: re.Pattern[str]) -> str | None:
    found = address.match(call["path"]) if call["method"] == "POST" else None
    return found[1] if found else None


def body_of(call: dict[str, Any]) -> str | None:
    return ref_of(call.get("requestBody", {}).get("content", {}).get("application/json", {}).get("schema"))


def render_resources(spec: dict[str, Any], calls: list[dict[str, Any]], names: dict[str, Any]) -> str:
    others = [call for call in calls if not (tool_of(call, TOOL) or tool_of(call, BATCH))]
    known = {call["id"] for call in others}
    for call in others:
        if call["id"] not in names["calls"]:
            fail(f"{call['method']} {call['path']} ({call['id']}) has no entry in names.json")
    if gone := set(names["calls"]) - known:
        fail(f"names.json names calls that the document does not have: {', '.join(sorted(gone))}")

    groups: dict[str, list[tuple[str, str]]] = {}
    for call in others:
        public = names["calls"][call["id"]]
        if not public:
            continue
        group, method = public.split(".")
        parameters = [
            spec["components"]["parameters"][ref_of(one)] if ref_of(one) else one for one in call.get("parameters", [])
        ]
        path = [one["name"] for one in parameters if one["in"] == "path"]
        query = [one for one in parameters if one["in"] == "query"]
        body = body_of(call)
        must = call.get("requestBody", {}).get("required", False)
        answer = next((value for code, value in call["responses"].items() if code.startswith("2")), {})
        shape = ref_of(answer.get("content", {}).get("application/json", {}).get("schema"))
        fields = spec["components"]["schemas"].get(shape or "", {}).get("properties", {})
        is_list = "next_cursor" in fields and "data" in fields

        arguments = ["self", *[f"{name}: str" for name in path]]
        if body:
            arguments.append(f"input: t.{body}" if must else f"input: Optional[t.{body}] = None")
        if query:
            arguments.append("*")
        for one in query:
            kind = type_of(one["schema"])
            many = re.fullmatch(r"List\[(.*)\]", kind)
            arguments.append(
                f"{one['name']}: Optional[{f'Union[{many[1]}, Sequence[{many[1]}]]' if many else kind}] = None"
            )
        arguments.append("**options: Unpack[RequestOptions]")
        address = re.sub(r"\{(\w+)\}", r"{segment(\1)}", call["path"])
        parts = [f'"{call["method"]}"', f'f"{address}"' if path else f'"{address}"']
        if query:
            parts.append("query={" + ", ".join(f'"{one["name"]}": {one["name"]}' for one in query) + "}")
        if body:
            parts.append("json=input" if must else "json=input or {}")
        if call.get("security") == []:
            parts.append("auth=False")
        if any(one["name"] == "Idempotency-Key" for one in parameters):
            parts.append("takes_key=True")
        elif call["method"] not in ("GET", "DELETE") and call["id"] not in names["safeToRepeat"]:
            parts.append("only_refused=True")
        for mode in ("", "Async"):
            if is_list:
                kind = f"{mode}Pages[t.{ref_of(fields['data']['items'])}]"
                run = f"{mode}Pages(self._client, Call({', '.join(parts)}), options)"
                head = "def"
            else:
                kind = f"t.{shape}" if shape else "None"
                run = f"{'await ' if mode else ''}self._client.json(Call({', '.join(parts)}), options)"
                head = "async def" if mode else "def"
            text = (
                f"    {head} {snake(method)}({', '.join(arguments)}) -> {kind}:\n"
                f"{doc(call.get('summary'), '        ')}        return {run}\n"
            )
            groups.setdefault(mode + pascal(group), []).append((method, text))

    out = [
        '"""One method for each call of the API, for both clients."""\n\nfrom __future__ import annotations\n\n',
        "import sys\nfrom typing import TYPE_CHECKING, Optional, Sequence, Union\n\n",
        "from ._pages import AsyncPages, Pages\nfrom ._runners import quiet\nfrom ._steps import Call, RequestOptions, segment\n\n",
        "if sys.version_info >= (3, 11):\n    from typing import Unpack\nelse:\n    from typing_extensions import Unpack\n\n",
        "if TYPE_CHECKING:\n    from . import types as t\n    from ._runners import AsyncRunner, Runner\n\n\n",
    ]
    for name, methods in sorted(groups.items()):
        runner = "AsyncRunner" if name.startswith("Async") else "Runner"
        # ``list`` as a method would hide the built-in one inside the class, so it stands last.
        ordered = sorted(methods, key=lambda one: one[0] == "list")
        out.append(
            f"@quiet\nclass {name}:\n    def __init__(self, client: {runner}) -> None:\n        self._client = client\n\n"
        )
        out.append("\n".join(text for _, text in ordered) + "\n\n")
    return "".join(out).rstrip() + "\n"


def render_tools(calls: list[dict[str, Any]]) -> str:
    tools = [(tool, call) for call in calls if (tool := tool_of(call, TOOL))]
    batches = [(tool, call) for call in calls if (tool := tool_of(call, BATCH))]
    if unknown := {tool for tool, _ in batches} - {tool for tool, _ in tools}:
        fail(f"there are batches of tools that the document does not have: {', '.join(sorted(unknown))}")
    out = [
        "# pyright: reportOverlappingOverload=false\n",
        '"""What run() and start() take for each tool. Only type checkers and editors read this file."""\n\n',
        "from __future__ import annotations\n\nimport sys\n",
        "from typing import Any, Callable, Literal, Mapping, Optional, Protocol, overload\n\n",
        "from . import types as t\nfrom ._steps import RequestOptions\n\n",
        "if sys.version_info >= (3, 11):\n    from typing import Unpack\nelse:\n    from typing_extensions import Unpack\n",
        '\n\nclass InputDoesNotFitTheTool:\n    """What a type checker sees when a field is misspelt: nothing can be done with it."""\n',
    ]
    for name, of, usual, asynchronous, waits in (
        ("Run", tools, "Job", False, True),
        ("AsyncRun", tools, "Job", True, True),
        ("Start", tools, "Job", False, False),
        ("AsyncStart", tools, "Job", True, False),
        ("RunBatch", batches, "Batch", False, True),
        ("AsyncRunBatch", batches, "Batch", True, True),
        ("StartBatch", batches, "Batch", False, False),
        ("AsyncStartBatch", batches, "Batch", True, False),
    ):
        out.append(f"\n\nclass {name}(Protocol):\n")
        known = ", ".join(json.dumps(tool) for tool, _ in of)
        update = f"on_update: Optional[Callable[[t.{usual}], object]] = None, "
        wait = f"max_wait: Optional[float] = None, {update}" if waits else ""
        define = "async def" if asynchronous else "def"
        star = "*, " if waits else ""
        for tool, call in of:
            result = f"t.JobOf[t.{call['x-data-schema']}]" if "x-data-schema" in call else f"t.{usual}"
            out.append(
                f'    @overload\n    {define} __call__(self, tool: Literal["{tool}"], input: t.{body_of(call)}, {star}{wait}'
                f"**options: Unpack[RequestOptions]) -> {result}:\n{doc(call.get('summary'), '        ')}        ...\n\n"
            )
        # Without this one a slip would fall through to the last one, which takes everything.
        out.append(
            f"    @overload\n    {define} __call__(self, tool: Literal[{known}], input: Mapping[str, Any], {star}{wait}"
            f'**options: Unpack[RequestOptions]) -> InputDoesNotFitTheTool:\n        """A field is misspelt, belongs to'
            f' another tool, or has the wrong type."""\n        ...\n\n'
        )
        out.append(
            f"    @overload\n    {define} __call__(self, tool: str, input: Mapping[str, Any], {star}{wait}"
            f'**options: Unpack[RequestOptions]) -> t.{usual}:\n        """A tool that is newer than this library."""\n        ...\n'
        )
    return "".join(out)


def formatted(name: str, text: str) -> str:
    head = f"# SPDX-License-Identifier: {NOTICE['spdxLicense']}\n"
    head += "".join(f"# {line}{'  # noqa: E501' if len(line) > 118 else ''}\n" for line in NOTICE["sourceHeaderLines"])
    head += "# Generated by scripts/generate.py from openapi/openapi.json and names.json. Do not edit.\n"
    done = subprocess.run(
        [sys.executable, "-m", "ruff", "format", "--stdin-filename", str(OUT / name), "-"],
        input=head + text,
        capture_output=True,
        encoding="utf-8",
        cwd=ROOT,
    )
    return done.stdout if done.returncode == 0 else fail(f"{name}: {done.stderr}")


def fetch() -> str:
    request = urllib.request.Request(SPEC_URL, headers={"accept": "application/json", "user-agent": "novitora-python"})
    with urllib.request.urlopen(request, timeout=60) as response:
        spec = json.load(response)
    if not spec.get("openapi") or not spec.get("paths"):
        fail(f"{SPEC_URL} did not return an OpenAPI document")
    return json.dumps(spec, indent=2, ensure_ascii=False) + "\n"


def main(arguments: set[str]) -> None:
    if "--live" in arguments:
        if fetch() != SPEC.read_text(encoding="utf-8"):
            print(
                f"generate: openapi/openapi.json differs from {SPEC_URL}. Run with --fetch, and release.",
                file=sys.stderr,
            )
            raise SystemExit(2)
        print("generate: openapi/openapi.json matches the live document")
        return
    if "--fetch" in arguments:
        SPEC.write_text(fetch(), encoding="utf-8")
    spec = json.loads(SPEC.read_text(encoding="utf-8"))
    check_names(spec)
    calls = calls_of(spec)
    files = {
        "types.py": render_types(spec, calls),
        "_resources.py": render_resources(spec, calls, json.loads(NAMES.read_text(encoding="utf-8"))),
        "_tools.py": render_tools(calls),
    }
    for name, text in files.items():
        path, done = OUT / name, formatted(name, text)
        if "--check" not in arguments:
            path.write_text(done, encoding="utf-8")
        elif not path.exists() or path.read_text(encoding="utf-8") != done:
            fail(f"src/novitora/{name} is out of date. Run `uv run python scripts/generate.py`.")
    print(f"generate: {', '.join(files)} {'are up to date' if '--check' in arguments else 'written'}")


if __name__ == "__main__":
    main(set(sys.argv[1:]))
