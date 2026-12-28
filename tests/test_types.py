# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Read by the type check: pyright says so when one of the "ignore" comments is not needed any more.
Only the last one runs."""

from __future__ import annotations

from typing import Optional

from typing_extensions import assert_type

from novitora import AsyncNovitora, FileInput, Novitora, types


def check(client: Novitora, file: FileInput, name: str) -> None:
    job = client.run("convert", {"file": file, "to": "a-format-of-2028"})
    assert_type(job, types.Job)
    client.run("compress-pdf", {"file": job})
    # A misspelt field, and a field of another tool.
    client.run("compress-pdf", {"file": file, "levl": "strong"})["id"]  # pyright: ignore
    client.wait(client.start("merge-pdf", {"file": file}))  # pyright: ignore
    client.run("a-tool-of-2028", {"anything": 1})["id"]
    client.run(name, {"anything": 1})["id"]
    data = client.wait(client.start("file-info", {"file": file}))["data"]
    if data:
        assert_type(data["page_count"], Optional[int])
        data["page_cuont"]  # pyright: ignore
    speech = client.run("transcribe", {"file": file, "deliver_to": "https://storage.example.com/text"})
    assert_type(speech, types.JobOf[types.TranscribeData])
    # A field that came later: a job you kept from before has none.
    speech["delivery"]  # pyright: ignore
    if delivery := speech.get("delivery"):
        assert_type(delivery["host"], str)
    assert_type(client.wait("job_1"), types.Job)
    for one in client.jobs.list(status="failed"):
        assert_type(one, types.Job)
    client.jobs.list(status=["failed", "canceled"])
    client.run("convert", {"file": file}, idempotencyKey="x")  # pyright: ignore
    assert_type(client.fonts.add({"file": file, "licensed": True}), types.Font)
    batch = client.batches.run("convert", {"files": [file, job], "to": "a-format-of-2028"})
    assert_type(batch, types.Batch)
    client.batches.start("merge-pdf", {"jobs": [{"files": [file]}, {"files": [job], "file_name": "all"}]})
    # This tool takes several files for one job, so its batch takes `jobs`. And a misspelt field in an entry.
    client.batches.run("merge-pdf", {"files": [file]})["id"]  # pyright: ignore
    client.batches.run("compress-pdf", {"jobs": [{"file": file, "levl": "strong"}]})["id"]  # pyright: ignore
    client.batches.run(name, {"files": [file], "anything": 1})["id"]
    client.batches.wait(batch, on_update=lambda one: print(one["counts"]["succeeded"]))
    client.download(batch)
    for one in client.jobs.list(batch_id=batch["id"], status="failed"):
        assert_type(one, types.Job)


async def check_async(client: AsyncNovitora, file: FileInput) -> None:
    job = await client.run("file-info", {"file": file})
    assert_type(job, types.JobOf[types.FileInfoData])
    (await client.run("compress-pdf", {"file": file, "levl": "strong"}))["id"]  # pyright: ignore
    page = await client.jobs.list(limit=3)
    assert_type(page["data"], "list[types.Job]")
    assert_type(await client.wait(job), types.JobOf[types.FileInfoData])
    assert_type(await client.wait("job_1"), types.Job)
    assert_type(await client.fonts.add({"file": file, "licensed": True}), types.Font)
    batch = await client.batches.run("convert", {"files": [file], "to": "pdf"})
    assert_type(await client.batches.wait(batch["id"]), types.Batch)
    async for one in client.batches.list(finished=True):
        assert_type(one, types.Batch)


def test_only_what_came_later_may_be_missing_at_run_time_too() -> None:
    assert "delivery" in types.JobOf.__optional_keys__
    assert {"id", "status", "data"} <= types.JobOf.__required_keys__
