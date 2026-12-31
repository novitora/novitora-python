# Novitora Python library

[![PyPI](https://img.shields.io/pypi/v/novitora)](https://pypi.org/project/novitora/)

The official library for the [Novitora API](https://novitora.com/docs/api): convert, compress, merge, split and edit
documents, images, audio and video from your own code. With and without `asyncio`, and with full type hints.

## Install

```sh
pip install novitora
```

Python 3.11 or later. See [Where it runs](#where-it-runs) for the tested versions and systems.

## Start

Make a key on your [API keys page](https://novitora.com/account/api-keys) and set it as `NOVITORA_API_KEY`.

```python
from novitora import Novitora, from_path, save

client = Novitora()  # reads NOVITORA_API_KEY

job = client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"})
save(client.download(job), "invoice.pdf")
```

`run()` sends the file, waits until the job ends, and gives you the job, a plain `dict`. If the connection breaks it
repeats the request, and never makes a second job.

With `asyncio` the names are the same:

```python
import asyncio
from novitora import AsyncNovitora, from_path, save


async def main() -> None:
    async with AsyncNovitora() as client:
        job = await client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"})
        await save(client.download(job), "invoice.pdf")


asyncio.run(main())
```

## Every tool

The first value is the tool, the second its fields, with the names from the [docs](https://novitora.com/docs/api). Your
editor knows them all.

```python
client.run("merge-pdf", {"files": [from_path("cover.pdf"), from_path("report.pdf")]})
client.run("compress-pdf", {"file": "https://novitora.com/samples/offer.pdf"})
client.run("remove-background", {"file": from_path("photo.jpg")})

facts = client.run("file-info", {"file": from_path("report.pdf")})["data"]
if facts:
    print(facts["page_count"])
```

A tool that is newer than your version of this library works too, by its name.

### What a file can be

| You give                                   | It means                                                            |
| ------------------------------------------ | ------------------------------------------------------------------- |
| `from_path("invoice.docx")`                | A file on this machine                                              |
| `"https://…"`                              | A link. The API fetches it                                          |
| `"file_…"`, `"job_…"`                      | A file or a job you already have                                    |
| A job, or one of its `outputs`             | The result of one tool goes into the next, also before it has ended |
| `File(data, "photo.heic")`                 | Bytes, or a file opened with `"rb"`, with a name                    |
| Bytes, or a file opened with `"rb"`        | The file itself                                                     |
| `from_stream(stream, name=…, size=…)`      | A file that is still on its way, see [below](#files-of-any-size)    |

Text is never read as a path. So an address that a visitor types can never make your server send one of its own files.

### When a visitor fills in the fields

Take the fields you want out of a visitor's form, one by one, and never hand over the form as it is:

```python
from novitora import File, Novitora


def convert_for(client: Novitora, form, upload):
    return client.run("convert", {"file": File(upload.file, upload.filename), "to": form["to"], "max_credits": 5})
```

`client.run("convert", dict(form))` would let a stranger set every field. `webhook_url` and `deliver_to` send your
results to an address of theirs, `max_credits` and `expires_in` are your limits, and `reference` is your own note. Text
in `file` can be a link that the API fetches, or the id of a file or a job of your team, also one of another visitor. So
take text only when you mean to, and check that it begins with `https://`.

Several tools for one file? Send it once:

```python
film = client.files.upload(from_path("film.mov"))
client.run("convert", {"file": film, "to": "mp4"})
client.run("convert", {"file": film, "to": "mp3"})
```

Files of up to 20 MB in all travel with the job, and `jobs.delete()` deletes them with it. Bigger ones, those beside a
link or an id, and those you upload are sent on their own; `files.delete(id)` deletes such a file before its 24 hours
are over. The job has the id in `inputs`.

## Files of any size

A file from a store, from a visitor or from another program does not have to be saved first. `from_stream` sends it in
parts while it arrives:

```python
import urllib.request
from novitora import from_stream

with urllib.request.urlopen("https://novitora.com/samples/film.mp4") as film:
    file = from_stream(film, name="film.mp4", size=int(film.headers["content-length"]))
    client.run("convert", {"file": file, "to": "mp3"})
```

It takes everything that has a `read(size)` or gives bytes in a loop, and with `AsyncNovitora` both may be `async`. The
library holds at most 64 MB of it at a time, and a connection that breaks costs one part, not the whole file.

- **`size`** is the exact number of bytes. When the stream has more or fewer, nothing starts, and the error has both
  numbers. Without `size` the library collects the whole file first, up to 95 MB or up to your `max_in_memory`, and
  refuses more.
- **A stream can be read only once.** Make a new one before you make the same call again.

### From a store, and back

Amazon S3, with `boto3`. Cloudflare R2 is the same with its own `endpoint_url`:

```python
import boto3

s3 = boto3.client("s3")
film = s3.get_object(Bucket="films", Key="talk.mov")
file = from_stream(film["Body"], name="talk.mov", size=film["ContentLength"])
job = client.run("convert", {"file": file, "to": "mp4"})

result = client.download(job)
s3.upload_fileobj(result, "films", result.name)
```

Google Cloud Storage, with `google-cloud-storage`:

```python
from google.cloud import storage

films = storage.Client().bucket("films")
film = films.get_blob("talk.mov")
with film.open("rb") as stream:
    job = client.run("convert", {"file": from_stream(stream, name="talk.mov", size=film.size), "to": "mp4"})

result = client.download(job)
with films.blob(result.name).open("wb") as target:
    for data in result:
        target.write(data)
```

Azure Blob Storage, with `azure-storage-blob`:

```python
import os
from azure.storage.blob import BlobServiceClient

azure = BlobServiceClient.from_connection_string(os.environ["AZURE_STORAGE_CONNECTION_STRING"])
films = azure.get_container_client("films")
film = films.download_blob("talk.mov")
job = client.run("convert", {"file": from_stream(film.chunks(), name="talk.mov", size=film.size), "to": "mp4"})

result = client.download(job)
films.upload_blob(result.name, result, length=result.size)
```

Can your store make a link that opens the file? Then give that link as `file`, and nothing goes through your program.
The result can go straight into your store too: [Your own storage](https://novitora.com/docs/api/your-storage).

## Wait, or don't

```python
from novitora import has_ended

# Up to a minute. Then you get the job as it is, and wait() goes on.
job = client.run("convert", {"file": from_path("film.mov"), "to": "mp4"}, max_wait=60)
if not has_ended(job):
    job = client.wait(job)

# Not at all. Wait later, also in another program: the id is enough.
started = client.start("convert", {"file": from_path("film.mov"), "to": "mp4"})
client.wait(started["id"])
```

`max_total` is another limit, for all of the call:

- `max_wait` limits only the waiting. Then you get the job as it is, and nothing is lost.
- `max_total` limits sending, repeats and waiting together, and in `download()` and `save()` the fetching. Then you get
  an `APITimeoutError`, with the `job` if there is one, and with the `idempotency_key`.
- Both are in seconds and can stand together.

A job can succeed and still have something to say, such as "a font was replaced". `fail_on_warnings` makes that an
error, for every warning (`True`) or for those that you name:

```python
from novitora import JobWarningError

invoice = {"file": from_path("invoice.docx"), "to": "pdf"}
try:
    client.run("convert", invoice, max_total=600, fail_on_warnings=["font_replaced", "left_out"])
except JobWarningError as error:
    print(error)  # the job is on the error, and its result can be fetched
```

## Save the result

```python
save(client.download(job), "out/")  # a folder, made when it is missing: the file keeps its name
data = client.download(job).bytes()
for file in client.jobs.outputs(job["id"]):
    save(client.download(file), "out/")
```

A job with several files gives a ZIP, and the loop gives them one by one: `job["outputs"]` has only the first 100. A
download that breaks goes on where it stopped. Standalone uploads (`files.upload()`, `from_stream()`, batch files, and
files over 20 MB in `run()`) and single-file downloads are checked by their SHA-256 checksum: a part or download whose
bytes changed on the way is sent or fetched again, and a damaged file never gets its name. Results are deleted after 24
hours, or as soon as you have them:

```python
save(client.download(job), "out/", then_delete=True)
```

When the file is whole and on your disk, the job is deleted from our servers, and with it what the library sent for it.
A file that you uploaded or named by its id stays. When the job has a file that you did not save, such as the text that
`ocr-pdf` gives beside the PDF, only what you saved is deleted, and a line in the log says so.

## Many files at once

A batch runs one tool on up to 1,000 files. You wait once, and get one ZIP:

```python
from pathlib import Path

paths = sorted(Path("scans").iterdir())
batch = client.batches.run("compress-pdf", {"files": [from_path(path) for path in paths]})

print(batch["counts"]["succeeded"], "of", batch["counts"]["total"], "files are done")
for failure in batch["failures"] or []:
    print(paths[failure["batch_index"]], failure["error"]["message"])
if batch["counts"]["succeeded"]:
    save(client.download(batch), "scans.zip")
```

`files` takes everything that `file` takes in `run()`. A file that fails is no error: it costs nothing, and the others go
on. `failures` has the first 100, and `jobs.list(batch_id=…, status="failed")` all of them. An error means that the batch
did not start, or that nobody can tell.

Give `jobs` when the files need options of their own, or when a job takes several files. Each entry is what `run()` takes:

```python
client.batches.run(
    "convert",
    {
        "jobs": [
            {"file": from_path("invoice.docx"), "to": "pdf"},
            {"file": from_path("photo.jpg"), "to": "png", "width": 800},
        ]
    },
)
```

Files on your machine are sent first, four at a time. The API takes 300 a minute, so 1,000 files need more than three
minutes; the library waits for that by itself. They stay for 24 hours, or until `files.delete()`.

A big batch can take hours. So start it, and wait later or in another program. Each result is there as soon as its own
job has ended:

```python
batch_id = client.batches.start("compress-pdf", {"files": [from_path("cover.pdf"), from_path("report.pdf")]})["id"]
client.batches.wait(batch_id, on_update=lambda batch: print(batch["counts"]["succeeded"]))

for one in client.jobs.list(batch_id=batch_id, status="succeeded"):
    save(client.download(one), f"out/{one.get('batch_index')}/")
```

That loop is also the way when there is no ZIP: after a cancel, or for more than 5,000 files or 10 GB (500 files or 1 GB
before you buy credits). `batches.list()`, `batches.get(id)`, `batches.cancel(id)` and `batches.delete(id)` do the rest.

## Never pay twice

Each call of `run()` has a repeat key of its own, which covers the repeats inside that call. If your whole program may
run twice, give a key that names the work:

```python
client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"}, idempotency_key="order-1042")
```

The same key with the same file and fields gives the same job, for at least 24 hours. It works the same way for a batch,
and then no file is kept or paid a second time.

When the connection stays broken, or something on our side does, nobody can tell whether the job was started. The error
has the key, so you can make the same call again later:

```python
from novitora import APIConnectionError, ServerError

try:
    client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"})
except (APIConnectionError, ServerError) as error:
    # With a job on it, the work has begun, so wait on. Without one, the key keeps it from being done twice.
    if error.job:
        client.wait(error.job)
    else:
        client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"}, idempotency_key=error.idempotency_key)
```

For `batches.run()` it is `error.batch` and `batches.wait(error.batch)`.

## Webhooks

```python
from flask import Flask, request
from novitora import handle_webhook

app = Flask(__name__)


def finished(job):
    print(job["id"], job["download_url"])


@app.post("/novitora")
def novitora_webhook():
    return handle_webhook(request.get_data(), request.headers, {"job.succeeded": finished})
```

It reads `NOVITORA_WEBHOOK_SECRET`, checks the signature and skips an event it had before. When your function raises, we
send the event again. We wait 15 seconds for the answer, so put long work into a queue.

<details>
<summary>FastAPI</summary>

```python
from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
from novitora import handle_webhook_async

app = FastAPI()


def finished(job):  # or with async
    print(job["id"], job["download_url"])


@app.post("/novitora")
async def novitora_webhook(request: Request):
    answer = await handle_webhook_async(await request.body(), request.headers, {"job.succeeded": finished})
    return PlainTextResponse(answer.text, answer.status)
```

</details>
<details>
<summary>Django</summary>

```python
from django.http import HttpResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST
from novitora import handle_webhook


def finished(job):
    print(job["id"], job["download_url"])


@csrf_exempt
@require_POST
def novitora_webhook(request):
    answer = handle_webhook(request.body, request.headers, {"job.succeeded": finished})
    return HttpResponse(answer.text, status=answer.status)
```

</details>
<details>
<summary>Several processes or servers</summary>

Each process remembers for itself which events it had, and gunicorn starts several. They need a place that they share,
here Redis:

```py
class Seen:
    def take(self, id, seconds):
        if redis.set(f"novitora:{id}", "running", nx=True, ex=seconds):
            return "new"
        return redis.get(f"novitora:{id}")  # a client with decode_responses=True

    def done(self, id, seconds):
        redis.set(f"novitora:{id}", "done", ex=seconds)

    def free(self, id):
        redis.delete(f"novitora:{id}")


handle_webhook(body, headers, handlers, store=Seen())
```

An event has the same id at each address of yours, so give every address names of its own.

</details>
<details>
<summary>The secret, batches and doing it yourself</summary>

- **The secret:** `client.webhooks.create({"url": …, "events": …})` makes a webhook for all your jobs and shows its
  `secret` once. To hear about a single job, name an address in its `webhook_url`: those calls are signed with another
  secret, the one in `client.jobs.webhook_secret()`.
- **A new secret:** give both while you change it, `secret=[new, old]`, or put both into `NOVITORA_WEBHOOK_SECRET` with a
  space between them.
- **No secret to keep:** after `pip install "novitora[public-keys]"`, give
  `public_keys=client.webhooks.public_keys()["public_keys"]`, and as `endpoint_id` the webhook's `id`, or for a job's own
  `webhook_url` the `webhook_endpoint_id` of `client.account.get()`.
- **A batch** calls its `webhook_url` once, at its end: `{"batch.finished": …}`.
- **What goes wrong** is written to the logger `novitora`.
- **Only the check:** `verify_webhook(body, headers, secret=…)` gives the event, or raises a `WebhookVerificationError`.
  Skip an `id` you have had.

</details>

## Everything else

```python
for job in client.jobs.list(status="failed"):  # all of them; .page() gives the first page
    print(job["id"], job["error"])

client.jobs.cancel(started["id"])
client.jobs.delete(started["id"])  # the job, its results and the files that came with it
client.tools.get("convert", from_format="docx", to="pdf")  # options and price
client.account.get()  # credits and limits
```

Also `files`, `fonts`, `formats`, `webhooks`, `deliveries` and `passes`. `client.request("GET", "/v1/…")` makes any other call.

## In a web page

Never put an API key into a page. Make a pass on your server and give the page its `token`; the
[Node.js library](https://www.npmjs.com/package/@novitora/sdk) runs there:

```python
token = client.passes.create({"tools": ["convert"], "max_credits": 5})["token"]
```

## Errors

All of them are a `NovitoraError`.

| Error                                   | When                                                                                 |
| --------------------------------------- | ------------------------------------------------------------------------------------ |
| `JobFailedError`                        | The job failed or was canceled. `job` and `code` say more. It cost nothing           |
| `JobWarningError`                       | It succeeded, with a warning that `fail_on_warnings` names. `job`, `warnings`        |
| `InvalidRequestError`                   | 400, 413, 415, 422: `param` names the field                                          |
| `AuthenticationError`                   | 401: the key is wrong or over                                                        |
| `PaymentRequiredError`                  | 402: no credits, or a cap is reached                                                 |
| `PermissionDeniedError`                 | 403: this key may not do that                                                        |
| `NotFoundError`, `ConflictError`        | 404, 409                                                                             |
| `RateLimitError`                        | 429: `retry_after` says in how many seconds to come back                             |
| `ServerError`                           | 5xx: our fault. `job` or `idempotency_key` lead on, see above                        |
| `APIError`                              | Any other, such as 410: we had to take the tool away                                 |
| `APIConnectionError`, `APITimeoutError` | No answer. `job` or `idempotency_key` lead on, see above                             |
| `NovitoraError` itself                  | A slip, or a file here. The latter is also Python's own, such as `FileNotFoundError` |

Each `APIError` has `message`, `status`, `code`, `param`, `retryable`, `docs_url` and `request_id`. New codes can
appear.

## Settings

```python
import os

client = Novitora(
    api_key=os.environ["MY_KEY"],  # or a function that gives one
    base_url="https://gateway.example.com/novitora",  # or NOVITORA_BASE_URL
    timeout=60,  # one request, in seconds
    retries=False,  # never send anything twice
    telemetry=False,  # see below
    proxy="http://proxy.example.com:8080",  # or HTTPS_PROXY and NO_PROXY
)
```

A request is tried three times at most: after a lost connection, a 5xx or a 429. A pause of more than a minute goes to
you. What a batch sends waits as long as the API says that the minute is full, for five minutes at most. Waiting for a
job or a batch goes on through a break of five minutes, or for as long as `max_wait` says.

Make one client and keep it: several threads, event loops and forked processes can share it. A `with` block, or
`close()`, closes its connections.

The library uses the proxy and the certificates of the system. `ssl_context` takes an `ssl.SSLContext` of your own, for
a client certificate. A SOCKS proxy needs `pip install "novitora[socks]"`. A `base_url` with `http://` sends the key and
the files unencrypted: that is for a test, or for your own network.

## See what it does

```python
client = Novitora(on_event=print)
```

`on_event` gets a small dict for each thing that happens:

| `type`     | When                                                                                        |
| ---------- | ------------------------------------------------------------------------------------------- |
| `run`      | `run()` or `batches.run()` begins or ends: `tool`, `state`, `ms`                            |
| `call`     | A request has ended, with all its tries: `call`, `status`, `attempts`, `ms`, `request_id`   |
| `retry`    | A try went wrong and another one follows: `reason`, `wait_ms`                               |
| `progress` | A file of more than 20 MB is on its way to us, or a result on its way to you: `bytes`, `of` |
| `job`      | A job or a batch has another `status`                                                       |

All events of one `run()` have the same number in `run`. None has your key, a link, a file name, the value of an option
or your `reference`, and the library sends none of them to us. New types and new fields can come, so let through what you do not
know. When your function raises an error, the work goes on. It is a plain function also with `AsyncNovitora`, and the
parts of a big file call it from threads. The library waits for it, so keep it short.

`NOVITORA_LOG=debug` in the environment writes the same as lines to the standard error output, without a change in your
code. With `logging` they come from `novitora`, at the level `DEBUG`. The HTTP library below has a log of its own, and at
that level it shows the headers of each answer, where the name of a result can stand.

For OpenTelemetry run `pip install "novitora[otel]"`. A `run()` becomes a span, with one for each request below it, and
below that one for each try:

```python
from novitora.otel import open_telemetry

client = Novitora(on_event=open_telemetry())
```

Writing to us about an error? `json.dumps(error_report(error))` has what we need to look for it (the version, the
request, its id, how many tries), and nothing secret either.
## What a request tells us

The library calls Novitora only when your program does. With a request it says:

- **Who asks:** the library and its version, the version of Python, the system and the processor, as in
  `User-Agent: novitora-python/1.10.0 (CPython/3.14.1; linux x86_64)`, and from the second try on which one it is, in
  `Novitora-Attempt`.
- **How your calls before it ended:** for a start, an upload, a wait or a download, and for any other call without an
  answer, whether it went well, was refused, ran out of time, broke off, came damaged or was stopped, after how many
  milliseconds, and the id of our answer. It stands in one header:
  `Novitora-Last-Call: start;end=ok;ms=412;id=req_5tK2vN8qLwYb, download;end=broken;ms=5310`.

So we see when a version of the library fails for its users, also where the request did not reach us. No file name,
address, text or key is in it. It goes to the API alone, not to the addresses of uploads and results. `telemetry=False`
switches the second part off.

## Where it runs

<!-- places -->

Tested as it is published, on:

- Python 3.11, 3.12, 3.13, 3.14 and 3.15 on Linux, macOS and Windows, with and without `asyncio`
- Python 3.11 and 3.15 on Alpine Linux
- the oldest and the newest versions of the packages it needs
- servers on Linux that split into processes: gunicorn with preload, Celery and a pool of processes

<!-- /places -->

## Support

Questions and bugs: [GitHub issues](https://github.com/novitora/novitora-python/issues) or the
[help page](https://novitora.com/docs/api/help). Security reports: see [SECURITY.md](SECURITY.md).

How we test, release and support our packages: [how we test](https://novitora.com/docs/api/how-we-test).

## License

[MIT](LICENSE) — see [NOTICE](NOTICE) for ownership and licence boundary details.

Official Novitora client by Uptraff Ltd (MIT-licensed client software and documentation; Novitora API, service, and brand remain proprietary to Uptraff Ltd - https://novitora.com/terms).
