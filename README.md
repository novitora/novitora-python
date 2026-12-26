# Novitora Python library

> [!IMPORTANT]
> The beta preview of the Novitora API has ended. Calls answer 404 until the new version of the API opens, and that
> version will need a new API key. We are preparing a release of this library for it. The
> [API changelog](https://novitora.com/docs/api/changelog) says what has ended.

[![PyPI](https://img.shields.io/pypi/v/novitora)](https://pypi.org/project/novitora/)

The official Python library for the [Novitora API](https://novitora.com/docs/api). Use it to convert files between
formats from your own code: documents, images, audio, video, ebooks and more. It has a synchronous and an `asyncio`
client, and full type hints.

## Install

```sh
pip install novitora
```

It needs Python 3.10 or later.

## Usage

Create an API key on your [Novitora API keys page](https://novitora.com/account/api-keys) and set it as `NOVITORA_API_KEY`.

```python
from novitora import Novitora

client = Novitora()  # reads NOVITORA_API_KEY

result = client.convert("report.docx", to="pdf")
result.save("report.pdf")
```

`file` can be a path, `bytes`, or an open binary file. The source format comes from the file name's extension; pass
`from_` when there is none:

```python
with open("photo", "rb") as f:
    jpg = client.convert(f, filename="photo", from_="heic", to="jpg").read()
```

`convert()` waits until the file is ready, so you get the result back even when a conversion runs longer than one
HTTP request. The result keeps the API's answer:

```python
result.file_id  # "f4c1..."
result.file_name  # "report.pdf"
result.download_link  # works without a key for an hour; save the file
```

Use the client as a context manager, or call `client.close()`, to close its connections.

### Async

```python
import asyncio
from novitora import AsyncNovitora


async def main() -> None:
    async with AsyncNovitora() as client:
        result = await client.convert("slides.pptx", to="pdf")
        await result.save("slides.pdf")


asyncio.run(main())
```

### Conversion options

Some conversions take options, such as a width for images or a bitrate for audio. Ask the API which ones a pair
accepts:

```python
pairs = client.formats.list()["conversions"]
print(next(p["options"] for p in pairs if p["source"] == "png" and p["target"] == "webp"))

client.convert("photo.png", to="webp", options={"resizeWidth": 1200, "stripMetadata": True})
```

`formats.list()` needs no API key.

A GIF made from a video takes its frames a second from `frameRate` (1 to 30). A video converted to MP4, WebM, MKV
or MOV keeps one sound track unless you pass `keepAllAudio`, and its text subtitles only with `keepSubtitles`:

```python
client.convert("clip.mp4", to="gif", options={"frameRate": 15}).save("clip.gif")

client.convert("film.mkv", to="mp4", options={"keepAllAudio": True, "keepSubtitles": True}).save("film.mp4")
```

### Long conversions

By default `convert()` waits up to 30 minutes (`max_wait`, in seconds). You can also return as soon as the API has
accepted the file and pick the job up later:

```python
from novitora import PendingJob

job = client.convert("lecture.mp4", to="mp3", wait=False)
if isinstance(job, PendingJob):
    # ... later, perhaps in another process
    result = client.jobs.wait(job.file_id, max_wait=3600, notice=job.notice)
    result.save("lecture.mp3")
```

`jobs.retrieve(file_id)` reads a job's status once, and `jobs.delete_files(file_id)` deletes the uploaded and
converted files as soon as you have what you need.

### Signed URLs

A signed URL lets a script, an agent or another service run one kind of conversion without seeing your API key. Make it on
your server:

```python
signed = client.sign(from_="png", to="webp", expires_in=600)
```

and use it anywhere, with no key:

```python
with Novitora(api_key="") as keyless:
    keyless.convert("photo.png", signed_url=signed["url"]).save("photo.webp")
```

### Files at an address

Pass `file_url` instead of a file and the API fetches the file itself, so it never passes through your server. The
source format comes from the address's extension; pass `from_` when it has none:

```python
client.convert(file_url="https://example.com/reports/q3.docx", to="pdf")
client.convert(file_url="https://example.com/download?id=42", from_="docx", to="pdf")
```

When the API cannot fetch it, you get a `FileImportError` whose `reason` says why: `URL_REFUSED` (not a public
address), `URL_UNREACHABLE`, `URL_HTTP_ERROR`, `URL_WRONG_TYPE`, `URL_TIMEOUT`, `URL_TOO_MANY_REDIRECTS`, `URL_EMPTY`,
`URL_DRIVE_CONFIRMATION`, `URL_TOO_LARGE` or `IMPORT_FAILED`.

### Other operations

Merging PDFs, splitting one, OCR, compressing a PDF or an image, turning images into a PDF and removing a photo's
metadata are operations. List them and their options, then run one:

```python
client.operations.list()  # needs no API key

client.operations.run("merge", files=["cover.pdf", "report.pdf"]).save("merged.pdf")
client.operations.run("ocr", file="scan.png", options={"language": "deu"}).save("scan.pdf")

photo = client.operations.run("remove-metadata", file="photo.jpg")
photo.save("clean.jpg")
if photo.data:
    print(photo.data["removed"])  # what came out: the location, camera, author, dates and more, with their values
    print(photo.data["left"])  # what is still in the file, such as its colour profile
```

Name bytes or a stream in `files` as `(filename, file)`. `run()` waits like `convert()`, takes the same `wait`
arguments and raises the same errors. `MergeOptions`, `OcrOptions` and the other `...Options` types list each
operation's options.

### Webhooks

Instead of waiting, the API can POST to your server when a job ends. Give one job its own address:

```python
client.convert(
    "lecture.mp4",
    to="mp3",
    wait=False,
    webhook_url="https://example.com/hooks/novitora",
    webhook_secret=os.environ["NOVITORA_WEBHOOK_SECRET"],  # 16 to 256 characters of your choice
)
```

or register an endpoint that gets every job of the key (at most 5 a key):

```python
endpoint = client.webhooks.create("https://example.com/hooks/novitora")
endpoint["secret"]  # "whsec_...": shown only now, so store it

client.webhooks.list()
client.webhooks.deliveries(limit=20)  # what each endpoint answered
client.webhooks.delete(endpoint["id"])
```

Endpoint deliveries always carry an `X-Novitora-Signature` header; per-job `webhook_url` deliveries carry it when you pass
`webhook_secret`. Check it with `verify_webhook()` against the raw body, before parsing it, and answer 400 when it raises:

```python
from novitora import WebhookVerificationError, verify_webhook


@app.post("/hooks/novitora")  # Flask
def novitora_hook():
    try:
        event = verify_webhook(
            request.get_data(), request.headers.get("X-Novitora-Signature"), os.environ["NOVITORA_WEBHOOK_SECRET"]
        )
    except WebhookVerificationError:
        return "", 400
    if event["type"] == "job.completed":
        print(event["data"]["fileId"], event["data"]["downloadLink"])
    return "", 200
```

It refuses a signature older or newer than 5 minutes. A delivery can arrive more than once, so skip an event `id` you
have already handled.

### Credits

Read the credits left in the API wallet for your key's account:

```python
from novitora import NotFoundError, Novitora

client = Novitora()

try:
    wallet = client.credits.retrieve()
    print(f"Credits left: {wallet['balance']} (top up at {wallet['topUpUrl']})")
except NotFoundError:
    print("This key has no API wallet, or the API wallet is not enabled.")
```

`credits.retrieve()` is available on `AsyncNovitora` too (`await client.credits.retrieve()`). It requires an API key
(signed URLs cannot read the wallet) and raises `NotFoundError` (404) when the API wallet is switched off or the key has
no API wallet.

## Errors

Every error the library raises is a `NovitoraError`. When the API answers with an error status you get an `APIError`
subclass that names it:

```python
from novitora import APIError, ConversionFailedError, PaymentRequiredError, RateLimitError

try:
    client.convert("scan.pdf", to="docx")
except ConversionFailedError as error:
    print("The file could not be converted:", error, error.reason)
except PaymentRequiredError as error:
    print("Payment required:", error.reason or error.code or error)
except RateLimitError:
    print("Slow down")
except APIError as error:
    print(error.status_code, error, "request", error.request_id)
```

| Status    | Error                                     |
| --------- | ----------------------------------------- |
| 400       | `BadRequestError`                         |
| 401       | `AuthenticationError`                     |
| 402       | `PaymentRequiredError`                    |
| 403       | `PermissionDeniedError`                   |
| 404       | `NotFoundError`                           |
| 409       | `ConflictError`                           |
| 413       | `PayloadTooLargeError`                    |
| 415       | `UnsupportedMediaTypeError`               |
| 422       | `UnprocessableEntityError`                |
| 429       | `RateLimitError`                          |
| 5xx       | `InternalServerError`                     |
| no answer | `APIConnectionError`, `APITimeoutError`   |

A conversion the API ran but could not finish raises `ConversionFailedError`, and a job that is still running when
`max_wait` runs out raises `JobTimeoutError` with its `file_id`, so you can wait again. A file the API could not fetch
from `file_url` raises `FileImportError` (400, 413 or 500) instead of the status's own class. Every `APIError` exposes
`reason`, `limit` and `retry_after` when the API sent them. Quote `request_id` when you ask us about a failed request.

### Refusal codes

When the API refuses to start a job before any work begins, nothing is charged and `reason` tells the refusals apart:

| Status | Error                                        | `reason`                  | Details                                                                                                                                            |
| ------ | -------------------------------------------- | ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| 402    | `PaymentRequiredError`                       | `WALLET_EMPTY`            | The key's API wallet does not have enough credits left for the job. `limit` has `wallet`, `needed`, `balance` and `topUpUrl` (where an admin adds credits). |
| 403    | `PermissionDeniedError`                      | `INSUFFICIENT_SCOPE`      | The key does not hold the scope the call needs (`read`, `convert`, `operations`, `files:delete` or `webhooks`); any call can get it, not only jobs. `limit` has `scope` (the one needed) and `granted` (what the key holds). A team member adds it at https://novitora.com/account/api-keys. |
| 403    | `PermissionDeniedError`                      | `KEY_HAS_NO_WALLET`       | The key spends no API wallet (made before API wallets, its maker left the team, or the team was deleted). `limit` has `wallet` and `topUpUrl` (where to make a new key as a current member of a team with an API wallet). |
| 429    | `RateLimitError`                             | `TOO_MANY_JOBS_IN_FLIGHT` | Account already has as many jobs queued or running as it may. `limit` has `load` (`all`, `heavy` or `gpu`), `jobsInFlight` and `maxJobsInFlight`.  |
| 429    | `RateLimitError`                             | `MONTHLY_LIMIT_REACHED`   | Monthly API calls are used up until the first of the next month (UTC); answered only until API jobs are paid for from the API wallet.              |
| 429    | `RateLimitError`                             | *(none)*                  | Over the key's calls this minute. Wait `retry_after` seconds.                                                                                      |
| 503    | `InternalServerError` (`status_code == 503`) | `CREDITS_UNAVAILABLE`     | The API wallet could not be checked just then, so nothing was held or charged. Wait `retry_after` (60 s) and retry.                                |
| 503    | `InternalServerError` (`status_code == 503`) | `UPLOAD_CHECKS_BUSY`      | Every reader that checks uploaded files is in use, so the file has not been checked yet. Wait `retry_after` seconds and retry.                     |
| 503    | `InternalServerError` (`status_code == 503`) | *(none)*                  | A service the API needs was busy or could not be reached. Retry shortly.                                                                           |

`WALLET_EMPTY`, `KEY_HAS_NO_WALLET` and `CREDITS_UNAVAILABLE` are answered only while API jobs are paid for from the
API wallet. Every 429, `CREDITS_UNAVAILABLE` and `UPLOAD_CHECKS_BUSY` carry a `Retry-After` header
(`error.retry_after`, in seconds).

Pass `wait=False` when you want to distinguish a refusal to start a job from a transient error while polling its status:

```python
from novitora import (
    InternalServerError,
    Novitora,
    PaymentRequiredError,
    PendingJob,
    PermissionDeniedError,
    RateLimitError,
)

client = Novitora()
job = None
try:
    job = client.convert("scan.pdf", to="docx", wait=False)
except PaymentRequiredError as error:
    if error.reason == "WALLET_EMPTY":
        limit = error.limit or {}
        print(
            f"API wallet empty (need {limit.get('needed')}, left {limit.get('balance')}). Top up at {limit.get('topUpUrl')}"
        )
    else:
        raise
except PermissionDeniedError as error:
    if error.reason == "KEY_HAS_NO_WALLET":
        limit = error.limit or {}
        print(f"This key spends no API wallet. Create a new key at {limit.get('topUpUrl')}")
    else:
        raise
except RateLimitError as error:
    if error.reason == "TOO_MANY_JOBS_IN_FLIGHT":
        limit = error.limit or {}
        print("Concurrent job cap reached:", limit.get("load"), "retry in", error.retry_after, "s")
    elif error.reason == "MONTHLY_LIMIT_REACHED":
        print("Monthly calls used up; resets in", error.retry_after, "s")
    else:
        print("Per-minute rate limit; retry in", error.retry_after, "s")
except InternalServerError as error:
    if error.status_code == 503 and error.reason == "CREDITS_UNAVAILABLE":
        print("API wallet check unavailable; retry in", error.retry_after or 60, "s")
    elif error.status_code == 503 and error.reason == "UPLOAD_CHECKS_BUSY":
        print("Upload checks busy; retry in", error.retry_after, "s")
    elif error.status_code == 503 and error.retry_after is not None:
        print("Service temporarily busy; retry in", error.retry_after, "s")
    elif error.status_code == 503:
        print("Service temporarily busy; retry shortly")
    else:
        raise

if job is not None:
    result = client.jobs.wait(job.file_id) if isinstance(job, PendingJob) else job
    result.save("scan.docx")
```

## Retries and timeouts

Requests that are safe to repeat (reading a job, listing formats, reading credits, deleting files) are retried twice on connection
errors and on 408, 429 and 5xx answers other than 501, with a short exponential backoff that honours `Retry-After` up
to 60 seconds. Starting a conversion or an operation is retried only when the API refused it before starting (429 and
503), so a file is never converted twice. That covers `TOO_MANY_JOBS_IN_FLIGHT`, per-minute 429s, `CREDITS_UNAVAILABLE`,
`UPLOAD_CHECKS_BUSY` and transient 503s: the library waits the `Retry-After` it gives (up to 60 seconds), and once
retries run out — or immediately when `Retry-After` is longer, as with `MONTHLY_LIMIT_REACHED` — raises the matching
error with `reason`, `limit` and `retry_after`. Each HTTP request may take 5 minutes.

```python
client = Novitora(max_retries=4, timeout=60)
```

## Configuration

| Argument          | Default                                              |                                          |
| ----------------- | ---------------------------------------------------- | ---------------------------------------- |
| `api_key`         | `NOVITORA_API_KEY`                                   | `""` for signed URLs and `formats.list()` |
| `base_url`        | `NOVITORA_BASE_URL`, then `https://api.novitora.com` |                                          |
| `timeout`         | 300                                                  | seconds per HTTP request                 |
| `max_retries`     | 2                                                    |                                          |
| `default_headers` |                                                      | sent with every request                  |
| `http_client`     |                                                      | your own `httpx.Client` (or `AsyncClient`) |

## Versioning

The package follows semantic versioning. Its major version follows the API's (`/v1`), and `API_SPEC_VERSION` says
which build of the API's OpenAPI document the types come from. The Node.js library is
[`@novitora/sdk`](https://www.npmjs.com/package/@novitora/sdk), and the command-line tool is
[`novitora`](https://www.npmjs.com/package/novitora).

## Support

Questions and bugs: [GitHub issues](https://github.com/novitora/novitora-python/issues) or the [help page](https://novitora.com/docs/api/help).
Security reports: see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE) — see [NOTICE](NOTICE) for ownership and licence boundary details.

Official Novitora client by Uptraff Ltd (MIT-licensed client software and documentation; Novitora API, service, and brand remain proprietary to Uptraff Ltd - https://novitora.com/terms).
