# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""A company network: the only way out is a proxy, and the certificate is signed by somebody only the system knows."""

from __future__ import annotations

import json
import os
import socket
import ssl
import subprocess
import sys
import threading
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Dict, Iterator, List, Tuple

import pytest

PROGRAM = """
import asyncio, sys
from novitora import AsyncNovitora, Novitora
options = {"api_key": "nvt_live_eu_x", "retries": False}
work = ("convert", {"file": bytes(3_000_000), "to": "pdf"})
async def main():
    async with AsyncNovitora(**options) as client:
        return await client.run(*work)
job = asyncio.run(main()) if sys.argv[1] == "async" else Novitora(**options).run(*work)
print(job["status"], job["size"] > 3_000_000)
"""


def pipe(source: socket.socket, target: socket.socket) -> None:
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    finally:
        with suppress(OSError):
            target.shutdown(socket.SHUT_WR)


@pytest.fixture(scope="module")
def network(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Tuple[Path, int, List[str]]]:
    folder = tmp_path_factory.mktemp("network")

    def openssl(command: str) -> None:
        subprocess.run(["openssl", *command.split("|")], cwd=folder, check=True, capture_output=True)  # noqa: S603, S607

    new = "req|-newkey|rsa:2048|-nodes|-subj"
    openssl(f"{new}|/CN=Company CA|-x509|-days|2|-keyout|ca.key|-out|ca.pem")
    openssl(f"{new}|/CN=api.test|-keyout|api.key|-out|api.csr")
    (folder / "ext").write_text("subjectAltName=DNS:api.test")
    openssl("x509|-req|-in|api.csr|-CA|ca.pem|-CAkey|ca.key|-CAcreateserial|-days|2|-extfile|ext|-out|api.pem")

    class Api(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            size = len(self.rfile.read(int(self.headers["content-length"])))
            self.send_response(201)
            self.send_header("content-type", "application/json")
            answer = json.dumps({"id": "job_1", "status": "succeeded", "size": size}).encode()
            self.send_header("content-length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, format: str, *args: object) -> None:
            pass

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(folder / "api.pem", folder / "api.key")
    api = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    api.socket = context.wrap_socket(api.socket, server_side=True, do_handshake_on_connect=False)
    api.handle_error = lambda request, client_address: None
    through: List[str] = []

    class Proxy(BaseHTTPRequestHandler):
        def do_CONNECT(self) -> None:
            through.append(self.path)
            out = socket.create_connection(("127.0.0.1", api.server_port))
            self.send_response(200)
            self.end_headers()
            threading.Thread(target=pipe, args=(out, self.connection), daemon=True).start()
            pipe(self.connection, out)

        def log_message(self, format: str, *args: object) -> None:
            pass

    proxy = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    proxy.handle_error = lambda request, client_address: None
    for server in (api, proxy):
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
    yield folder, proxy.server_address[1], through
    for server in (api, proxy):
        server.shutdown()


def start(mode: str, port: int, env: Dict[str, str]) -> subprocess.CompletedProcess[str]:
    kept = {name: os.environ[name] for name in ("PATH", "SYSTEMROOT") if name in os.environ}
    network = {"NOVITORA_BASE_URL": "https://api.test", "HTTPS_PROXY": f"http://127.0.0.1:{port}"}
    command = [sys.executable, "-c", PROGRAM, mode]
    return subprocess.run(command, env={**kept, **network, **env}, capture_output=True, text=True, timeout=15)  # noqa: S603


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_sends_a_file_through_the_proxy_with_the_certificate_of_the_system(
    network: Tuple[Path, int, List[str]], mode: str
) -> None:
    folder, port, through = network
    done = start(mode, port, {"SSL_CERT_FILE": str(folder / "ca.pem")})
    assert done.stdout.strip() == "succeeded True", done.stderr
    assert through[-1] == "api.test:443"


def test_a_certificate_that_nobody_knows_is_still_refused(network: Tuple[Path, int, List[str]]) -> None:
    done = start("sync", network[1], {})
    assert done.returncode != 0
    assert "The connection to api.test failed" in done.stderr
    assert "SSL_CERT_FILE" in done.stderr
    assert "certificate" in done.stderr
