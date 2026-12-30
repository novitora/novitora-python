// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
import assert from "node:assert/strict";
import { generateKeyPairSync, sign } from "node:crypto";
import { test } from "node:test";
import { checkSignature } from "./check-signature.mjs";

const { publicKey, privateKey } = generateKeyPairSync("ed25519");
const about = {
  package: "novitora",
  repository: "novitora/novitora-python",
  signing_keys: { k: publicKey.export({ format: "der", type: "spki" }).subarray(12).toString("base64") },
};
const files = { "a.whl": "sha256:1", "a.tar.gz": "sha256:2" };
const signed = { repository: "novitora-python", package: "novitora", version: "1.9.0", commit: "c", key: "k", files };

function check(changes = {}, given = {}) {
  const text = Buffer.from(JSON.stringify({ ...signed, ...changes }));
  const signature = sign(null, text, privateKey);
  checkSignature({ about, version: "1.9.0", commit: "c", files, text, signature, ...given });
}

test("our signature for exactly these files counts", () => {
  check();
  check({}, { files: { "a.tar.gz": "sha256:2", "a.whl": "sha256:1" } });
});

test("everything else stops the upload", () => {
  assert.throws(() => check({ key: "other" }), /a key we don't know/);
  assert.throws(() => check({ key: "constructor" }), /a key we don't know/);
  assert.throws(() => check({}, { signature: Buffer.alloc(64) }), /is false/);
  assert.throws(() => check({}, { text: Buffer.from(JSON.stringify({ ...signed, commit: "d" })) }), /is false/);
  assert.throws(() => check({ version: "1.8.0" }), /is for novitora-python: novitora 1.8.0/);
  assert.throws(() => check({ package: "other" }), /is for novitora-python: other/);
  assert.throws(() => check({ repository: "novitora-cli" }), /is for novitora-cli/);
  assert.throws(() => check({ commit: "d" }), /we signed commit d/);
  for (const one of [{}, { "a.whl": "sha256:1" }, { ...files, "b.whl": "sha256:3" }, { ...files, "a.whl": "sha256:9" }])
    assert.throws(() => check({}, { files: one }), /other files/);
});
