#!/usr/bin/env node
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
// Usage: node scripts/release/check-signature.mjs <version>
// Fails unless our signature stands on the branch `approvals` for this version, this commit, and exactly the files in dist/.
// The last job of the release runs it before the upload. The key that signs is not at GitHub. It needs only Node.js and git.
import { execFileSync } from "node:child_process";
import { createHash, createPublicKey, verify } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

/** Throws when something is not as we signed it. `keys` is name -> public Ed25519 key in Base64. */
export function checkSignature({ about, version, commit, files, text, signature }) {
  const signed = JSON.parse(text.toString("utf8"));
  const key = Object.hasOwn(about.signing_keys, signed.key) ? about.signing_keys[signed.key] : null;
  if (!key) throw new Error(`the signature is by a key we don't know: ${signed.key}`);
  const spki = Buffer.concat([Buffer.from("302a300506032b6570032100", "hex"), Buffer.from(key, "base64")]);
  if (!verify(null, text, createPublicKey({ key: spki, format: "der", type: "spki" }), signature))
    throw new Error("the signature is false");
  if (`novitora/${signed.repository}` !== about.repository || signed.package !== about.package || signed.version !== version)
    throw new Error(`the signature is for ${signed.repository}: ${signed.package} ${signed.version}`);
  if (signed.commit !== commit) throw new Error(`we signed commit ${signed.commit}, and this is ${commit}`);
  const sorted = (one) => JSON.stringify(Object.entries(one).sort());
  if (sorted(signed.files) !== sorted(files)) throw new Error("we signed other files");
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  try {
    const version = process.argv[2];
    if (!/^\d+\.\d+\.\d+[\w.-]*$/.test(version ?? "")) throw new Error("which version?");
    execFileSync("git", ["fetch", "--quiet", "--depth=1", "origin", "refs/heads/approvals"], { stdio: "inherit" });
    const signed = (end) => execFileSync("git", ["cat-file", "blob", `FETCH_HEAD:${version}${end}`]);
    const checksum = (name) => `sha256:${createHash("sha256").update(readFileSync(`dist/${name}`)).digest("hex")}`;
    checkSignature({
      about: JSON.parse(readFileSync("scripts/release/about.json", "utf8")),
      version,
      commit: process.env.GITHUB_SHA,
      files: Object.fromEntries(readdirSync("dist").map((name) => [name, checksum(name)])),
      text: signed(".json"),
      signature: signed(".json.sig"),
    });
    console.log(`check-signature: we signed exactly these files as ${version}`);
  } catch (error) {
    console.error(`check-signature: ${error.message}`);
    process.exit(1);
  }
}
