// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
import assert from "node:assert/strict";
import { test } from "node:test";
import { releaseOnGitHub } from "./release-on-github.mjs";

const commit = "c".repeat(40);
const list = { name: "novitora-node-1.8.0.spdx.json", bytes: Buffer.from("{}") };

/** A small GitHub. `breaks` is the call that fails once. */
function gitHub({ breaks, tags = {} } = {}) {
  const state = { releases: [], tags: { ...tags }, calls: [] };
  let next = 1;
  const send = async (method, address, { json, bytes, missing } = {}) => {
    state.calls.push(`${method} ${address}`);
    if (breaks && `${method} ${address}`.includes(breaks)) {
      breaks = undefined;
      throw new Error("502");
    }
    const none = () => {
      if (missing) return undefined;
      throw new Error("404");
    };
    if (address.includes("/git/matching-refs/"))
      return Object.keys(state.tags).map((one) => ({ ref: `refs/tags/${one}` }));
    const [, tag] = /\/git\/ref\/tags\/(.+)$/.exec(address) ?? [];
    if (tag) return state.tags[tag] ? { object: { type: "commit", sha: state.tags[tag] } } : none();
    if (address.includes("/releases/tags/")) {
      return state.releases.find((one) => !one.draft && address.endsWith(`/${one.tag_name}`)) ?? none();
    }
    if (method === "PATCH" && address.includes("/git/refs/tags/")) {
      state.tags[address.split("/").at(-1)] = json.sha;
      return {};
    }
    if (method === "POST" && address.endsWith("/git/refs")) {
      state.tags[json.ref.split("/").at(-1)] = json.sha;
      return {};
    }
    if (method === "GET") return state.releases;
    if (method === "POST" && json) {
      const made = { ...json, id: next++, assets: [], upload_url: `https://uploads.example/${next - 1}/assets{?name}` };
      state.releases.push(made);
      return made;
    }
    if (method === "POST") {
      const made = state.releases.find((one) => address.startsWith(`https://uploads.example/${one.id}/`));
      made.assets.push({ name: new URL(address).searchParams.get("name"), size: bytes.length });
      return {};
    }
    const one = state.releases.find((other) => address.endsWith(`/releases/${other.id}`));
    if (method === "DELETE") state.releases.splice(state.releases.indexOf(one), 1);
    if (method === "PATCH") {
      Object.assign(one, json);
      if (!one.draft) state.tags[one.tag_name] = one.target_commitish;
    }
    return one;
  };
  return { state, send };
}
const release = { version: "1.8.0", commit, notes: "words" };
const run = (github, more = {}) =>
  releaseOnGitHub({ release, list, repository: "a/b", commit, send: github.send, ...more });

test("the list of parts is there before the release is out", async () => {
  const github = gitHub();
  await run(github);
  const [one] = github.state.releases;
  assert.equal(one.draft, false);
  assert.equal(one.body, "words");
  assert.deepEqual(
    one.assets.map((asset) => asset.name),
    [list.name],
  );
  assert.equal(github.state.tags["v1.8.0"], commit);
  const order = github.state.calls.map((call) => call.split(" ")[0]).join(" ");
  assert.equal(order, "GET GET GET GET POST POST PATCH GET");
  assert.equal(github.state.tags.v1, undefined);
});

test("started again after it broke off anywhere, it ends with one whole release", async () => {
  for (const breaks of ["POST /repos/a/b/releases", "uploads.example", "PATCH /repos/a/b/releases"]) {
    const github = gitHub({ breaks });
    await assert.rejects(run(github), /502/);
    await run(github);
    await run(github);
    assert.equal(github.state.releases.length, 1, breaks);
    assert.equal(github.state.releases[0].assets.length, 1, breaks);
    assert.equal(github.state.releases[0].draft, false, breaks);
  }
});

test("v1 moves only where it should, and only after the release is out", async () => {
  const github = gitHub({ tags: { v1: "a".repeat(40) } });
  await run(github, { movingMajorTag: true });
  assert.equal(github.state.tags.v1, commit);
  const calls = github.state.calls;
  assert.ok(calls.findIndex((one) => one.includes("refs/tags/v1")) > calls.findIndex((one) => one.startsWith("PATCH")));
  const first = gitHub();
  await run(first, { movingMajorTag: true });
  assert.equal(first.state.tags.v1, commit);
});

test("an old run that is started again takes nothing back", async () => {
  const newer = "e".repeat(40);
  for (const tags of [{ "v1.8.1": newer }, { "v1.10.0": newer }]) {
    const github = gitHub({ tags: { ...tags, v1: newer } });
    await run(github, { movingMajorTag: true });
    await run(github, { movingMajorTag: true });
    assert.equal(github.state.tags.v1, newer);
    assert.equal(github.state.releases[0].make_latest, "false");
  }
  const many = Object.fromEntries(Array.from({ length: 250 }, (_, number) => [`v1.7.${number}`, newer]));
  const github = gitHub({ tags: { ...many, "v2.0.0": newer, v1: newer } });
  await run(github, { movingMajorTag: true });
  assert.equal(github.state.tags.v1, commit);
  assert.equal(github.state.releases[0].make_latest, "false");
});

test("it stops when the tag, the commit or the release is another one", async () => {
  await assert.rejects(run(gitHub({ tags: { "v1.8.0": "d".repeat(40) } })), /already the tag/);
  await assert.rejects(run(gitHub(), { commit: "d".repeat(40) }), /this run of/);
  const github = gitHub();
  github.state.releases.push({ id: 9, tag_name: "v1.8.0", draft: false, assets: [] });
  await assert.rejects(run(github), /without its list/);
});
