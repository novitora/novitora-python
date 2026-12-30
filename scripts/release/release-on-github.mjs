#!/usr/bin/env node
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
// Usage: GITHUB_TOKEN=… GITHUB_REPOSITORY=<owner/name> GITHUB_SHA=<commit> node scripts/release/release-on-github.mjs <folder>
// Makes the release on GitHub from release.json and the list of parts in the folder. It begins as a draft, gets the list,
// and is published then, which makes the tag: a release that is out cannot be changed any more. It can be started again
// at any point: a draft that was left behind is made anew, and a release that is out is only checked. Where about.json
// says so, the tag of the first number (`v1`) moves along afterwards. When a newer version is out by then, neither that
// tag nor GitHub's "latest" goes back to this one. It needs only Node.js.
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const isNewer = (one, other) => {
  const at = one.findIndex((number, place) => number !== other[place]);
  return at >= 0 && one[at] > other[at];
};

export async function releaseOnGitHub({ release, list, repository, commit, movingMajorTag, send, say = () => {} }) {
  const { version, notes } = release;
  if (!version) throw new Error("release.json names no version");
  if (release.commit !== commit) throw new Error(`release.json is of ${release.commit}, this run of ${commit}`);
  const tag = `v${version}`;
  const base = `/repos/${repository}`;
  const commitOf = async (name) => {
    const ref = await send("GET", `${base}/git/ref/tags/${name}`, { missing: true });
    if (ref?.object.type !== "tag") return ref?.object.sha;
    return (await send("GET", `${base}/git/tags/${ref.object.sha}`)).object.sha;
  };

  const newer = [];
  for (let page = 1, refs = [0]; refs.length; page++) {
    refs = await send("GET", `${base}/git/matching-refs/tags/v?per_page=100&page=${page}`);
    for (const { ref } of refs) {
      const numbers = /^refs\/tags\/v(\d+)\.(\d+)\.(\d+)$/.exec(ref)?.slice(1).map(Number);
      if (numbers && isNewer(numbers, version.split(".").map(Number))) newer.push(numbers);
    }
    if (refs.length < 100) break;
  }

  const there = await commitOf(tag);
  if (there && there !== commit) throw new Error(`${tag} is already the tag of ${there}`);
  const out = await send("GET", `${base}/releases/tags/${tag}`, { missing: true });
  if (out && !out.draft) {
    if (!out.assets.some((one) => one.name === list.name)) throw new Error(`${tag} is out without its list of parts`);
    say(`${tag} is out already`);
  } else {
    for (const one of await send("GET", `${base}/releases?per_page=100`)) {
      if (one.draft && one.tag_name === tag) await send("DELETE", `${base}/releases/${one.id}`);
    }
    const draft = await send("POST", `${base}/releases`, {
      json: { tag_name: tag, target_commitish: commit, name: tag, body: notes, draft: true },
    });
    const address = `${draft.upload_url.replace(/\{.*$/, "")}?name=${encodeURIComponent(list.name)}`;
    await send("POST", address, { bytes: list.bytes });
    await send("PATCH", `${base}/releases/${draft.id}`, {
      json: { draft: false, make_latest: newer.length ? "false" : "true" },
    });
    const made = await commitOf(tag);
    if (made !== commit) throw new Error(`${tag} points at ${made}, not at ${commit}`);
    say(`${tag} is out`);
  }

  const major = tag.split(".")[0];
  if (movingMajorTag && newer.some(([first]) => `v${first}` === major)) {
    say(`${major} stays at a newer version`);
  } else if (movingMajorTag) {
    const before = await commitOf(major);
    if (before && before !== commit) {
      await send("PATCH", `${base}/git/refs/tags/${major}`, { json: { sha: commit, force: true } });
    } else if (!before) {
      await send("POST", `${base}/git/refs`, { json: { ref: `refs/tags/${major}`, sha: commit } });
    }
    if ((await commitOf(major)) !== commit) throw new Error(`${major} did not move`);
    say(`${major} points at ${tag}`);
  }
}

/** Calls GitHub's API. `missing: true` gives undefined for what is not there. */
export const sender =
  (token, api = "https://api.github.com") =>
  async (method, address, { json, bytes, missing } = {}) => {
    const response = await fetch(address.startsWith("/") ? api + address : address, {
      method,
      headers: {
        accept: "application/vnd.github+json",
        authorization: `Bearer ${token}`,
        "user-agent": "novitora-release",
        "x-github-api-version": "2022-11-28",
        ...((json || bytes) && { "content-type": "application/json" }),
      },
      body: json ? JSON.stringify(json) : bytes,
      signal: AbortSignal.timeout(60_000),
    });
    if (missing && response.status === 404) return undefined;
    const text = await response.text();
    if (!response.ok) throw new Error(`${method} ${new URL(response.url).pathname}: ${response.status} ${text}`);
    return text ? JSON.parse(text) : undefined;
  };

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  try {
    const [folder] = process.argv.slice(2);
    const { GITHUB_TOKEN: token, GITHUB_REPOSITORY: repository, GITHUB_SHA: commit } = process.env;
    if (!folder || !token || !repository || !commit) throw new Error("see the usage in the first lines");
    const name = readdirSync(folder).find((one) => one.endsWith(".spdx.json"));
    if (!name) throw new Error(`no list of parts in ${folder}`);
    await releaseOnGitHub({
      release: JSON.parse(readFileSync(join(folder, "release.json"), "utf8")),
      list: { name, bytes: readFileSync(join(folder, name)) },
      repository,
      commit,
      movingMajorTag: JSON.parse(readFileSync("scripts/release/about.json", "utf8")).moving_major_tag,
      send: sender(token),
      say: (text) => console.log(`release: ${text}`),
    });
  } catch (error) {
    console.error(`release: ${error.message}`);
    process.exit(1);
  }
}
