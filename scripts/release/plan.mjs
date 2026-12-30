#!/usr/bin/env node
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
// Usage: node scripts/release/plan.mjs [<file>]
// Says what the next release is, as JSON on the standard output or in the file: its version (null when nothing is due),
// the commit, the version before it, the commits between them with their pull requests, and the notes.
//
// It reads the Conventional Commits since the newest version tag. A feature raises the second number, a fix or a faster
// way the third one. A commit that asks for a new first number stops it: a person decides about that. It needs git with
// the whole history and Node.js, and no package. With TRIAL=true it gives the number of a trial instead. In a workflow
// it also writes `version` to the job's outputs.
import { execFileSync } from "node:child_process";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const SECTIONS = { feat: "Features", fix: "Bug Fixes", perf: "Performance Improvements", revert: "Reverts" };
const VERSION_TAG = /^v(\d+)\.(\d+)\.(\d+)$/;

const numbersOf = (tag) => VERSION_TAG.exec(tag).slice(1).map(Number);
const newestOf = (tags) =>
  tags
    .filter((tag) => VERSION_TAG.test(tag))
    .sort((a, b) => {
      const [one, two] = [numbersOf(a), numbersOf(b)];
      return one[0] - two[0] || one[1] - two[1] || one[2] - two[2];
    })
    .at(-1);

/** What one commit message asks for. */
export function readCommit(sha, message) {
  const [subject = "", ...rest] = message.replaceAll("\r\n", "\n").split("\n");
  const body = rest.join("\n");
  const [, type, scope, mark, text] = /^(\w+)(?:\(([^()]*)\))?(!)?: (.+)$/.exec(subject) ?? [];
  const reverted = /^Revert\b/i.test(subject) ? /This reverts commit ([0-9a-f]{7,40})/i.exec(body)?.[1] : undefined;
  const pullRequest = / \(#(\d+)\)$/.exec(subject)?.[1];
  return {
    sha,
    pull_request: pullRequest ? Number(pullRequest) : null,
    type: reverted ? "revert" : (type?.toLowerCase() ?? null),
    scope: scope || null,
    subject: (text ?? subject).replace(/ \(#\d+\)$/, ""),
    breaking: Boolean(mark) || /^[\s*|]*BREAKING[ -]CHANGE(?::| #)/im.test(message),
    reverted: reverted ?? null,
  };
}

/** The commits that count: one that was taken back before it went out is gone, together with what took it back. */
export function withoutTakenBack(commits) {
  const gone = new Set();
  for (const commit of commits) {
    const target =
      !gone.has(commit.sha) && commit.reverted && commits.find((one) => one.sha.startsWith(commit.reverted));
    if (target) gone.add(commit.sha).add(target.sha);
  }
  return commits.filter((one) => !gone.has(one.sha));
}

/** The version after `previous`, or null when no commit asks for one. */
export function nextVersion(previous, commits) {
  const breaking = commits.find((one) => one.breaking);
  if (breaking) {
    throw new Error(
      `${breaking.sha.slice(0, 7)} asks for a new first number. A person decides about that, not a commit message. See CONTRIBUTING.md.`,
    );
  }
  const [first, second, third] = numbersOf(previous);
  if (commits.some((one) => one.type === "feat")) return `${first}.${second + 1}.0`;
  if (commits.some((one) => ["fix", "perf", "revert"].includes(one.type))) return `${first}.${second}.${third + 1}`;
  return null;
}

/** The number of a trial: the next middle number with "rc" behind it, which nobody gets by accident. */
export function trialVersion(previous, form, tags) {
  const [first, second] = numbersOf(previous);
  const base = `${first}.${second + 1}.0${form}`;
  const used = tags.filter((tag) => tag.startsWith(`v${base}`)).map((tag) => Number(tag.slice(base.length + 1)));
  return `${base}${Math.max(0, ...used.filter(Number.isInteger)) + 1}`;
}

/** What a person wrote about this version, then the list of its changes. */
export function notesOf({ version, previous, date, repository, commits, written = "" }) {
  const address = `https://github.com/${repository}`;
  const lines = [`## [${version}](${address}/compare/${previous}...v${version}) (${date})`];
  for (const [type, title] of Object.entries(SECTIONS)) {
    const those = commits.filter((one) => one.type === type);
    if (!those.length) continue;
    lines.push("", `### ${title}`, "");
    for (const { sha, scope, subject, pull_request: number } of those) {
      const link = number ? ` ([#${number}](${address}/pull/${number}))` : "";
      lines.push(
        `* ${scope ? `**${scope}:** ` : ""}${subject}${link} ([${sha.slice(0, 7)}](${address}/commit/${sha}))`,
      );
    }
  }
  return `${[written.trim(), lines.join("\n")].filter(Boolean).join("\n\n")}\n`;
}

/** Reads the repository in the folder `cwd`. */
export function plan({ cwd = ".", trial = false } = {}) {
  const git = (...args) => execFileSync("git", args, { cwd, encoding: "utf8", maxBuffer: 64 * 1024 * 1024 }).trim();
  const about = JSON.parse(readFileSync(`${cwd}/scripts/release/about.json`, "utf8"));
  if (git("rev-parse", "--is-shallow-repository") === "true")
    throw new Error("the history is cut off: fetch all of it");
  const commit = git("rev-parse", "HEAD");
  const tags = git("tag", "--list", "v*").split("\n");
  const newest = newestOf(tags);
  const previous = newestOf(git("tag", "--list", "v*", "--merged", "HEAD").split("\n"));
  if (!newest) throw new Error("no version tag: fetch the tags");
  const commitTime = Number(git("log", "-1", "--format=%ct"));
  const result = {
    package: about.package,
    version: null,
    commit,
    commit_time: commitTime,
    previous: newest.slice(1),
    commits: [],
    notes: null,
  };
  // A newer version came out of a later commit, so this run is an old one that somebody started again.
  if (previous !== newest) return result;

  const commits = git("log", "--no-merges", "--format=%H%n%B%x00", `${previous}..HEAD`)
    .split("\0")
    .map((one) => one.trim())
    .filter(Boolean)
    .map((one) => readCommit(one.slice(0, 40), one.slice(41)));
  const counting = withoutTakenBack(commits);
  const version = trial ? trialVersion(previous, about.trial_form, tags) : nextVersion(previous, counting);
  const all = commits.map(({ sha, pull_request, type, subject }) => ({ sha, pull_request, type, subject }));
  if (!version) return { ...result, commits: all };
  if (trial) {
    const notes = "A trial of how we release. It brings nothing new, and nobody gets it without asking for this number.\n";
    return { ...result, version, commits: all, notes };
  }

  const file = `${cwd}/release-notes/${version}.md`;
  const notes = notesOf({
    version,
    previous,
    date: new Date(commitTime * 1000).toISOString().slice(0, 10),
    repository: about.repository,
    commits: counting,
    written: existsSync(file) ? readFileSync(file, "utf8") : "",
  });
  return { ...result, version, commits: all, notes };
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  try {
    const result = plan({ trial: process.env.TRIAL === "true" });
    const text = `${JSON.stringify(result, null, 2)}\n`;
    if (process.argv[2]) writeFileSync(process.argv[2], text);
    else process.stdout.write(text);
    if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `version=${result.version ?? ""}\n`);
    console.error(
      `plan: ${result.version ? `${result.version} after ${result.previous}` : `nothing to release after ${result.previous}`}`,
    );
  } catch (error) {
    console.error(`plan: ${error.message}`);
    process.exit(1);
  }
}
