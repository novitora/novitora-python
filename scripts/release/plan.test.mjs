// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { nextVersion, notesOf, plan, readCommit, trialVersion, withoutTakenBack } from "./plan.mjs";

const commit = (message, sha = "a".repeat(40)) => readCommit(sha, message);
const next = (...messages) =>
  nextVersion(
    "v1.7.3",
    messages.map((one) => commit(one)),
  );

test("a feature raises the second number, a fix the third one, everything else nothing", () => {
  assert.equal(next("feat: a (#1)", "fix: b"), "1.8.0");
  assert.equal(next("fix(api): a", "docs: b"), "1.7.4");
  assert.equal(next("perf: a"), "1.7.4");
  assert.equal(next("build: a", "ci: b", "chore(deps): c", "words without a type", "feature: d"), null);
  assert.equal(next(), null);
});

test("a trial has the next middle number, and counts on from the trials that are out", () => {
  const tags = ["v1.7.3", "v1.8.0-rc.1", "v1.8.0-rc.10", "v1.7.0-rc.12", "v1.8.0rc3"];
  assert.equal(trialVersion("v1.7.3", "-rc.", ["v1.7.3"]), "1.8.0-rc.1");
  assert.equal(trialVersion("v1.7.3", "-rc.", tags), "1.8.0-rc.11");
  assert.equal(trialVersion("v1.7.3", "rc", tags), "1.8.0rc4");
});

test("a commit that asks for a new first number stops the release, whatever its type is", () => {
  for (const message of [
    "feat!: a",
    "chore(api)!: a",
    "fix: a\n\nBREAKING CHANGE: b",
    "docs: a\n\ntext\nBREAKING-CHANGE: b",
    "ci: a\n\n* BREAKING CHANGE: b",
    "fix: a\n\nbreaking change: b",
  ]) {
    assert.throws(() => next("feat: z", message), /new first number/, message);
  }
  assert.equal(next("fix: say what a breaking change is"), "1.7.4");
  assert.equal(next("fix: a\n\nA commit that brings a\nbreaking change stops the release."), "1.7.4");
});

test("a message with the line ends of Windows reads the same", () => {
  const { pull_request, subject, type } = commit("feat: add retries (#42)\r\n\r\nDetails");
  assert.deepEqual({ pull_request, subject, type }, { pull_request: 42, subject: "add retries", type: "feat" });
});

test("a commit that was taken back before it went out does not count, and neither does what took it back", () => {
  const [one, two] = ["1".repeat(40), "2".repeat(40)];
  const feature = commit("feat: a (#1)", one);
  const back = commit(`Revert "feat: a (#1)" (#2)\n\nThis reverts commit ${one}.`, two);
  assert.deepEqual(withoutTakenBack([back, feature]), []);
  assert.equal(nextVersion("v1.7.3", withoutTakenBack([back])), "1.7.4");
});

test("the notes: what a person wrote, then the changes with their links", () => {
  const text = notesOf({
    version: "1.8.0",
    previous: "v1.7.3",
    date: "2027-01-02",
    repository: "novitora/novitora-node",
    commits: [commit("fix(cli): b"), commit("feat: a (#12)", "b".repeat(40)), commit("ci: c")],
    written: "By hand.\n",
  });
  assert.equal(
    text,
    `By hand.

## [1.8.0](https://github.com/novitora/novitora-node/compare/v1.7.3...v1.8.0) (2027-01-02)

### Features

* a ([#12](https://github.com/novitora/novitora-node/pull/12)) ([bbbbbbb](https://github.com/novitora/novitora-node/commit/${"b".repeat(40)}))

### Bug Fixes

* **cli:** b ([aaaaaaa](https://github.com/novitora/novitora-node/commit/${"a".repeat(40)}))
`,
  );
});

test("in a real repository: tags of trials do not count, and an old run started again releases nothing", (t) => {
  const cwd = mkdtempSync(join(tmpdir(), "novitora-plan-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const env = { ...process.env, GIT_CONFIG_GLOBAL: join(cwd, "none"), GIT_CONFIG_NOSYSTEM: "1" };
  for (const who of ["AUTHOR", "COMMITTER"]) {
    Object.assign(env, { [`GIT_${who}_NAME`]: "Test", [`GIT_${who}_EMAIL`]: "test@example.com" });
    env[`GIT_${who}_DATE`] = "2027-01-02T03:04:05Z";
  }
  const git = (...args) => execFileSync("git", args, { cwd, env, encoding: "utf8" }).trim();
  const save = (message) => git("commit", "-q", "--allow-empty", "-m", message);
  mkdirSync(join(cwd, "scripts/release"), { recursive: true });
  mkdirSync(join(cwd, "release-notes"));
  cpSync(new URL("./about.json", import.meta.url), join(cwd, "scripts/release/about.json"));
  writeFileSync(join(cwd, "release-notes/1.10.0.md"), "A word.\n");
  git("init", "-q", "-b", "main");
  git("add", "-A");
  save("feat: first");
  assert.throws(() => plan({ cwd }), /no version tag/);
  git("tag", "v1.9.0");
  git("tag", "v1.2.0");
  save("docs: nothing");
  git("tag", "v1");
  assert.equal(plan({ cwd }).version, null);
  save("feat: second (#7)\n\nWith a text\nof two lines.");
  git("tag", "v1.10.0-rc.1");
  save("fix: third");
  const due = plan({ cwd });
  assert.equal(due.version, "1.10.0");
  assert.equal(due.previous, "1.9.0");
  assert.equal(due.commit, git("rev-parse", "HEAD"));
  assert.equal(due.commit_time, Date.parse("2027-01-02T03:04:05Z") / 1000);
  assert.deepEqual(
    due.commits.map((one) => [one.type, one.pull_request, one.subject]),
    [
      ["fix", null, "third"],
      ["feat", 7, "second"],
      ["docs", null, "nothing"],
    ],
  );
  assert.match(due.notes, /^A word\.\n\n## \[1\.10\.0\]/);

  git("tag", "v1.10.0");
  assert.equal(plan({ cwd }).version, null);
  git("checkout", "-q", "HEAD~1");
  assert.equal(plan({ cwd }).version, null);
});
