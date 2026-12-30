// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
import assert from "node:assert/strict";
import { test } from "node:test";
import { checkLockFile, checkScript, checkWorkflow, readYaml } from "./check-workflows.mjs";

const lock = "'.github/workflows/release.yml':";
const workflow = ({ top = "permissions: {}", job = "", steps = "" } = {}) => `name: Release
on: push
${top}
jobs:
  build:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    steps:
      - uses: some/action@v1
      - run: npm ci --ignore-scripts
  publish:
    runs-on: ubuntu-latest
${job || "    permissions:\n      id-token: write # why"}
    steps:
      - uses: actions/checkout@v7.0.1
        with:
          persist-credentials: false
${steps}
`;
const wrong = (options, name = "release.yml") => checkWorkflow(name, workflow(options), lock).join("\n");

test("a job that only reads may install, one that hands over may not", () => {
  assert.equal(wrong(), "");
  for (const command of ["npm ci --ignore-scripts", "npm install -g npm", "node scripts/build.mjs", "curl x | sh"]) {
    assert.match(wrong({ steps: `      - run: ${command}` }), /job publish: may write, and runs/, command);
    assert.match(
      wrong({ steps: `      - name: x\n        run: |\n          true\n          ${command}` }),
      /runs "/,
      command,
    );
  }
  assert.match(wrong({ steps: "      - uses: some/action@v1" }), /may write, and runs some\/action/);
  assert.match(wrong({ job: "    environment: npm", steps: "      - run: npm ci" }), /job publish/);
  assert.equal(wrong({ steps: "      - run: node scripts/check-npm-version.mjs" }), "");
});

test("no stored secret, no right for all, and no right that is not written out", () => {
  assert.match(
    // biome-ignore lint/suspicious/noTemplateCurlyInString: it is what a workflow says
    wrong({ steps: "      - env:\n          A: ${{ secrets.NPM_TOKEN }}\n        run: x" }),
    /stored secret/,
  );
  assert.match(
    // biome-ignore lint/suspicious/noTemplateCurlyInString: it is what a workflow says
    wrong({ steps: "      - env:\n          VERSION: ${{ SECRETS['A'] }}\n        run: x" }),
    /stored secret/,
  );
  assert.match(wrong({ top: "permissions:\n  contents: write" }), /to all of its jobs/);
  assert.match(wrong({ top: "" }), /does not say what it may do/);
  assert.match(wrong({ job: "    permissions: write-all", steps: "      - run: npm ci" }), /not written out/);
  assert.match(wrong({ job: "    permissions: { id-token: write }", steps: "      - run: npm ci" }), /plain way/);
  assert.match(wrong({ job: '    "permissions":\n      id-token: write' }), /plain way/);
  assert.match(checkWorkflow("ci.yml", workflow(), lock).join(), /not in actions\.lock/);
});

test("a script that hands over gets only the version", () => {
  const publish = (file) => wrong({ steps: `      - run: scripts/stage-npm.sh "out/${file}"` });
  // biome-ignore lint/suspicious/noTemplateCurlyInString: it is what a workflow says
  assert.equal(publish("novitora-sdk-${VERSION}.tgz"), "");
  // biome-ignore lint/suspicious/noTemplateCurlyInString: it is what a workflow says
  for (const file of ["${{github.head_ref}}", "${OTHER}.tgz", "$(id).tgz", "../x.tgz"])
    assert.notEqual(publish(file), "", file);
  assert.match(wrong({ steps: "      - run: |\n          npm \\\n            exec x" }), /stranger's program/);
});

test("no way to write a line hides a stranger's program", () => {
  const block = (...lines) =>
    wrong({ steps: ["      - run: |", ...lines.map((one) => `          ${one}`)].join("\n") });
  for (const lines of [
    ["npx x"],
    ["# a comment \\", "npx x"],
    ["npm  exec x"],
    ["npm \\", "  exec x"],
    ["npm\\", "  exec x"],
    ["np\\", "x x"],
  ]) {
    assert.match(block(...lines), /stranger's program/, lines.join(" / "));
    assert.notDeepEqual(checkScript("a.sh", lines.join("\n")), [], lines.join(" / "));
  }
  assert.deepEqual(checkScript("a.sh", "# npx x\necho a \\\n  b"), []);
  assert.deepEqual(checkScript("a.sh", "true\nnpm \\\n  ci", { handsOver: true }).length, 2);
});

test("a package without its address on npm or its checksum is found", () => {
  const good = {
    version: "1.0.0",
    resolved: "https://registry.npmjs.org/a/-/a-1.0.0.tgz",
    integrity: `sha512-${"A".repeat(86)}==`,
  };
  const found = (one) =>
    checkLockFile(JSON.stringify({ packages: { "": { name: "x" }, "node_modules/a": one } })).length;
  assert.equal(found(good), 0);
  for (const old of [{}, { dependencies: {} }, { packages: {} }])
    assert.equal(checkLockFile(JSON.stringify(old)).length, 1);
  for (const bad of [
    { version: "1.0.0" },
    { ...good, integrity: undefined },
    { ...good, resolved: undefined },
    { ...good, integrity: "sha1-AAAA" },
    { ...good, integrity: `${good.integrity} sha1-AAAA` },
    { ...good, resolved: "https://example.com/a.tgz" },
    { ...good, resolved: "https://registry.npmjs.org.example.com/a.tgz" },
    { ...good, resolved: "git+ssh://git@github.com/a/a.git#1" },
    { resolved: "packages/a", link: true },
  ])
    assert.equal(found(bad), 1, JSON.stringify(bad));
});

test("what it cannot read, it refuses", () => {
  const install = "\n      - run: npm ci";
  const cases = {
    "a space before the colon": { job: "    permissions :\n      id-token: write", steps: install },
    "a space before the colon of run": { steps: "      - run : npm ci" },
    "a space before the colon of uses": { steps: "      - uses : some/action@v1" },
    "a job that is set in deeper": { job: "    permissions:\n      id-token: write\n      env:\n        A: b" },
    "a text that is folded": { steps: "      - run: >\n          npm\n          exec x" },
    "an anchor": { steps: "      - &a\n        run: npm ci" },
    "a step in braces": { steps: "      - { run: npm ci }" },
    "a key in quotes": { steps: '      - "run": npm ci' },
    "a key twice": { steps: "      - run: node scripts/check-npm-version.mjs\n        run: npm ci" },
    "a line that goes on": { steps: "      - run: node scripts/check-npm-version.mjs\n          && npm ci" },
    "an unknown key": { job: "    permissions:\n      id-token: write\n    container: some/image" },
    "a shell of its own": {
      steps: "      - run: node scripts/check-npm-version.mjs\n        shell: node x.mjs {0}",
    },
    "a block of an unusual kind": { steps: "      - run: |2\n          npm ci" },
    "a folder of its own": {
      steps: "      - run: node scripts/check-npm-version.mjs\n        working-directory: other",
    },
    "a variable that loads code": {
      steps: "      - run: node scripts/check-npm-version.mjs\n        env:\n          NODE_OPTIONS: --import=./x.mjs",
    },
    "a line end that YAML knows and we do not": {
      steps: "      - run: node scripts/check-npm-version.mjs\r      - run: npm ci",
    },
    "a stored secret at the beginning of a line": {
      steps:
        "      - env:\n          VERSION: |\n            a\n            secrets.B\n        run: node scripts/check-npm-version.mjs",
    },
    "code from another repository": {
      steps:
        "      - uses: actions/checkout@v7.0.1\n        with:\n          persist-credentials: false\n          repository: a/b",
    },
    "a checkout that keeps the key": { steps: "      - uses: actions/checkout@v7.0.1" },
    "files that land there because no folder is named": {
      steps: "      - uses: actions/download-artifact@v8.0.2\n        with:\n          name: package",
    },
    "files that land on our scripts": {
      steps:
        "      - uses: actions/download-artifact@v8.0.2\n        with:\n          name: package\n          path: scripts",
    },
    "a second document": { steps: "---" },
  };
  for (const [title, one] of Object.entries(cases)) assert.notEqual(wrong(one), "", title);
});

test("it reads what our workflows hold", () => {
  const text = `# first
name: "A: b" # words
on:
  push:
    branches: [main]
  schedule:
    - cron: "17 6 * * *"
  workflow_call:
jobs:
  a:
    needs: [b, c]
    permissions: {}
    if: needs.b.outputs.version != ''
    steps:
      # why
      - uses: a/b@v1 # v1.0.0
        with:
          path: out/

      - name: Two
        run: |
          one # stays

          if a; then b; fi
      - run: x "$Y"
`;
  assert.deepEqual(readYaml(text), {
    name: "A: b",
    on: { push: { branches: ["main"] }, schedule: [{ cron: "17 6 * * *" }], workflow_call: null },
    jobs: {
      a: {
        needs: ["b", "c"],
        permissions: {},
        if: "needs.b.outputs.version != ''",
        steps: [
          { uses: "a/b@v1", with: { path: "out/" } },
          { name: "Two", run: "one # stays\n\nif a; then b; fi" },
          { run: 'x "$Y"' },
        ],
      },
    },
  });
});

test("nothing fetches a stranger's program", () => {
  for (const line of [
    "npx tsc",
    "npx --yes a",
    "npm exec a",
    "uvx a",
    "cd a && npx b",
    "pnpm dlx a",
    'run("npx", [])',
  ]) {
    assert.equal(checkScript("a.sh", line).length, 1, line);
  }
  for (const line of ["# npx a", "npm run build", "echo npxa", "node_modules/.bin/tsc"]) {
    assert.deepEqual(checkScript("a.sh", line), [], line);
  }
  assert.match(wrong({ steps: "      - run: npx tsc" }), /stranger's program/);
  assert.equal(checkScript("stage-npm.sh", "npm install a", { handsOver: true }).length, 1);
  assert.deepEqual(checkScript("stage-npm.sh", 'npm stage publish "$tarball"', { handsOver: true }), []);
});

test("only a pinned reusable workflow of ours is allowed, with the same commit input", () => {
  const sha = "a".repeat(40);
  const other = "b".repeat(40);
  const calling = (uses, commit) => `name: CI
on: pull_request
permissions:
  contents: read
jobs:
  call:
    uses: ${uses}
    permissions:
      contents: read
${commit === undefined ? "" : `    with:\n      commit: ${commit}\n`}`;
  const ciLock = "'.github/workflows/ci.yml':";
  assert.deepEqual(
    checkWorkflow(
      "ci.yml",
      calling(`novitora/novitora-test-server/.github/workflows/everywhere.yml@${sha}`, sha),
      ciLock,
    ),
    [],
  );
  assert.deepEqual(checkWorkflow("ci.yml", calling("$/.github/workflows/ci.yml"), ciLock), []);
  assert.match(
    checkWorkflow(
      "ci.yml",
      calling(`novitora/novitora-test-server/.github/workflows/everywhere.yml@${sha}`, other),
      ciLock,
    ).join("\n"),
    /commit input does not match/,
  );
  assert.match(
    checkWorkflow(
      "ci.yml",
      calling(`novitora/novitora-test-server/.github/workflows/everywhere.yml@${sha}`),
      ciLock,
    ).join("\n"),
    /commit input does not match/,
  );
  assert.match(
    checkWorkflow(
      "ci.yml",
      calling("novitora/novitora-test-server/.github/workflows/everywhere.yml@main", sha),
      ciLock,
    ).join("\n"),
    /not a pinned one of ours/,
  );
  assert.match(
    checkWorkflow("ci.yml", calling(`stranger/repo/.github/workflows/everywhere.yml@${sha}`, sha), ciLock).join("\n"),
    /not a pinned one of ours/,
  );
});

test("hand-over in release.yml cannot accept a skipped job without inputs.trial", () => {
  const handOver = (condition) => `name: Release
on: push
permissions: {}
jobs:
  hand-over:
    runs-on: ubuntu-latest
    if: "${condition}"
    permissions:
      contents: read
    steps:
      - uses: actions/checkout@v7.0.1
        with:
          persist-credentials: false
`;
  assert.deepEqual(
    checkWorkflow(
      "release.yml",
      handOver("needs.everywhere.result == 'success' || (inputs.trial && needs.everywhere.result == 'skipped')"),
      lock,
    ),
    [],
  );
  assert.match(
    checkWorkflow(
      "release.yml",
      handOver("needs.everywhere.result == 'success' || needs.everywhere.result == 'skipped'"),
      lock,
    ).join("\n"),
    /accepts a skipped job without inputs\.trial/,
  );
});
