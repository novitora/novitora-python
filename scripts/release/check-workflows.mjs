#!/usr/bin/env node
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
// MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
// Usage: node scripts/release/check-workflows.mjs
// Holds the rules of the workflows, and fails with the file and the reason when one is broken:
//   1. Nothing is started through npx, uvx and the like: when our own copy is missing they fetch a stranger's program.
//   2. A job that may write, or that may prove who we are to a registry, installs nothing and runs only the actions and
//      scripts that are named here. It takes no stored secret, and neither does any other job of release.yml.
//   3. Every workflow says what it may do, and its actions stand in actions.lock.
//   4. Every package in package-lock.json has its address on npm and its checksum: npm installs one without them
//      from wherever it finds it, and says nothing.
// It reads only the plain way in which our workflows are written, and refuses every other one: what it cannot read
// could hide a right. It needs only Node.js.
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const FETCHES_AND_RUNS =
  /(?:^|[\s"'`;&|(=])(?:npx|bunx|uvx|pipx|npm (?:exec|x)|pnpm (?:dlx|exec)|yarn dlx|bun x|uv tool run|deno run (?!-A scripts\/))(?=$|[\s"'`])/;
const INSTALLS =
  /\b(?:npm (?:ci|i|install|add|update)|pnpm|yarn|bun (?:add|i|install)|pip3? (?:install|download)|uv (?:sync|run|add|pip|build|tool)|gem install|cargo install|apt(?:-get)? install|docker (?:run|pull|build))\b/;
/** The actions, each with what it has to be told and nothing else. An empty text stands for what may be missing. */
const TRUSTED_ACTIONS = {
  "actions/checkout": { "persist-credentials": /^false$/ },
  "actions/setup-node": {
    "node-version": /^\d+$/,
    "registry-url": /^(?:https:\/\/registry\.npmjs\.org)?$/,
    "package-manager-cache": /^false$/,
  },
  "actions/download-artifact": { name: /^package$/, path: /^out$/ },
  "github/codeql-action/init": { languages: /./ },
  "github/codeql-action/analyze": { category: /./ },
  // PyPI's own, the only way to a proof of origin there.
  "pypa/gh-action-pypi-publish": { "skip-existing": /^true$/ },
};
const TRUSTED_COMMANDS = [
  /^node scripts\/(?:check-npm-version\.mjs|release\/check-signature\.mjs "\$VERSION")$/,
  /^scripts\/(?:stage-npm|report-spec-drift)\.sh(?: "out\/(?:[\w.-]|\$\{VERSION\})+")?$/,
  /^scripts\/release\/take-packages\.sh$/,
  /^python3 scripts\/verify_pypi\.py(?: --before)? "\$VERSION"$/,
  /^echo "(?:[\w .]|\$VERSION)+"$/,
];

const WORKFLOW_KEYS = "name run-name on permissions concurrency env defaults jobs";
const JOB_KEYS =
  "name needs if runs-on permissions environment concurrency outputs env defaults steps timeout-minutes strategy continue-on-error uses with";
const STEP_KEYS = "name id if uses run with env shell working-directory continue-on-error timeout-minutes";

/** Reads the part of YAML in which our workflows are written, and throws at everything else. */
export function readYaml(text) {
  const lines = text.split("\n").map((raw, index) => ({ raw, number: index + 1, indent: raw.search(/\S/) }));
  let at = 0;
  if (/[^\n\x20-\x7e]/.test(text)) throw new Error("holds a character that is not plain ASCII");
  const refuse = (line, why) => {
    throw new Error(`line ${line.number}: ${why}: "${line.raw.trim()}"`);
  };
  const next = () => {
    while (at < lines.length && (lines[at].indent < 0 || lines[at].raw[lines[at].indent] === "#")) at++;
    return lines[at];
  };
  const scalar = (value, line) => {
    const quoted = /^(?:"([^"\\]*)"|'([^']*)')(?:\s+#.*)?$/.exec(value);
    if (quoted) return quoted[1] ?? quoted[2];
    const plain = value.replace(/\s+#.*$/, "").trim();
    if (plain === "{}") return {};
    const list = /^\[([^[\]{}"'&*!]*)\]$/.exec(plain);
    if (list) return list[1].split(",").map((one) => one.trim());
    if (/^\[(?:"[^"\\]*"(?:, )?)*\]$/.test(plain)) return JSON.parse(plain);
    if (/^[[\]{}"'&*!|>%@`?,-]/.test(plain) || /:(?:\s|$)/.test(plain)) refuse(line, "not written the plain way");
    return plain;
  };
  const blockScalar = (indent) => {
    const block = [];
    for (; at < lines.length && (lines[at].indent < 0 || lines[at].indent > indent); at++)
      block.push(lines[at].raw.trim());
    return block.join("\n").trim();
  };
  // `rest` is what stands behind "- " or "key:", `indent` where the line's own key begins.
  const readValue = (rest, indent, line) => {
    if (/^\|[+-]?$/.test(rest)) return blockScalar(indent);
    if (rest && !rest.startsWith("#")) return scalar(rest, line);
    const below = next();
    if (!below || below.indent < indent || (below.indent === indent && !below.raw.trim().startsWith("- "))) return null;
    return node(below.indent);
  };
  const node = (indent) => {
    const first = next();
    if (/^- /.test(first.raw.slice(indent))) {
      const list = [];
      for (let line = next(); line && line.indent === indent && /^- /.test(line.raw.slice(indent)); line = next()) {
        const rest = line.raw.slice(indent + 2);
        if (/^[\w.-]+:(?:\s|$)/.test(rest)) {
          line.raw = `${" ".repeat(indent + 2)}${rest}`;
          line.indent = indent + 2;
          list.push(node(indent + 2));
        } else {
          at++;
          list.push(scalar(rest.trim(), line));
        }
      }
      return list;
    }
    const map = {};
    for (let line = next(); line && line.indent >= indent; line = next()) {
      if (line.indent > indent) refuse(line, "stands at an odd place");
      const [, key, rest] = /^([\w.-]+):(?:\s+(.*))?$/.exec(line.raw.slice(indent)) ?? [];
      if (!key) {
        if (/^- /.test(line.raw.slice(indent))) break;
        refuse(line, "not written the plain way");
      }
      if (Object.hasOwn(map, key) || key === "__proto__") refuse(line, "stands there twice");
      at++;
      map[key] = readValue((rest ?? "").trim(), indent, line);
    }
    return map;
  };
  for (const line of lines) if (/^\s*\t|^(?:---|\.\.\.)/.test(line.raw)) refuse(line, "not written the plain way");
  const start = next();
  if (start?.indent !== 0) throw new Error("does not begin with a key");
  const result = node(0);
  if (next()) refuse(next(), "stands at an odd place");
  return result;
}

const SETTINGS = ["VERSION", "GITHUB_TOKEN", "GH_TOKEN"];
const textsIn = (value) =>
  value !== null && typeof value === "object"
    ? Object.entries(value).flatMap(([key, one]) => [key, ...textsIn(one)])
    : [String(value)];
const isMap = (value) => value !== null && typeof value === "object" && !Array.isArray(value);

/**
 * The commands of a file with the number of their first line, without comments. One that goes on behind a backslash is
 * one command, and comes twice: a shell joins the parts as they are, and what is set in deeper brings a space along.
 */
function commandsIn(text, comment) {
  const lines = text.split("\n");
  const commands = [];
  for (let at = 0; at < lines.length; at++) {
    if (comment.test(lines[at])) continue;
    const number = at + 1;
    const parts = [lines[at]];
    while (parts.at(-1).endsWith("\\") && at + 1 < lines.length) {
      parts[parts.length - 1] = parts.at(-1).slice(0, -1);
      parts.push(lines[++at].trimStart());
    }
    const joined = parts.length > 1 ? [parts.join(""), parts.join(" ")] : parts;
    for (const one of joined) commands.push({ number, command: one.trim().replace(/\s+/g, " ") });
  }
  return commands;
}

export function checkWorkflow(name, text, lock) {
  const wrong = [];
  const failIn = (where) => (reason) => wrong.push(`${name}${where}: ${reason}`);
  const fail = failIn("");
  let workflow;
  try {
    workflow = readYaml(text);
  } catch (error) {
    fail(error.message);
    return wrong;
  }
  const onlyKeys = (value, allowed, tell) => {
    if (!isMap(value)) return tell("is not written out");
    for (const key of Object.keys(value)) if (!allowed.split(" ").includes(key)) tell(`does not know the key "${key}"`);
  };
  const rightsOf = (value, tell) => {
    if (value === undefined) return undefined;
    if (!isMap(value) || Object.values(value).some((one) => !["read", "write", "none"].includes(one))) {
      tell("its permissions are not written out");
      return { all: "write" };
    }
    return value;
  };
  for (const { command } of commandsIn(text, /^\s*#/)) {
    if (FETCHES_AND_RUNS.test(command)) fail(`"${command}" can run a stranger's program`);
  }
  onlyKeys(workflow, WORKFLOW_KEYS, fail);
  const top = rightsOf(workflow.permissions, fail);
  if (!top) fail("does not say what it may do (permissions)");
  if (Object.values(top ?? {}).includes("write")) fail("gives a right to write to all of its jobs");
  const takesSecret = (value) => textsIn(value).some((one) => /\bsecrets\b/i.test(one));
  if (name === "release.yml" && takesSecret(workflow)) fail("takes a stored secret");
  if (!isMap(workflow.jobs)) {
    fail("has no jobs");
    return wrong;
  }

  let usesActions = false;
  for (const [title, job] of Object.entries(workflow.jobs)) {
    const failJob = failIn(`, job ${title}`);
    onlyKeys(job, JOB_KEYS, failJob);
    if (!isMap(job)) continue;
    const steps = job.steps ?? [];
    if (!Array.isArray(steps)) {
      failJob("its steps are not a list");
      continue;
    }
    for (const step of steps) onlyKeys(step, STEP_KEYS, failJob);
    const rights = rightsOf(job.permissions, failJob) ?? top ?? {};
    if (job.uses && !/^[.$]\//.test(job.uses)) {
      const [, hash] = /^novitora\/[\w.-]+\/\.github\/workflows\/[\w.-]+\.ya?ml@([0-9a-f]{40})$/.exec(job.uses) ?? [];
      if (!hash) failJob(`calls a workflow that is not a pinned one of ours: ${job.uses}`);
      else if (job.with?.commit !== hash) failJob("its commit input does not match the commit behind @");
    }
    if (
      name === "release.yml" &&
      title === "hand-over" &&
      String(job.if ?? "").includes("skipped") &&
      !/\binputs\.trial\b/.test(String(job.if ?? ""))
    ) {
      failJob("accepts a skipped job without inputs.trial");
    }
    const actions = [job, ...steps].map((one) => one?.uses).filter(Boolean);
    usesActions ||= actions.some((one) => !/^[.$]\//.test(one));
    if (!Object.values(rights).includes("write") && !Object.hasOwn(job, "environment")) continue;

    if (takesSecret([job, workflow.env ?? null])) failJob("may write, and takes a stored secret");
    if (job.defaults || workflow.defaults || steps.some((one) => one?.shell || one?.["working-directory"])) {
      failJob("may write, and changes the shell or the folder");
    }
    // Some variables make a program load code, such as NODE_OPTIONS and BASH_ENV.
    for (const setting of [workflow, job, ...steps].flatMap((one) => Object.keys(one?.env ?? {}))) {
      if (!SETTINGS.includes(setting)) failJob(`may write, and sets ${setting}`);
    }
    for (const step of [job, ...steps].filter((one) => one?.uses)) {
      const allowed = TRUSTED_ACTIONS[String(step.uses).split("@")[0]];
      if (!allowed) failJob(`may write, and runs ${step.uses}`);
      // Also what is missing: without a path, for example, the files would land on our scripts.
      for (const key of new Set([...Object.keys(allowed ?? {}), ...Object.keys(step.with ?? {})])) {
        const value = step.with?.[key];
        if (allowed && !allowed[key]?.test(value ?? ""))
          failJob(`may write, and tells ${step.uses} "${key}: ${value}"`);
      }
    }
    for (const command of steps.flatMap((one) => String(one?.run ?? "").split("\n"))) {
      if (command && !TRUSTED_COMMANDS.some((one) => one.test(command))) failJob(`may write, and runs "${command}"`);
    }
  }
  if (usesActions && !lock.includes(`'.github/workflows/${name}':`))
    fail("is not in actions.lock: run gh actions-lock");
  return wrong;
}

export function checkScript(name, text, { handsOver = false } = {}) {
  const wrong = [];
  for (const { number, command } of commandsIn(text, /^\s*(?:\/\/|#|\*)/)) {
    if (FETCHES_AND_RUNS.test(command)) wrong.push(`${name}:${number}: can run a stranger's program`);
    if (handsOver && INSTALLS.test(command)) wrong.push(`${name}:${number}: installs or starts something of others`);
  }
  return wrong;
}

/** The packages in a package-lock.json that npm could not check. */
export function checkLockFile(text) {
  const { packages } = JSON.parse(text);
  if (!isMap(packages) || !Object.hasOwn(packages, "")) return ["package-lock.json: is not written as npm does today"];
  return Object.entries(packages)
    .filter(([path]) => path)
    .filter(
      ([, one]) =>
        !/^https:\/\/registry\.npmjs\.org\/[^?#]+\.tgz$/.test(one.resolved ?? "") ||
        !/^sha512-[A-Za-z0-9+/]{86}==$/.test(one.integrity ?? ""),
    )
    .map(([path]) => `package-lock.json, ${path}: has no address on npm or no sha512 checksum`);
}

/** Everything that is wrong in the repository in the folder `root`. */
export function check(root = ".", { except = [] } = {}) {
  const read = (path) => readFileSync(join(root, path), "utf8");
  const folder = ".github/workflows";
  const lock = existsSync(join(root, folder, "actions.lock")) ? read(`${folder}/actions.lock`) : "";
  const workflows = readdirSync(join(root, folder)).filter((one) => /\.ya?ml$/.test(one));
  const wrong = workflows.flatMap((one) =>
    checkWorkflow(one, read(`${folder}/${one}`), except.includes(one) ? `'.github/workflows/${one}':` : lock),
  );
  const scripts = readdirSync(join(root, "scripts"), { recursive: true })
    .map((one) => `scripts/${one.replaceAll("\\", "/")}`)
    .filter((one) => /\.(?:mjs|py|sh)$/.test(one) && !/check-workflows/.test(one));
  const handsOver =
    /(?:stage-npm|report-spec-drift|check-npm-version|check-signature|take-packages|verify_pypi)\.\w+$/;
  wrong.push(...scripts.flatMap((one) => checkScript(one, read(one), { handsOver: handsOver.test(one) })));
  if (existsSync(join(root, "package.json"))) {
    for (const [name, command] of Object.entries(JSON.parse(read("package.json")).scripts ?? {})) {
      if (FETCHES_AND_RUNS.test(command)) wrong.push(`package.json, ${name}: can run a stranger's program`);
    }
  }
  if (existsSync(join(root, "package-lock.json"))) wrong.push(...checkLockFile(read("package-lock.json")));
  if (existsSync(join(root, ".release"))) {
    wrong.push(".release: is not used any more. Notes about a version go into release-notes/");
  }
  return wrong;
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const { workflows_without_lock: except } = JSON.parse(readFileSync("scripts/release/about.json", "utf8"));
  const wrong = check(".", { except });
  for (const one of wrong) console.error(`check-workflows: ${one}`);
  if (wrong.length) process.exit(1);
  console.log("check-workflows: ok");
}
