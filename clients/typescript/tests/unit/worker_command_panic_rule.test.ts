// What a panic in a background thread of the core does to the process of `perennial worker`: the process ends, and its
// supervisor starts it again. The command sets the rule before it imports the module of the user, so a module that asks
// for another rule reads the rule in force. The check command leaves the rule to the program.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import { BIN_PATH, TS_ROOT } from "../support/cli_worker.ts";

const COMMAND_BOUND_MS = 30_000;
const BRIDGE_URL = pathToFileURL(path.join(TS_ROOT, "perennial/src/engine/bridge.ts")).href;

/** A module with no app: it asks for the other rule, and writes the rule that is in force then. */
const MODULE_SOURCE = [
  `import { getAddon } from ${JSON.stringify(BRIDGE_URL)};`,
  `const answer = getAddon().setPanicRule("STOP_CORE");`,
  `process.stderr.write(\`rule in force: \${answer.kind === "value" ? "STOP_CORE" : answer.thrown.current}\\n\`);`,
  "",
].join("\n");

function ruleInForce(command: "worker" | "check"): string | undefined {
  const modulePath = path.join(mkdtempSync(path.join(tmpdir(), "perennial-panic-rule-")), "module_with_no_app.ts");

  writeFileSync(modulePath, MODULE_SOURCE, "utf8");

  const { stderr } = spawnSync(process.execPath, [BIN_PATH, command, modulePath], { cwd: TS_ROOT, encoding: "utf8", timeout: COMMAND_BOUND_MS });

  return /^rule in force: (.*)$/mu.exec(stderr)?.[1] ?? stderr;
}

describe("a panic in a background thread of the core", () => {
  test("aborts the process of the worker command", () => {
    assert.equal(ruleInForce("worker"), "ABORT_PROCESS");
  });

  test("stops the core in the process of the check command", () => {
    assert.equal(ruleInForce("check"), "STOP_CORE");
  });
});
