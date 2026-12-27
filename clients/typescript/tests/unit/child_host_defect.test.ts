// A child whose host ends with a defect ends with a code that is not 0, and names the cause. The handler for detached
// failures of the child would take the error, and the worker would read a program that ended by itself. Needs the addon: set
// PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

const ENGINE = join(import.meta.dirname, "../../perennial/src/engine");

/** A child with the handlers of a running host. No worker reads the descriptor. */
const PROGRAM = `
import { endAtHostDefect } from ${JSON.stringify(join(ENGINE, "child_boot_failure.ts"))};
import { installDetachedFailureHandlers } from ${JSON.stringify(join(ENGINE, "detached_failures.ts"))};
installDetachedFailureHandlers();
endAtHostDefect({ socketFd: 987, workerPid: 1 }, new Error("the native call broke"));
`;

test("a defect of the child host ends the child with its cause and with a code that is not 0", () => {
  const program = join(mkdtempSync(join(tmpdir(), "perennial-host-defect-")), "child.mjs");

  writeFileSync(program, PROGRAM);

  const ended = spawnSync(process.execPath, [program], { encoding: "utf8", timeout: 30_000 });

  assert.notEqual(ended.status, 0, ended.stderr);
  assert.notEqual(ended.status, null, ended.stderr);
  assert.match(ended.stderr, /the host of this child ended with a defect: .*the native call broke/su);
});
