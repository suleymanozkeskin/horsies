// A child whose host ends with a defect ends with a code of the core, and names the cause. The handler for detached
// failures of the child would take the error, and the worker would read a program that ended by itself. Needs the addon: set
// PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

const ENGINE = join(import.meta.dirname, "../../perennial/src/engine");

/** The child exit codes of the core: a failed boot, and a defect before any body of a run began. */
const BOOT_FAILED = 75;
const DEFECT_BEFORE_ANY_BODY = 86;

/** A child whose host ran, and ended because its descriptor is not open. Then a native call fails. */
const PROGRAM_AFTER_ITS_HOST = `
import { Definitions, Perennial } from ${JSON.stringify(join(ENGINE, "../index.ts"))};
import { endAtHostDefect } from ${JSON.stringify(join(ENGINE, "child_boot_failure.ts"))};
import { serveChildProcess } from ${JSON.stringify(join(ENGINE, "child_host.ts"))};
const definitions = Definitions({});
const created = Perennial.create(definitions, { database: { url: "postgresql://nobody@127.0.0.1:1/none" } });
if (created.kind !== "OK") { throw new Error("create"); }
const child = { socketFd: 987, workerPid: process.ppid };
await serveChildProcess({ ...child, client: created.value._client, definitions, valueCodec: undefined, noticeHandlers: undefined, childProcessStart: undefined, logs: undefined });
endAtHostDefect(child, new Error("the native call broke"));
`;

/** A child with the handlers of a running host. No worker reads the descriptor. */
const PROGRAM = `
import { endAtHostDefect } from ${JSON.stringify(join(ENGINE, "child_boot_failure.ts"))};
import { installDetachedFailureHandlers } from ${JSON.stringify(join(ENGINE, "detached_failures.ts"))};
installDetachedFailureHandlers();
endAtHostDefect({ socketFd: 987, workerPid: 1 }, new Error("the native call broke"));
`;

for (const [moment, source, code] of [
  ["before its host started is a failed boot", PROGRAM, BOOT_FAILED],
  ["after its host started has the code of a defect", PROGRAM_AFTER_ITS_HOST, DEFECT_BEFORE_ANY_BODY],
] as const) {
  test(`a defect that ends a child ${moment}, and the child names the cause`, () => {
    const program = join(mkdtempSync(join(tmpdir(), "perennial-host-defect-")), "child.mjs");

    writeFileSync(program, source);

    const ended = spawnSync(process.execPath, [program], { encoding: "utf8", timeout: 30_000 });

    assert.equal(ended.status, code, ended.stderr);
    assert.match(ended.stderr, /the host of this child ended with a defect: .*the native call broke/su);
  });
}
