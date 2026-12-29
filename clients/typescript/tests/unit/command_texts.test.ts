// What `perennial check` and `perennial worker` write themselves: the stack of the user before the line of a failed import,
// and the line of a stopped worker. No addon and no worker: the modules of the test are imported by the test itself.

import assert from "node:assert/strict";
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import type { ThrownValue } from "../../perennial/src/engine/detached_failures.ts";
import { importErrorText, stoppedWorkerLine } from "../../perennial/src/tools/command-texts.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

const COMMAND_URL = "file:///package/tools/bin.js";

/** The lines that a command writes when it imports a module with the source `source`; `FILE` is the path of the module. */
async function linesForModule(source: string | undefined): Promise<readonly string[]> {
  const folder = realpathSync(mkdtempSync(path.join(tmpdir(), "perennial-import-error-")));
  const file = path.join(folder, "settings.ts");

  try {
    if (source !== undefined) {
      writeFileSync(file, source, "utf8");
    }

    await import(pathToFileURL(file).href);
  } catch (error) {
    // The test file stands for the command file: it is the one that imports the module here.
    // SAFETY: a module can throw any value.
    const text = importErrorText(error as ThrownValue, import.meta.url);

    assert.ok(text.endsWith("\n"), text);

    return text.slice(0, -1).replaceAll(pathToFileURL(file).href, "FILE").replaceAll(file, "FILE").split("\n");
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }

  throw new Error("the import of the module did not raise");
}

describe("importErrorText", () => {
  test("the stack goes from the place of the throw to the module, and stands before the line", async () => {
    const lines = await linesForModule(`function required(): never {\n  throw new RangeError("ORDERS_URL is not set");\n}\n\nexport const url: string = required();\n`);

    assert.equal(lines[0], "RangeError: ORDERS_URL is not set");
    assert.match(lines[1] ?? "", /^ {4}at required \(FILE:2:\d+\)$/u);
    assert.match(lines[2] ?? "", /^ {4}at .*FILE:5:\d+\)?$/u);
    assert.deepEqual(lines.slice(3), ["APP_IMPORT_RAISED: ORDERS_URL is not set"]);
  });

  test("an error with no text is named by its type and its place", async () => {
    const lines = await linesForModule("throw new Error();\nexport {};\n");

    assert.equal(lines[0], "Error");
    assert.match(lines[1] ?? "", /FILE:1:\d+\)?$/u);
    assert.deepEqual(lines.slice(2), ["APP_IMPORT_RAISED: "]);
  });

  test("a line that does not parse is named with its file", async () => {
    const lines = await linesForModule("export const ready = true;\nexport const url = = 1;\n");

    assert.match(lines.slice(0, -1).join("\n"), /FILE:2/u);
    assert.match(lines.at(-1) ?? "", /^APP_IMPORT_RAISED: ./u);
  });

  test("a module that does not exist, and a thrown text, have only the line", async () => {
    const absent = await linesForModule(undefined);

    assert.equal(absent.length, 1, absent.join("\n"));
    assert.match(absent[0] ?? "", /^APP_IMPORT_RAISED: .*settings\.ts|^APP_IMPORT_RAISED: .*FILE/u);
    assert.deepEqual(await linesForModule(`throw "plain text";\nexport {};\n`), ["APP_IMPORT_RAISED: plain text"]);
  });

  test("the frames of the runtime and of the command after the module are cut; the ones inside a call of the module stay", () => {
    const error = new Error("no such file");

    error.stack = [
      "Error: no such file",
      "    at Object.readFileSync (node:fs:440:20)",
      "    at file:///app/settings.ts:7:20",
      "    at ModuleJob.run (node:internal/modules/esm/module_job:413:25)",
      "    at async onImport.tracePromise.__proto__ (node:internal/modules/esm/loader:654:26)",
      `    at async run (${COMMAND_URL}:338:11)`,
      "    at async Promise.all (index 0)",
    ].join("\n");

    assert.equal(
      importErrorText(error, COMMAND_URL),
      "Error: no such file\n    at Object.readFileSync (node:fs:440:20)\n    at file:///app/settings.ts:7:20\nAPP_IMPORT_RAISED: no such file\n",
    );
  });

  test("each cause has its stack, and a cause that leads back ends the text", () => {
    const cause = new TypeError("null is not an object");
    const error = new Error("the settings do not load", { cause });

    error.stack = "Error: the settings do not load\n    at file:///app/settings.ts:9:1";
    cause.stack = "TypeError: null is not an object\n    at file:///app/settings.ts:7:3";
    cause.cause = error;

    assert.equal(
      importErrorText(error, COMMAND_URL),
      `${error.stack}\ncaused by: ${cause.stack}\nAPP_IMPORT_RAISED: the settings do not load\n`,
    );
  });
});

test("the line of a stopped worker has the cause and the time in the form of the other clients", () => {
  assert.equal(
    stoppedWorkerLine({ cause: "STOP_SIGNAL", stoppedAt: Instant.fromDate(new Date("2026-12-18T13:27:15.085Z")) }),
    "worker stopped (STOP_SIGNAL) at 2026-12-18T13:27:15.085000+00:00\n",
  );
  assert.equal(
    stoppedWorkerLine({ cause: "DRAIN_REQUEST", stoppedAt: Instant.fromDate(new Date("2026-12-18T13:27:15Z")) }),
    "worker stopped (DRAIN_REQUEST) at 2026-12-18T13:27:15+00:00\n",
  );
  assert.equal(
    stoppedWorkerLine({ cause: "STOP_SIGNAL", stoppedAt: Instant.fromEpochMicroseconds(1_798_142_376_433_021n) }),
    "worker stopped (STOP_SIGNAL) at 2026-12-24T19:59:36.433021+00:00\n",
  );
});
