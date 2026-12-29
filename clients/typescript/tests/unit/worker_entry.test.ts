// The command of a child of a worker: the runtime flags stay, and an entry that cannot be run again is named.

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import { workerEntryOf, type ProcessCommand } from "../../perennial/src/engine/worker_entry.ts";

const THIS_FILE = fileURLToPath(import.meta.url);
const THIS_FOLDER = THIS_FILE.slice(0, THIS_FILE.lastIndexOf("/"));
const LAUNCHER_PATH = fileURLToPath(new URL("../../perennial/src/engine/child_launcher.ts", import.meta.url));
const LAUNCHER_URL = pathToFileURL(LAUNCHER_PATH).href;

function command(overrides: Partial<ProcessCommand>): ProcessCommand {
  return { launcher: { flag: "--import", file: LAUNCHER_URL, path: LAUNCHER_PATH }, execPath: "/usr/bin/node", execArgv: [], argv: ["/usr/bin/node", THIS_FILE, "worker", "m.ts"], workingDirectory: THIS_FOLDER, ...overrides };
}

describe("workerEntryOf", () => {
  test("a child runs the runtime flags, the launcher, the script and its arguments, then the child marker", () => {
    const entry = workerEntryOf(command({ execArgv: ["--max-old-space-size=321", "--import", "tsx"] }));

    assert.deepEqual(entry, {
      kind: "RERUNNABLE",
      program: "/usr/bin/node",
      args: ["--max-old-space-size=321", "--import", "tsx", "--import", LAUNCHER_URL, THIS_FILE, "worker", "m.ts", "--perennial-child"],
    });
  });

  test("a relative entry that exists from the working directory is run again", () => {
    assert.equal(workerEntryOf(command({ argv: ["/usr/bin/node", "worker_entry.test.ts"] })).kind, "RERUNNABLE");
  });

  const refused: ReadonlyArray<readonly [string, Partial<ProcessCommand>, string]> = [
    ["-e", { execArgv: ["-e", "1"] }, "INLINE_CODE"],
    ["--eval=", { execArgv: ["--eval=1"] }, "INLINE_CODE"],
    ["--print", { execArgv: ["--print", "1"] }, "INLINE_CODE"],
    ["a session with no script", { argv: ["/usr/bin/node"] }, "NO_SCRIPT_ARGUMENT"],
    ["a script from stdin", { argv: ["/usr/bin/node", "-"] }, "SCRIPT_FROM_STDIN"],
    ["a single executable of node", { argv: ["/usr/bin/node", "/usr/bin/node", "x"] }, "COMPILED_EXECUTABLE"],
    ["a compiled executable of bun", { argv: ["bun", "/$bunfs/root/app"] }, "COMPILED_EXECUTABLE"],
    ["an entry path that does not exist", { argv: ["/usr/bin/node", "no_such_entry.ts"] }, "ENTRY_FILE_MISSING"],
    ["a program with the package in its own bundle", { launcher: { flag: "--preload", file: "/out/child_launcher.js", path: "/out/child_launcher.js" } }, "BUNDLED_WITH_ENGINE"],
  ];

  for (const [label, overrides, cause] of refused) {
    test(`${label} is refused as ${cause}`, () => {
      const entry = workerEntryOf(command(overrides));

      assert.equal(entry.kind, "NOT_RERUNNABLE");
      assert.equal(entry.kind === "NOT_RERUNNABLE" ? entry.cause : "", cause);
    });
  }

  test("the auto-install flag of bun (-i) is no inline code: the child runs it again", () => {
    const launcher = { flag: "--preload", file: LAUNCHER_PATH, path: LAUNCHER_PATH } as const;
    const entry = workerEntryOf(command({ launcher, execPath: "/usr/bin/bun", execArgv: ["-i"], argv: ["/usr/bin/bun", THIS_FILE] }));

    assert.deepEqual(entry, { kind: "RERUNNABLE", program: "/usr/bin/bun", args: ["-i", "--preload", LAUNCHER_PATH, THIS_FILE, "--perennial-child"] });
  });

  test("the interactive flag of node (-i) is refused as INLINE_CODE", () => {
    const entry = workerEntryOf(command({ execArgv: ["-i"] }));

    assert.equal(entry.kind === "NOT_RERUNNABLE" ? entry.cause : entry.kind, "INLINE_CODE");
  });

  test("the launcher of a worker that is itself a child is not put in twice", () => {
    const entry = workerEntryOf(command({ execArgv: ["--import", LAUNCHER_URL, "--max-old-space-size=321"] }));

    assert.deepEqual(entry, {
      kind: "RERUNNABLE",
      program: "/usr/bin/node",
      args: ["--max-old-space-size=321", "--import", LAUNCHER_URL, THIS_FILE, "worker", "m.ts", "--perennial-child"],
    });
  });
});
