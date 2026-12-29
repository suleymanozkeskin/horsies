// A worker whose package and native addon come from two builds ends before it takes any work.

import assert from "node:assert/strict";
import { cpSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from "../../perennial/src/index.ts";
import { BUILD_TEXT } from "../../perennial/src/native/build_text.ts";
import { DEV_ADDON_PATH_VARIABLE } from "../../perennial/src/native/dev-addon.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const OTHER_BUILD = "0.9.0 of another source";
const WAITS = defineTask({ name: "waits_for_a_worker", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retry: Retry.none(), retention: Retention.days(1) });

/** The program of a worker that reads the package at `indexUrl`. `beforeCreate`: source text that runs first. */
function workerProgram(indexUrl: string, beforeCreate: string): string {
  return [
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from ${JSON.stringify(indexUrl)};`,
    beforeCreate,
    `const task = defineTask({ name: "waits_for_a_worker", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retry: Retry.none(), retention: Retention.days(1) });`,
    `const created = Perennial.create(Definitions({ tasks: [implement(task, async () => ok(null))] }), {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: { name: "build-worker", sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) } },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `const stopped = await created.value.serve();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

/** Copies the sources of the package into `folder`; the copy says that it is of another build. Gives the copied `src`. */
function packageOfAnotherBuild(folder: string): string {
  const source = path.join(folder, "src");

  cpSync(path.join(TS_ROOT, "perennial/src"), source, { recursive: true });
  writeFileSync(path.join(source, "native/build_text.ts"), `export const BUILD_TEXT = ${JSON.stringify(OTHER_BUILD)};\n`, "utf8");

  return source;
}

describe("a native addon of another build", () => {
  test("ends the worker with both build texts, and the worker claims nothing", async () => {
    // Inside the package folder, so that the copy finds the packages and the import map of the package.
    const folder = mkdtempSync(path.join(TS_ROOT, "perennial/another-build-"));

    try {
      await withTempDatabase("addon_build", async (databaseUrl) => {
        const created = Perennial.create(Definitions({ tasks: [implement(WAITS, async () => ok(null))] }), { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK", JSON.stringify(created));
        const app = created.value;

        try {
          // The first worker installs the schema and opens the id ranges.
          const firstPath = path.join(folder, "first.ts");

          writeFileSync(firstPath, workerProgram(PERENNIAL_INDEX_URL, ""), "utf8");
          const first = spawnWorker([firstPath], databaseUrl);

          try {
            await untilLive(app, first.stderr);
          } finally {
            first.child.kill("SIGTERM");
            await endedWithin(first.ended);
          }

          const sent = await app.send(WAITS, null);

          assert.ok(sent.kind === "SENT", JSON.stringify(sent));

          const source = packageOfAnotherBuild(folder);
          const devEntry = pathToFileURL(path.join(source, "native/dev-addon.ts")).href;
          const mismatchedPath = path.join(folder, "mismatched.ts");

          // The load is kept, as the load of a platform package is: the program goes on to its `create`.
          const load = `const { loadDevAddon } = await import(${JSON.stringify(devEntry)}); loadDevAddon(process.env.${DEV_ADDON_PATH_VARIABLE});`;

          writeFileSync(mismatchedPath, workerProgram(pathToFileURL(path.join(source, "index.ts")).href, load), "utf8");
          const mismatched = spawnWorker([mismatchedPath], databaseUrl, { BUN_OPTIONS: "", NODE_OPTIONS: "" });
          const end = await endedWithin(mismatched.ended);

          assert.notEqual(end.code, 0, mismatched.stderr());
          assert.match(mismatched.stderr(), /PerennialDefect/u);
          assert.ok(mismatched.stderr().includes(JSON.stringify(BUILD_TEXT)), mismatched.stderr());
          assert.ok(mismatched.stderr().includes(JSON.stringify(OTHER_BUILD)), mismatched.stderr());

          const state = await app.state(sent.run);

          assert.ok(state.kind === "FOUND", JSON.stringify(state));
          const found = state.value.state;

          assert.ok("code" in found && found.code === "WAITING", JSON.stringify(state));
        } finally {
          await app.close();
        }
      });
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  }, TIMEOUT_MS);
});
