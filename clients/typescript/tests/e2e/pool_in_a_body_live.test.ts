// A body that uses the connection pool of its module: `pg` starts an idle timer when the body gives a connection back.
// With `allowExitOnIdle` the pool marks that timer with `unref()`, so the timer does not hold the attempt. Real worker
// process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const RUNS = 3;

/** Below the default cancel grace of 5 seconds that the idle timer of 10 seconds of a pool would hold the attempt for. */
const PROMPT_END_MS = 4_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const PG_URL = pathToFileURL(Bun.resolveSync("pg", import.meta.dir)).href;
const QUERIES = defineTask({ name: "queries_its_pool", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(40), retry: Retry.none(), retention: Retention.days(1) });

const SCRIPT = [
  `import pg from ${JSON.stringify(PG_URL)};`,
  `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  `const pool = new pg.Pool({ connectionString: process.env.PERENNIAL_CLI_DB_URL, allowExitOnIdle: true });`,
  `const queries = defineTask({ name: "queries_its_pool", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(40), retry: Retry.none(), retention: Retention.days(1) });`,
  `const definitions = Definitions({ tasks: [implement(queries, async () => { const answer = await pool.query("SELECT 7 AS number"); return ok(answer.rows[0].number); })] });`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  worker: { name: "pool-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) } },`,
  `});`,
  `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
  `const stopped = await created.value.serve();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

describe("a body that uses a pool of `pg` with `allowExitOnIdle`", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`ends at its return, and does not wait for the idle timer of the pool [${runtime}]`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-pool-"));

      try {
        await withTempDatabase(`pool_${runtime}`, async (databaseUrl) => {
          const scriptPath = path.join(directory, "worker_script.ts");

          writeFileSync(scriptPath, SCRIPT, "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);
          const created = Perennial.create(Definitions({ tasks: [implement(QUERIES, async () => ok(0))] }), { database: { url: databaseUrl } });

          assert.ok(created.kind === "OK", JSON.stringify(created));

          const app: Perennial = created.value;

          try {
            await untilLive(app, worker.stderr);

            const slow: string[] = [];

            for (let run = 1; run <= RUNS; run += 1) {
              const sentAt = Date.now();
              const sent = await app.send(QUERIES, null);

              assert.ok(sent.kind === "SENT", JSON.stringify(sent));

              const end = await app.wait(sent.run, { maxWait: Duration.seconds(30) });
              const elapsed = Date.now() - sentAt;

              assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), 7);

              if (elapsed >= PROMPT_END_MS) {
                slow.push(`run ${String(run)}: ${String(elapsed)} ms`);
              }
            }

            assert.deepEqual(slow, []);
          } finally {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended);
            await app.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});
