// A body that saw the stop request of a worker drain reads the cause of a later stop: an operator cancel, or its own
// timeout. A drain only asks; the later stop ends the run, so the body must see it. Real worker process, real Postgres.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const BASE = { input: h.string(), output: h.string(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), retry: Retry.none(), retention: Retention.days(1) } as const;
const LONG = defineTask({ name: "reads_each_cause", ...BASE, timeout: Duration.seconds(60) });
const SHORT = defineTask({ name: "reads_each_cause_until_its_timeout", ...BASE, timeout: Duration.seconds(6) });

const SCRIPT = [
  `import { appendFileSync } from "node:fs";`,
  `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  `const base = { input: h.string(), output: h.string(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), retry: Retry.none(), retention: Retention.days(1) };`,
  `const long = defineTask({ name: "reads_each_cause", ...base, timeout: Duration.seconds(60) });`,
  `const short = defineTask({ name: "reads_each_cause_until_its_timeout", ...base, timeout: Duration.seconds(6) });`,
  `const readsCauses = async (attempt, file) => {`,
  `  appendFileSync(file, "STARTED\\n");`,
  `  let last = "";`,
  `  for (let read = 0; read < 600; read += 1) {`,
  `    const stop = attempt.stopRequest();`,
  `    if (stop.kind === "STOP_REQUESTED" && stop.cause !== last) {`,
  `      last = stop.cause;`,
  `      appendFileSync(file, stop.cause + "\\n");`,
  `      if (stop.cause !== "WORKER_DRAINING") { return stop; }`,
  `    }`,
  `    await new Promise((resolve) => setTimeout(resolve, 50));`,
  `  }`,
  `  return ok("no second cause");`,
  `};`,
  `const definitions = Definitions({ tasks: [implement(long, readsCauses), implement(short, readsCauses)] });`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  worker: { name: "draining-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(30) }, shutdownWaitLimit: Duration.seconds(40) },`,
  `});`,
  `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
  `const stopped = await created.value.serve();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

function linesOf(file: string): readonly string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

async function untilLine(file: string, line: string, stderr: () => string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (!linesOf(file).includes(line)) {
    assert.ok(Date.now() < deadline, `the body never wrote ${line}; it wrote ${JSON.stringify(linesOf(file))}; stderr=${stderr().slice(-1_500)}`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

const LATER_STOPS = {
  "an operator cancel": { task: LONG, cause: "TASK_RUN_CANCEL" },
  "its timeout": { task: SHORT, cause: "TIMEOUT_PASSED" },
} as const;

describe("the stop request of a body on a draining worker", () => {
  for (const [stop, { task, cause }] of Object.entries(LATER_STOPS)) {
    test(`names ${stop} that comes after the drain`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-drain-cause-"));

      try {
        await withTempDatabase("drain_cause", async (databaseUrl) => {
          const scriptPath = path.join(directory, "worker_script.ts");
          const file = path.join(directory, "causes.txt");

          writeFileSync(scriptPath, SCRIPT, "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl);

          const created = Perennial.create(
            Definitions({ tasks: [implement(LONG, async () => ok("")), implement(SHORT, async () => ok(""))] }),
            { database: { url: databaseUrl } },
          );

          assert.ok(created.kind === "OK", JSON.stringify(created));

          try {
            await untilLive(created.value, worker.stderr);

            const sent = await created.value.send(task, file);

            assert.ok(sent.kind === "SENT", JSON.stringify(sent));
            await untilLine(file, "STARTED", worker.stderr);
            worker.child.kill("SIGTERM");
            await untilLine(file, "WORKER_DRAINING", worker.stderr);

            if (cause === "TASK_RUN_CANCEL") {
              assert.equal((await created.value.cancel(sent.run, { reason: "stop it", scope: "STOP_IF_RUNNING" })).kind, "APPLIED");
            }

            const end = await created.value.wait(sent.run, { maxWait: Duration.seconds(30) });

            assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
            assert.deepEqual(linesOf(file), ["STARTED", "WORKER_DRAINING", cause]);
          } finally {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended);
            await created.value.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }
});
