// A send through `attempt.app` of an attempt that lost its claim writes nothing and answers ATTEMPT_LOST_CLAIM.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";
import { Client } from "pg";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;

/** The stored state of an entry whose attempt runs. */
const RUNNING = 3;

const TARGET = defineTask({ name: "late_call_target", input: h.string(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retry: Retry.none(), retention: Retention.days(1) });
const SENDER = defineTask({ name: "late_call_sender", input: h.string(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });

/** The worker: the body writes `started`, waits for the file `send_now`, sends, and writes the answer to `answered`. */
const SCRIPT = [
  `import { existsSync, renameSync, writeFileSync } from "node:fs";`,
  `import path from "node:path";`,
  `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  `const options = { input: h.string(), output: h.string(), execution: "SHARED_ASYNC", retry: Retry.none(), retention: Retention.days(1) };`,
  `const target = defineTask({ name: "late_call_target", timeout: Duration.seconds(10), ...options });`,
  `const sender = defineTask({ name: "late_call_sender", timeout: Duration.seconds(60), ...options });`,
  `const definitions = Definitions({ tasks: [`,
  `  implement(target, async (_attempt, label) => ok(label)),`,
  `  implement(sender, async (attempt, folder) => {`,
  `    writeFileSync(path.join(folder, "started"), "started");`,
  `    while (!existsSync(path.join(folder, "send_now"))) { await new Promise((resolve) => setTimeout(resolve, 20)); }`,
  `    const sent = await attempt.app.send(target, "late", { delay: Duration.hours(1) });`,
  `    const answered = sent.kind === "NOT_SENT" && sent.reason.kind === "ATTEMPT_LOST_CLAIM" ? "ATTEMPT_LOST_CLAIM " + sent.reason.retry : JSON.stringify(sent);`,
  `    writeFileSync(path.join(folder, "answered.part"), answered);`,
  `    renameSync(path.join(folder, "answered.part"), path.join(folder, "answered"));`,
  `    return ok("sent");`,
  `  }),`,
  `] });`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  worker: { name: "late-call", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) } },`,
  `});`,
  `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
  `const stopped = await created.value.serve();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

async function untilFile(file: string, stderr: () => string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (!existsSync(file)) {
    assert.ok(Date.now() < deadline, `no file ${path.basename(file)}; the worker: ${stderr()}`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

describe("a late call of an attempt", () => {
  test("a send of an attempt that lost its claim writes nothing and answers the lost claim", async () => {
    const folder = mkdtempSync(path.join(tmpdir(), "perennial-late-call-"));

    try {
      await withTempDatabase("late_call", async (databaseUrl) => {
        const scriptPath = path.join(folder, "worker_script.ts");

        writeFileSync(scriptPath, SCRIPT, "utf8");
        const worker = spawnWorker([scriptPath], databaseUrl);
        const definitions = Definitions({ tasks: [implement(TARGET, async (_attempt, label) => ok(label)), implement(SENDER, async () => ok(""))] });
        const created = Perennial.create(definitions, { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK", JSON.stringify(created));
        const app = created.value;
        const session = new Client({ connectionString: databaseUrl });

        await session.connect();

        try {
          await untilLive(app, worker.stderr);
          const sent = await app.send(SENDER, folder);

          assert.ok(sent.kind === "SENT", JSON.stringify(sent));
          await untilFile(path.join(folder, "started"), worker.stderr);

          const taken = await session.query(
            "UPDATE perennial.perennial_attempt_queue SET claim_generation = nextval('perennial.perennial_claim_generation') WHERE state = $1",
            [RUNNING],
          );

          assert.equal(taken.rowCount, 1);
          writeFileSync(path.join(folder, "send_now"), "");
          await untilFile(path.join(folder, "answered"), worker.stderr);

          const entries = await session.query<{ count: string }>("SELECT count(*) AS count FROM perennial.perennial_attempt_queue");

          assert.equal(readFileSync(path.join(folder, "answered"), "utf8"), "ATTEMPT_LOST_CLAIM NEVER");
          assert.equal(entries.rows[0]?.count, "1", "only the entry of the sender itself");
        } finally {
          await session.end();
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended);
          await app.close();
        }
      });
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  }, TIMEOUT_MS);
});
