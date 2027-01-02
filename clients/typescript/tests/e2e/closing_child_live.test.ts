import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import { Definitions, Duration, Perennial, Queue, Retention, Retry, defineDurableFunction, defineTask, h, ignore, implement, ok, RunDeadline } from "perennial-engine";
import type { WorkerId } from "perennial-engine";

import { assertOk, stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

/**
 * A shared async child that closes while a neighbour still runs on it leaves seats for the wake-ups of other runs.
 *
 * The worker has one shared async child of four seats. The neighbour `hold` runs until the test releases it; the body
 * `stubborn` never looks at its stop request: its cancel reaches the child, and after the cancel grace the child sends
 * the second cancel. JavaScript cannot stop the body, so it holds its seat as a stuck occupant: the worker closes the
 * child and kills it `maxDrainTime` later, which is longer than this test needs the neighbour. The durable run
 * `timer_flow` (its second wake-up comes by a 1 s timer) starts after the close and completes while `hold` still
 * runs: its wake-ups need a seat of the same pool, and only the replacement that the slot boots beside the closed
 * child gives one.
 */

const PERENNIAL_INDEX_URL = pathToFileURL(path.resolve(import.meta.dirname, "../../perennial/src/index.ts")).href;

/** How long a run end may take on a loaded machine. */
const END_WAIT_MS = 15_000;
const END_WAIT = Duration.milliseconds(END_WAIT_MS);

const POLL_MS = 150;
const WORKER_LIVE_WAIT_MS = 60_000;
const WRITE_RETRY_LIMIT = 40;

const DEFINITIONS_SOURCE = `
const workQueue = Queue("closing_work", { priority: 50 });
const wfQueue = Queue("closing_wf", { priority: 20 });

const sleepMs = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

const holdTask = defineTask({
  name: "closing_hold",
  input: h.object({ releaseFile: h.string() }),
  output: h.object({ released: h.bool() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(1), queue: workQueue,
  timeout: Duration.seconds(100),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const stubbornTask = defineTask({
  name: "closing_stubborn",
  input: h.object({ ms: h.int() }),
  output: h.object({ slept: h.int() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(1), queue: workQueue,
  timeout: Duration.seconds(600),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const timerFlow = defineDurableFunction({
  name: "closing_timer_flow",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC", queue: wfQueue,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

const defs = Definitions({
  tasks: [
    implement(holdTask, async (_attempt, input) => {
      while (!existsSync(input.releaseFile)) {
        await sleepMs(100);
      }
      return ok({ released: true });
    }),
    implement(stubbornTask, async (_attempt, input) => {
      await sleepMs(input.ms);
      return ok({ slept: input.ms });
    }),
  ],
  workflows: [
    implement(timerFlow, async (ctx, input) => {
      await ctx.sleep(Duration.seconds(1));
      return ok({ label: input.label });
    }),
  ],
});
`;

const WORKER_SOURCE = `
import { existsSync } from "node:fs";
import { Definitions, Duration, Perennial, Queue, Retention, Retry, defineDurableFunction, defineTask, h, implement, ok, RunDeadline } from ${JSON.stringify(PERENNIAL_INDEX_URL)};

${DEFINITIONS_SOURCE}

const created = Perennial.create(defs, {
  database: { url: process.env["PERENNIAL_E2E_DB_URL"] ?? "" },
  worker: {
    name: "closing-shared-async",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(90) },
    workflows: { wakeUpCrashLimit: 3 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(10),
  },
});
if (created.kind !== "OK") {
  process.stderr.write("create failed: " + JSON.stringify(created.error.problems) + "\\n");
  process.exit(2);
}
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`;

const workQueue = Queue("closing_work", { priority: 50 });
const wfQueue = Queue("closing_wf", { priority: 20 });

const holdTask = defineTask({
  name: "closing_hold",
  input: h.object({ releaseFile: h.string() }),
  output: h.object({ released: h.bool() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(1), queue: workQueue,
  timeout: Duration.seconds(100),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const stubbornTask = defineTask({
  name: "closing_stubborn",
  input: h.object({ ms: h.int() }),
  output: h.object({ slept: h.int() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(1), queue: workQueue,
  timeout: Duration.seconds(600),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const timerFlow = defineDurableFunction({
  name: "closing_timer_flow",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC", queue: wfQueue,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
});

const sleepMs = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

const callerDefinitions = Definitions({
  tasks: [
    implement(holdTask, async () => ok({ released: true })),
    implement(stubbornTask, async (_attempt, input) => ok({ slept: input.ms })),
  ],
  workflows: [implement(timerFlow, async (_ctx, input) => ok({ label: input.label }))],
});

/** Repeats a write whose outcome names a `LATER` retry: a fresh worker opens the id ranges at its boot. */
async function untilWritten<O extends { readonly kind: string }>(call: () => Promise<O>): Promise<O> {
  for (let attempt = 1; attempt < WRITE_RETRY_LIMIT; attempt += 1) {
    const outcome = await call();
    // SAFETY: the test narrows the type of this value by the kind checked next to it.
    const reason = (outcome as { readonly reason?: { readonly retry?: string } }).reason;

    if (reason?.retry !== "LATER") {
      return outcome;
    }

    await sleepMs(250);
  }

  return call();
}

async function untilLiveWorker(client: Perennial): Promise<WorkerId> {
  const deadline = Date.now() + WORKER_LIVE_WAIT_MS;

  while (Date.now() < deadline) {
    const health = await client.ops.health();

    if (health.kind === "FOUND") {
      const live = health.value.workers.find((worker) => worker.state === "LIVE");

      if (live !== undefined) {
        return live.id;
      }
    }

    await sleepMs(POLL_MS);
  }

  throw new Error("no LIVE worker within the wait");
}

/** What the worker writes when it closes a shared child for a stuck body. */
const CHILD_DRAINS = "a shared child drains: a task of it is stuck";

async function until(holds: () => boolean, label: string): Promise<void> {
  const deadline = Date.now() + END_WAIT_MS;

  while (!holds()) {
    assert.ok(Date.now() < deadline, `timed out waiting for ${label}`);
    await sleepMs(POLL_MS);
  }
}

/** Waits until `read` gives the state code `RUNNING`. */
async function untilRunning(read: () => Promise<string>): Promise<void> {
  const deadline = Date.now() + END_WAIT_MS;

  while (Date.now() < deadline) {
    if ((await read()) === "RUNNING") {
      return;
    }

    await sleepMs(POLL_MS);
  }

  throw new Error("the task run did not run within the wait");
}

describe("a closed shared async child (live worker)", () => {
  test("a child closed by a second cancel leaves seats for the wake-ups of other runs", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("e2e_closing_child", async (dbUrl) => {
      const tmpDir = mkdtempSync(path.join(tmpdir(), "perennial-e2e-closing-"));
      const workerScript = path.join(tmpDir, "closing_worker.ts");
      const releaseFile = path.join(tmpDir, "release_the_neighbour");
      writeFileSync(workerScript, WORKER_SOURCE, "utf8");

      const worker = spawn(process.execPath, [workerScript], {
        env: { ...process.env, PERENNIAL_E2E_DB_URL: dbUrl },
        stdio: ["ignore", "ignore", "pipe"],
      });

      let stderr = "";
      worker.stderr?.on("data", (chunk: Buffer) => {
        stderr += chunk.toString("utf8");
      });
      const client = assertOk(Perennial.create(callerDefinitions, { database: { url: dbUrl } }));

      try {
        const workerId = await untilLiveWorker(client);
        const hold = assertOk(await untilWritten(() => client.send(holdTask, { releaseFile })));
        const holdCode = async (): Promise<string> => stateCodeText(assertOk(await client.state(hold.run)).state);
        await untilRunning(holdCode);
        const stubborn = assertOk(await untilWritten(() => client.send(stubbornTask, { ms: 300_000 })));
        await untilRunning(async () => stateCodeText(assertOk(await client.state(stubborn.run)).state));
        const cancelled = await client.cancel(stubborn.run, { reason: "close the child", scope: "STOP_IF_RUNNING" });
        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        await until(() => stderr.includes(CHILD_DRAINS), "the worker to close the child of the stuck body");

        const started = assertOk(await untilWritten(() => client.start(timerFlow, { label: "T" })));
        const flowEnd = await client.wait(started.run, { maxWait: END_WAIT });
        assert.deepEqual(assertOk(flowEnd), { label: "T" }, `the timer flow: ${JSON.stringify(flowEnd)}; stderr=${stderr}`);
        assert.equal(await holdCode(), "RUNNING", "the neighbour still runs on the closed child");
        writeFileSync(releaseFile, "", "utf8");
        assert.deepEqual(assertOk(await client.wait(hold.run, { maxWait: END_WAIT })), { released: true });

        // Only the stuck body is left in the closed child: the worker kills the child, and the cancelled run gets its end.
        const stubbornEnd = await client.wait(stubborn.run, { maxWait: END_WAIT });
        assert.equal(stubbornEnd.kind, "NOT_COMPLETED", JSON.stringify(stubbornEnd));

        ignore(await client.ops.drainWorker(workerId, { reason: "closing child test complete" }));
      } finally {
        if (worker.exitCode === null) {
          worker.kill("SIGKILL");
        }

        await client.close();
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });
});
