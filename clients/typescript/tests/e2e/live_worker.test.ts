import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import {
  AllOf,
  Definitions,
  Duration,
  Horsies,
  Queue,
  Retention,
  Retry,
  SUPPORTED_EXECUTION_KINDS,
  TaskRunId,
  check,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
} from "horsies";
import type { WorkerId } from "horsies";

import { assertOk, assertDone } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

const HORSIES_INDEX_URL = pathToFileURL(
  path.resolve(import.meta.dirname, "../../horsies/src/index.ts"),
).href;

const CHILD_HOST_URL = pathToFileURL(
  path.resolve(import.meta.dirname, "../../horsies/src/engine/child_host.ts"),
).href;

const WRITE_RETRY_LIMIT = 40;
const WRITE_RETRY_PAUSE_MS = 250;

/**
 * Repeats a call whose outcome is `NOT_…` with a `LATER` reason (a worker that has just become live may not have opened
 * the partitions of the run yet). The in-call repair of the core (`giveUpAfter`) will do this inside the call.
 */
async function untilWritten<O extends { readonly kind: string }>(call: () => Promise<O>): Promise<O> {
  for (let attempt = 1; attempt < WRITE_RETRY_LIMIT; attempt += 1) {
    const outcome = await call();
    // SAFETY: the test narrows the type of this value by the kind checked next to it.
    const reason = (outcome as { readonly reason?: { readonly retry?: string } }).reason;

    if (reason?.retry !== "LATER") {
      return outcome;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, WRITE_RETRY_PAUSE_MS));
  }

  return call();
}

interface SpawnedWorkerHandle {
  readonly notices: readonly string[];
  readonly getStopped: () => { readonly ok: boolean; readonly cause?: string; readonly stoppedAt?: string } | undefined;
  readonly getStderr: () => string;
  readonly hasExited: () => boolean;
  readonly waitForExit: (timeoutMs?: number) => Promise<number | null>;
  readonly kill: () => void;
}

function spawnLiveWorkerScript(
  scriptPath: string,
  env: Record<string, string>,
): SpawnedWorkerHandle {
  const child = spawn(process.execPath, [scriptPath], {
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });

  const notices: string[] = [];

  let stoppedInfo:
    | { readonly ok: boolean; readonly cause?: string; readonly stoppedAt?: string }
    | undefined;

  let stdoutRemainder = "";
  let stderrBuf = "";
  let exited = false;
  let exitCode: number | null = null;

  child.stdout?.on("data", (chunk: Buffer) => {
    stdoutRemainder += chunk.toString("utf8");
    const lines = stdoutRemainder.split("\n");
    stdoutRemainder = lines.pop() ?? "";

    for (const line of lines) {
      if (line.startsWith("NOTICE:")) {
        notices.push(line.slice("NOTICE:".length));
      } else if (line.startsWith("STOPPED:")) {
        try {
          const parsed: unknown = JSON.parse(line.slice("STOPPED:".length));

          if (parsed !== null && parsed instanceof Object) {
            // SAFETY: worker script serializes `{ ok, cause?, stoppedAt? }` as JSON after `STOPPED:`.
            stoppedInfo = parsed as {
              readonly ok: boolean;
              readonly cause?: string;
              readonly stoppedAt?: string;
            };
          }
        } catch {
          // ignore malformed line
        }
      }
    }
  });

  child.stderr?.on("data", (chunk: Buffer) => {
    stderrBuf += chunk.toString("utf8");
  });

  const exitPromise = new Promise<number | null>((resolve) => {
    child.once("exit", (code) => {
      exited = true;
      exitCode = code;
      resolve(code);
    });
  });

  return {
    notices,
    getStopped: () => stoppedInfo,
    getStderr: () => stderrBuf,
    hasExited: () => exited,
    async waitForExit(timeoutMs = 20_000): Promise<number | null> {
      if (exited) {
        return exitCode;
      }

      const timer = new Promise<never>((_resolve, reject) => {
        const id = setTimeout(() => {
          reject(new Error(`worker process did not exit within ${timeoutMs}ms; stderr=${stderrBuf}`));
        }, timeoutMs);

        void exitPromise.finally(() => clearTimeout(id));
      });

      return await Promise.race([exitPromise, timer]);
    },
    kill(): void {
      if (!exited && child.exitCode === null) {
        child.kill("SIGKILL");
      }
    },
  };
}

async function waitForLiveWorker(
  client: Horsies,
  handle: SpawnedWorkerHandle,
  timeoutMs = 25_000,
): Promise<WorkerId> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (handle.hasExited()) {
      throw new Error(`worker exited prematurely before becoming LIVE; stderr=${handle.getStderr()}`);
    }

    const healthRes = await client.ops.health();

    if (healthRes.kind === "FOUND") {
      const live = healthRes.value.workers.find((w) => w.state === "LIVE");

      if (live !== undefined) {
        return live.id;
      }
    }

    await new Promise((resolve) => setTimeout(resolve, 150));
  }

  throw new Error(`timed out waiting for LIVE worker; stderr=${handle.getStderr()}`);
}

describe("live worker e2e (app.serve, child hosts, execution profiles, drainWorker)", () => {
  test("SHARED_ASYNC live worker executes task, durable workflow, and graph workflow, emits onNotice events, and drains cleanly via drainWorker", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("e2e_shared_async", async (dbUrl) => {
      const workQueue = Queue("e2e_async_work", { priority: 50 });
      const wfQueue = Queue("e2e_async_wf", { priority: 20 });

      const doubleTask = defineTask({
        name: "e2e_double",
        input: h.object({ n: h.int() }),
          output: h.object({ doubled: h.int() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: workQueue,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const combineTask = defineTask({
        name: "e2e_combine",
        input: h.object({
            left: h.object({ doubled: h.int() }),
            right: h.object({ doubled: h.int() }),
          }),
          output: h.object({ total: h.int() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: workQueue,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const attemptSendTask = defineTask({
        name: "e2e_attempt_send",
        input: h.object({ n: h.int() }),
          output: h.object({ sentTaskRunId: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: workQueue,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const durableWf = defineDurableFunction({
        name: "e2e_durable_wf",
        version: 1,
        input: h.object({ n: h.int() }),
          output: h.object({ result: h.int() }),
        execution: "SHARED_ASYNC", queue: wfQueue,
        deadline: Duration.minutes(5),
        retention: Retention.days(7),
        waitsOn: [doubleTask],
      });

      const graphWf = defineGraph({
        name: "e2e_graph_wf",
        version: 1,
        input: h.object({ a: h.int(), b: h.int() }),
          output: h.object({ total: h.int() }),
        execution: "SHARED_ASYNC", queue: wfQueue,
        deadline: Duration.minutes(5),
        retention: Retention.days(7),
      });

      const defs = Definitions({
        tasks: [
          implement(doubleTask, async (_a, i) => ok({ doubled: i.n * 2 })),
          implement(combineTask, async (_a, i) => ok({ total: i.left.doubled + i.right.doubled })),
          implement(attemptSendTask, async (attempt, i) => {
            const sent = await attempt.app.send(doubleTask, { n: i.n });

            if (sent.kind !== "SENT") {
              throw new Error(`attempt.app.send failed: ${sent.kind}`);
            }

            return ok({ sentTaskRunId: sent.run.id.toText() });
          }),
        ],
        workflows: [
          implement(durableWf, async (ctx, input) => {
            const s1 = await ctx.runStep(doubleTask, { n: input.n });
            const first = s1.kind === "COMPLETED" ? s1.value.doubled : -1;
            const s2 = await ctx.runStep(doubleTask, { n: first });

            return ok({ result: s2.kind === "COMPLETED" ? s2.value.doubled : -1 });
          }),
          implement(graphWf, {
            checkInputs: [{ a: 2, b: 3 }],
            build(g, input) {
              const left = g.task("left", doubleTask, { n: input.a });
              const right = g.task("right", doubleTask, { n: input.b });

              const merged = g.task(
                "merged",
                combineTask,
                { left: left.value(), right: right.value() },
                { waitsFor: AllOf([left, right]) },
              );

              return g.end({ output: merged, completesWhen: AllOf([merged]) });
            },
          }),
        ],
      });

      assertOk(check(defs));

      const tmpDir = mkdtempSync(path.join(tmpdir(), "horsies-e2e-async-"));
      const workerScript = path.join(tmpDir, "shared_async_worker.ts");

      const scriptSource = `
import {
  AllOf,
  Definitions,
  Duration,
  Horsies,
  Queue,
  Retention,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
} from ${JSON.stringify(HORSIES_INDEX_URL)};
import { serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};

const workQueue = Queue("e2e_async_work", { priority: 50 });
const wfQueue = Queue("e2e_async_wf", { priority: 20 });

const doubleTask = defineTask({
  name: "e2e_double",
  input: h.object({ n: h.int() }),
    output: h.object({ doubled: h.int() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: workQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const combineTask = defineTask({
  name: "e2e_combine",
  input: h.object({
      left: h.object({ doubled: h.int() }),
      right: h.object({ doubled: h.int() }),
    }),
    output: h.object({ total: h.int() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: workQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const attemptSendTask = defineTask({
  name: "e2e_attempt_send",
  input: h.object({ n: h.int() }),
    output: h.object({ sentTaskRunId: h.string() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: workQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const durableWf = defineDurableFunction({
  name: "e2e_durable_wf",
  version: 1,
  input: h.object({ n: h.int() }),
    output: h.object({ result: h.int() }),
  execution: "SHARED_ASYNC", queue: wfQueue,
  deadline: Duration.minutes(5),
  retention: Retention.days(7),
  waitsOn: [doubleTask],
});

const graphWf = defineGraph({
  name: "e2e_graph_wf",
  version: 1,
  input: h.object({ a: h.int(), b: h.int() }),
    output: h.object({ total: h.int() }),
  execution: "SHARED_ASYNC", queue: wfQueue,
  deadline: Duration.minutes(5),
  retention: Retention.days(7),
});

const defs = Definitions({
  tasks: [
    implement(doubleTask, async (_a, i) => ok({ doubled: i.n * 2 })),
    implement(combineTask, async (_a, i) => ok({ total: i.left.doubled + i.right.doubled })),
    implement(attemptSendTask, async (attempt, i) => {
      const sent = await attempt.app.send(doubleTask, { n: i.n });
      if (sent.kind !== "SENT") {
        throw new Error("attempt.app.send failed: " + sent.kind);
      }
      return ok({ sentTaskRunId: sent.run.id.toText() });
    }),
  ],
  workflows: [
    implement(durableWf, async (ctx, input) => {
      const s1 = await ctx.runStep(doubleTask, { n: input.n });
      const first = s1.kind === "COMPLETED" ? s1.value.doubled : -1;
      const s2 = await ctx.runStep(doubleTask, { n: first });
      return ok({ result: s2.kind === "COMPLETED" ? s2.value.doubled : -1 });
    }),
    implement(graphWf, {
      checkInputs: [{ a: 2, b: 3 }],
      build(g, input) {
        const left = g.task("left", doubleTask, { n: input.a });
        const right = g.task("right", doubleTask, { n: input.b });
        const merged = g.task(
          "merged",
          combineTask,
          { left: left.value(), right: right.value() },
          { waitsFor: AllOf([left, right]) },
        );
        return g.end({ output: merged, completesWhen: AllOf([merged]) });
      },
    }),
  ],
});

const emitNotice = (event: { readonly kind: string }): void => {
  process.stdout.write("NOTICE:" + JSON.stringify({ kind: event.kind }) + "\\n");
};

const childFlagAt = process.argv.indexOf("--horsies-child");
const rawArgs = childFlagAt === -1 ? [] : process.argv.slice(childFlagAt + 1);
if (rawArgs.length === 2 && /^\\d+$/.test(rawArgs[0] ?? "") && /^\\d+$/.test(rawArgs[1] ?? "")) {
  const code = await serveChildProcess({
    socketFd: Number.parseInt(rawArgs[0]!, 10),
    workerPid: Number.parseInt(rawArgs[1]!, 10),
    definitions: defs,
    noticeHandlers: new Map([["notice_handler_1", emitNotice]]),
  });
  process.exit(code);
}

const dbUrl = process.env["HORSIES_E2E_DB_URL"] ?? "";
const created = Horsies.create(defs, {
  database: { url: dbUrl },
  worker: {
    name: "e2e-shared-async-worker",
    sharedAsync: {
      count: 1,
      seatsPerProcess: 4,
      maxDrainTime: Duration.seconds(10),
    },
    workflows: { wakeUpCrashLimit: 3 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(10),
  },
});

if (created.kind !== "OK") {
  process.stderr.write("create failed: " + JSON.stringify(created.error.problems) + "\\n");
  process.exit(2);
}

const app = created.value;
app.ops.onNotice(emitNotice);

const stopped = await app.serve();
await app.close();

if (stopped.kind !== "OK") {
  process.stdout.write("STOPPED:" + JSON.stringify({ ok: false }) + "\\n");
  process.stderr.write("serve refused: " + JSON.stringify(stopped) + "\\n");
  process.exit(3);
}

process.stdout.write(
  "STOPPED:" +
    JSON.stringify({
      ok: true,
      cause: stopped.value.cause,
      stoppedAt: stopped.value.stoppedAt.toISOString(),
    }) +
    "\\n",
);
process.exit(0);
`;

      writeFileSync(workerScript, scriptSource, "utf8");

      const handle = spawnLiveWorkerScript(workerScript, { HORSIES_E2E_DB_URL: dbUrl });
      const client = assertOk(Horsies.create(defs, { database: { url: dbUrl } }));

      try {
        const workerId = await waitForLiveWorker(client, handle);

        // 1) Task end-to-end
        const sentTask = assertOk(await untilWritten(() => client.send(doubleTask, { n: 21 })));
        const taskOut = assertOk(await client.wait(sentTask.run, { maxWait: Duration.seconds(15) }));
        assert.deepEqual(taskOut, { doubled: 42 });

        // 1b) Attempt.app.send end-to-end inside a live worker
        const sentDispatch = assertOk(await untilWritten(() => client.send(attemptSendTask, { n: 17 })));

        const dispatchOut = assertOk(
          await client.wait(sentDispatch.run, { maxWait: Duration.seconds(15) }),
        );

        const parsedId = TaskRunId.parse(dispatchOut.sentTaskRunId);
        assert.ok(parsedId.kind === "OK", "expected valid TaskRunId string from attempt.app.send");
        const dispatchedRef = doubleTask.ref(parsedId.value);

        const dispatchedOut = assertOk(
          await client.wait(dispatchedRef, { maxWait: Duration.seconds(15) }),
        );

        assert.deepEqual(dispatchedOut, { doubled: 34 });

        // 2) Durable workflow end-to-end
        const startedDurable = assertOk(await untilWritten(() => client.start(durableWf, { n: 5 })));

        const durableOut = assertOk(
          await client.wait(startedDurable.run, { maxWait: Duration.seconds(15) }),
        );

        assert.deepEqual(durableOut, { result: 20 });

        // 3) Graph workflow end-to-end
        const startedGraph = assertOk(await untilWritten(() => client.start(graphWf, { a: 7, b: 8 })));

        const graphOut = assertOk(
          await client.wait(startedGraph.run, { maxWait: Duration.seconds(15) }),
        );

        assert.deepEqual(graphOut, { total: 30 });

        // Drain worker cleanly and verify Ok<WorkerStopped>
        const drained = assertOk(
          await client.ops.drainWorker(workerId, { reason: "e2e_shared_async_complete" }),
        );

        assert.equal(drained.kind, "APPLIED");

        const exitCode = await handle.waitForExit();
        assert.equal(exitCode, 0, `worker exited with ${String(exitCode)}; stderr=${handle.getStderr()}`);

        const stopped = handle.getStopped();
        assert.ok(stopped !== undefined, "expected STOPPED output from worker");
        assert.equal(stopped.ok, true);
        assert.equal(stopped.cause, "DRAIN_REQUEST");
        assert.ok(
          stopped.stoppedAt !== undefined && !Number.isNaN(Date.parse(stopped.stoppedAt)),
          "expected valid ISO stoppedAt",
        );

        // A worker that finished its drain reads STOPPED in the health report at once, not LIVE.
        const afterStop = await client.ops.health();

        if (afterStop.kind !== "FOUND") {
          throw new Error(`expected a health report after the stop, got ${afterStop.kind}`);
        }

        assert.deepEqual(
          afterStop.value.workers.map((worker) => worker.state),
          ["STOPPED"],
        );

        // Verify live notices arrived via app.ops.onNotice
        assert.ok(
          handle.notices.length > 0,
          `expected onNotice to receive live events, got 0; stderr=${handle.getStderr()}`,
        );
      } finally {
        handle.kill();
        await client.close();
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });

  test("ISOLATED live worker executes isolated task & workflow and drains cleanly; SHARED_THREAD profile checks", { timeout: TEST_TIMEOUT_MS }, async () => {
    // --- 1. Static check & Horsies.create validation for SHARED_THREAD ---
    assert.ok(SUPPORTED_EXECUTION_KINDS.includes("SHARED_ASYNC"));
    assert.ok(SUPPORTED_EXECUTION_KINDS.includes("ISOLATED"));
    assert.ok(SUPPORTED_EXECUTION_KINDS.includes("SHARED_THREAD"));

    const threadQ = Queue("e2e_thread_q", { priority: 50 });
    const sharedAsyncQ = Queue("e2e_async_check_q", { priority: 50 });

    const threadTask = defineTask({
      name: "e2e_thread_task",
      input: h.object({ n: h.int() }), output: h.object({ n: h.int() }),
      execution: "SHARED_THREAD", queue: threadQ,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const threadWf = defineDurableFunction({
      name: "e2e_thread_wf",
      version: 1,
      input: h.object({ n: h.int() }), output: h.object({ n: h.int() }),
      execution: "SHARED_THREAD", queue: threadQ,
      deadline: Duration.minutes(5),
      retention: Retention.days(7),
    });

    const threadTaskCheck = check(
      Definitions({ tasks: [implement(threadTask, async (_a, i) => ok({ n: i.n }))] }),
    );

    assert.equal(threadTaskCheck.kind, "OK", JSON.stringify(threadTaskCheck));

    const threadWfCheck = check(
      Definitions({ workflows: [implement(threadWf, async (_c, i) => ok({ n: i.n }))] }),
    );

    assert.equal(threadWfCheck.kind, "ERR");

    if (threadWfCheck.kind === "ERR") {
      assert.ok(
        threadWfCheck.error.problems.some((p) => p.code === "EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT"),
        `expected EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT, got ${JSON.stringify(threadWfCheck.error.problems)}`,
      );
    }

    // Worker config specifying sharedThread group alongside a supported sharedAsync task passes Horsies.create
    const asyncCheckTask = defineTask({
      name: "e2e_async_with_thread_group",
      input: h.object({ n: h.int() }), output: h.object({ n: h.int() }),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: sharedAsyncQ,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const asyncCheckDefs = Definitions({
      tasks: [implement(asyncCheckTask, async (_a, i) => ok({ n: i.n }))],
    });

    const threadGroupApp = assertOk(
      Horsies.create(asyncCheckDefs, {
        database: { url: "postgresql://postgres@127.0.0.1:55433/postgres" },
        worker: {
          name: "profile-check-worker",
          sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(10) },
          sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(10) },
        },
      }),
    );

    await threadGroupApp.close();

    // --- 2. Live ISOLATED worker executing isolated task + isolated workflow ---
    await withTempDatabase("e2e_isolated", async (dbUrl) => {
      const isoWorkQ = Queue("e2e_iso_work", { priority: 50 });
      const isoWfQ = Queue("e2e_iso_wf", { priority: 20 });

      const isoTask = defineTask({
        name: "e2e_iso_task",
        input: h.object({ text: h.string() }),
          output: h.object({ upper: h.string() }),
        execution: "ISOLATED", queue: isoWorkQ, cancelGrace: Duration.seconds(5), onStopRequest: "KILL_AFTER_GRACE",
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const isoWf = defineDurableFunction({
        name: "e2e_iso_wf",
        version: 1,
        input: h.object({ text: h.string() }),
          output: h.object({ upper: h.string() }),
        execution: "ISOLATED", queue: isoWfQ,
        deadline: Duration.minutes(5),
        retention: Retention.days(7),
        waitsOn: [isoTask],
      });

      const isoDefs = Definitions({
        tasks: [implement(isoTask, async (_a, i) => ok({ upper: i.text.toUpperCase() }))],
        workflows: [
          implement(isoWf, async (ctx, input) => {
            const step = await ctx.runStep(isoTask, { text: input.text });

            return ok({ upper: step.kind === "COMPLETED" ? step.value.upper : step.kind });
          }),
        ],
      });

      assertOk(check(isoDefs));

      const tmpDir = mkdtempSync(path.join(tmpdir(), "horsies-e2e-iso-"));
      const workerScript = path.join(tmpDir, "isolated_worker.ts");

      const scriptSource = `
import {
  Definitions,
  Duration,
  Horsies,
  Queue,
  Retention,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from ${JSON.stringify(HORSIES_INDEX_URL)};
import { serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};


const isoWorkQ = Queue("e2e_iso_work", { priority: 50 });
const isoWfQ = Queue("e2e_iso_wf", { priority: 20 });

const isoTask = defineTask({
  name: "e2e_iso_task",
  input: h.object({ text: h.string() }),
    output: h.object({ upper: h.string() }),
  execution: "ISOLATED", queue: isoWorkQ, cancelGrace: Duration.seconds(5), onStopRequest: "KILL_AFTER_GRACE",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const isoWf = defineDurableFunction({
  name: "e2e_iso_wf",
  version: 1,
  input: h.object({ text: h.string() }),
    output: h.object({ upper: h.string() }),
  execution: "ISOLATED", queue: isoWfQ,
  deadline: Duration.minutes(5),
  retention: Retention.days(7),
  waitsOn: [isoTask],
});

const isoDefs = Definitions({
  tasks: [implement(isoTask, async (_a, i) => ok({ upper: i.text.toUpperCase() }))],
  workflows: [
    implement(isoWf, async (ctx, input) => {
      const step = await ctx.runStep(isoTask, { text: input.text });
      return ok({ upper: step.kind === "COMPLETED" ? step.value.upper : step.kind });
    }),
  ],
});

const childFlagAt = process.argv.indexOf("--horsies-child");
const rawArgs = childFlagAt === -1 ? [] : process.argv.slice(childFlagAt + 1);
if (rawArgs.length === 2 && /^\\d+$/.test(rawArgs[0] ?? "") && /^\\d+$/.test(rawArgs[1] ?? "")) {
  const code = await serveChildProcess({
    socketFd: Number.parseInt(rawArgs[0]!, 10),
    workerPid: Number.parseInt(rawArgs[1]!, 10),
    definitions: isoDefs,
  });
  process.exit(code);
}

const dbUrl = process.env["HORSIES_E2E_ISO_DB_URL"] ?? "";
const created = Horsies.create(isoDefs, {
  database: { url: dbUrl },
  worker: {
    name: "e2e-isolated-worker",
    isolated: { count: 2 },
    workflows: { wakeUpCrashLimit: 3 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(10),
  },
});

if (created.kind !== "OK") {
  process.stderr.write("create failed: " + JSON.stringify(created.error.problems) + "\\n");
  process.exit(2);
}

const app = created.value;
const stopped = await app.serve();
await app.close();

if (stopped.kind !== "OK") {
  process.stdout.write("STOPPED:" + JSON.stringify({ ok: false }) + "\\n");
  process.stderr.write("serve refused: " + JSON.stringify(stopped) + "\\n");
  process.exit(3);
}

process.stdout.write(
  "STOPPED:" +
    JSON.stringify({
      ok: true,
      cause: stopped.value.cause,
      stoppedAt: stopped.value.stoppedAt.toISOString(),
    }) +
    "\\n",
);
process.exit(0);
`;

      writeFileSync(workerScript, scriptSource, "utf8");

      const handle = spawnLiveWorkerScript(workerScript, { HORSIES_E2E_ISO_DB_URL: dbUrl });
      const client = assertOk(Horsies.create(isoDefs, { database: { url: dbUrl } }));

      try {
        const workerId = await waitForLiveWorker(client, handle);

        const sentIso = assertOk(await untilWritten(() => client.send(isoTask, { text: "isolated" })));

        const isoTaskOut = assertOk(
          await client.wait(sentIso.run, { maxWait: Duration.seconds(20) }),
        );

        assert.deepEqual(isoTaskOut, { upper: "ISOLATED" });

        const startedIsoWf = assertOk(await untilWritten(() => client.start(isoWf, { text: "workflow" })));

        const isoWfOut = assertOk(
          await client.wait(startedIsoWf.run, { maxWait: Duration.seconds(20) }),
        );

        assert.deepEqual(isoWfOut, { upper: "WORKFLOW" });

        assertDone(await client.ops.drainWorker(workerId, { reason: "e2e_isolated_done" }));
        const exitCode = await handle.waitForExit();
        assert.equal(exitCode, 0, `isolated worker exited with ${String(exitCode)}; stderr=${handle.getStderr()}`);

        const stopped = handle.getStopped();
        assert.ok(stopped !== undefined && stopped.ok === true);
        assert.equal(stopped.cause, "DRAIN_REQUEST");
      } finally {
        handle.kill();
        await client.close();
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });
});
