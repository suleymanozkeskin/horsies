// End to end on live workers (real processes, real Postgres): `SHARED_THREAD` tasks run in worker-thread seats of a
// shared child, concurrently in one child, under their deadlines, and with their attempt wire (sends and the stop
// request). A timed-out thread body is not interrupted: its run ends when the body returns. A timed-out child retires
// after its neighbour, and the next run takes a new child.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Perennial,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  Retention,
  RunDeadline,
} from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const POLL_MS = 100;
const HOLD_INPUT = "h.object({ seconds: h.float(), path: h.string() })";
const HOLD_OUTPUT = "h.object({ pid: h.int(), thread: h.int() })";
const TASK_TIMEOUT = Duration.seconds(2);

/** The time that the program needs to load in a seat of the slow case. It is longer than `TASK_TIMEOUT`. */
const SLOW_SEAT_LOAD_MS = 3_000;

/** The worker script of a mixed child profile: isolated, shared async and shared thread seats. The program needs
 * `seatLoadMs` to load in the worker thread of a seat. */
function workerScript(seatLoadMs: number): string {
  const profile = [
    "{",
    `  name: "thread-seats-worker",`,
    `  isolated: { count: 1 },`,
    `  sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    // `culprit` times out at 2 s while `neighbour` sleeps 6 s after starting; a 15 s drain limit avoids racing `neighbour` at 5 s.
    `  sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(15) },`,
    `  workflows: { wakeUpCrashLimit: 3 },`,
    `  beatInterval: Duration.seconds(1),`,
    `  selfStopAfter: Duration.seconds(10),`,
    "}",
  ].join("\n");

  return [
    `import { appendFileSync } from "node:fs";`,
    `import { isMainThread, threadId } from "node:worker_threads";`,
    `import { Definitions, Duration, Perennial, Queue, Retention, Retry, RunDeadline, TaskRunId, defineDurableFunction, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    ``,
    `const sleep = (seconds) => new Promise((resolve) => setTimeout(resolve, Math.floor(seconds * 1000)));`,
    `const append = (file, text) => appendFileSync(file, text + "\\n");`,
    `const waitCell = new Int32Array(new SharedArrayBuffer(4));`,
    `if (!isMainThread) Atomics.wait(waitCell, 0, 0, ${String(seatLoadMs)});`,
    `const options = { execution: "SHARED_THREAD", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) };`,
    `const holdInput = ${HOLD_INPUT};`,
    `const holdOutput = ${HOLD_OUTPUT};`,
    `const threadHold = defineTask({ name: "ts_thread_hold", input: holdInput, output: holdOutput, ...options, timeout: Duration.seconds(2) });`,
    `const threadSleep = defineTask({ name: "ts_thread_sleep", input: holdInput, output: holdOutput, ...options });`,
    `const stopInput = h.object({ path: h.string() });`,
    `const threadStopAware = defineTask({ name: "ts_thread_stop_aware", input: stopInput, output: h.none(), ...options, timeout: Duration.seconds(2) });`,
    `const threadValue = defineTask({ name: "ts_thread_value", input: h.int(), output: h.int(), ...options });`,
    `const threadSends = defineTask({ name: "ts_thread_sends", input: h.int(), output: h.string(), ...options });`,
    `const inlineHold = defineDurableFunction({ name: "ts_inline_hold", version: 1, input: holdInput, output: h.bool(), execution: "ISOLATED", deadline: RunDeadline.after(Duration.minutes(5)) });`,
    `const isolatedPid = defineTask({ name: "ts_isolated_pid", input: h.none(), output: h.int(), execution: "ISOLATED", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) });`,
    ``,
    `const definitions = Definitions({`,
    `  tasks: [`,
    `    implement(threadHold, async (_attempt, input) => {`,
    `      append(input.path, String(process.pid));`,
    `      await sleep(input.seconds);`,
    `      return ok({ pid: process.pid, thread: threadId });`,
    `    }),`,
    `    implement(threadSleep, async (_attempt, input) => {`,
    `      append(input.path, String(process.pid));`,
    `      await sleep(input.seconds);`,
    `      return ok({ pid: process.pid, thread: threadId });`,
    `    }),`,
    `    implement(threadStopAware, async (attempt, input) => {`,
    `      for (;;) {`,
    `        const request = attempt.stopRequest();`,
    `        if (request.kind === "STOP_REQUESTED") {`,
    `          append(input.path, request.cause);`,
    `          return ok(null);`,
    `        }`,
    `        Atomics.wait(waitCell, 0, 0, 25);`,
    `      }`,
    `    }),`,
    `    implement(threadValue, async (_attempt, input) => ok(input)),`,
    `    implement(threadSends, async (attempt, input) => {`,
    `      const sent = await attempt.app.send(threadValue, input + 1);`,
    `      if (sent.kind !== "SENT") {`,
    `        throw new Error("attempt.app.send from a seat failed: " + JSON.stringify(sent));`,
    `      }`,
    `      const text = sent.run.id.toText();`,
    `      const parsed = TaskRunId.parse(text);`,
    `      if (parsed.kind !== "OK") {`,
    `        throw new Error("the seat worker could not parse the run id: " + JSON.stringify(parsed));`,
    `      }`,
    `      return ok(parsed.value.toText());`,
    `    }),`,
    `    implement(isolatedPid, async () => ok(process.pid)),`,
    `  ],`,
    `  workflows: [implement(inlineHold, async (ctx, input) => ok((await ctx.runInlineStep(threadHold, input)).kind === "COMPLETED"))],`,
    `});`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: ${profile},`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

const THREAD_OPTIONS = { execution: "SHARED_THREAD", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) } as const;
const HOLD_INPUT_TYPE = h.object({ seconds: h.float(), path: h.string() });
const HOLD_OUTPUT_TYPE = h.object({ pid: h.int(), thread: h.int() });
const THREAD_HOLD = defineTask({ name: "ts_thread_hold", input: HOLD_INPUT_TYPE, output: HOLD_OUTPUT_TYPE, ...THREAD_OPTIONS, timeout: TASK_TIMEOUT });
const THREAD_SLEEP = defineTask({ name: "ts_thread_sleep", input: HOLD_INPUT_TYPE, output: HOLD_OUTPUT_TYPE, ...THREAD_OPTIONS });
const THREAD_STOP_AWARE = defineTask({ name: "ts_thread_stop_aware", input: h.object({ path: h.string() }), output: h.none(), ...THREAD_OPTIONS, timeout: TASK_TIMEOUT });
const THREAD_VALUE = defineTask({ name: "ts_thread_value", input: h.int(), output: h.int(), ...THREAD_OPTIONS });
const THREAD_SENDS = defineTask({ name: "ts_thread_sends", input: h.int(), output: h.string(), ...THREAD_OPTIONS });

const INLINE_HOLD = defineDurableFunction({
  name: "ts_inline_hold",
  version: 1,
  input: HOLD_INPUT_TYPE,
  output: h.bool(),
  execution: "ISOLATED",
  deadline: RunDeadline.after(Duration.minutes(5)),
});

const ISOLATED_PID = defineTask({
  name: "ts_isolated_pid",
  input: h.none(),
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const SENDER_DEFINITIONS = Definitions({
  tasks: [
    implement(THREAD_HOLD, async () => ok({ pid: 0, thread: 0 })),
    implement(THREAD_SLEEP, async () => ok({ pid: 0, thread: 0 })),
    implement(THREAD_STOP_AWARE, async () => ok(null)),
    implement(THREAD_VALUE, async () => ok(0)),
    implement(THREAD_SENDS, async () => ok("")),
    implement(ISOLATED_PID, async () => ok(0)),
  ],
  workflows: [implement(INLINE_HOLD, async () => ok(false))],
});

const NODE_PATH = execFileSync("which", ["node"], { encoding: "utf8" }).trim();
const WORKER_RUNTIME = process.env["PERENNIAL_THREAD_WORKER_RUNTIME"] ?? NODE_PATH;

function lines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

async function until(holds: () => boolean, label: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`timed out waiting for ${label}`);
}

async function sendAndWait(
  client: Perennial,
  task: Parameters<Perennial["send"]>[0],
  input: unknown,
  maxWait = Duration.seconds(25),
): Promise<Record<string, unknown>> {
  const sent = (await client.send(task, input as never)) as unknown as { readonly kind: string; readonly run: never };

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  if (sent.kind !== "SENT") {
    return {};
  }

  return (await client.wait(sent.run, { maxWait })) as unknown as Record<string, unknown>;
}

async function withThreadWorker(
  label: string,
  runtimePath: string,
  body: (client: Perennial, directory: string) => Promise<void>,
  seatLoadMs = 0,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-thread-seats-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, workerScript(seatLoadMs), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);
      const created = Perennial.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value, directory);
      } catch (cause) {
        console.log("WORKER STDERR", worker.stderr().slice(-4000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended).catch(() => undefined);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("thread seats of a shared child, on a live worker", () => {
  test("a seat that needs longer to start than the timeout of its task costs the run no time", async () => {
    const body = async (client: Perennial, directory: string): Promise<void> => {
      const input = { seconds: 0.5, path: path.join(directory, "slow_seat") };
      const queued = await sendAndWait(client, THREAD_HOLD, input);

      assert.equal(queued["kind"], "COMPLETED", JSON.stringify(queued));

      const tooLong = await sendAndWait(client, THREAD_HOLD, { ...input, seconds: 2.5 });

      assert.equal(tooLong["kind"], "NOT_COMPLETED", JSON.stringify(tooLong));

      const reason = tooLong["reason"] as { readonly code: string };

      assert.ok(reason.code === "TASK_TIMEOUT" || reason.code === "TASK_STUCK", JSON.stringify(tooLong));
    };

    await withThreadWorker("thread_slow_seat", WORKER_RUNTIME, body, SLOW_SEAT_LOAD_MS);
  }, TIMEOUT_MS);

  test("a seat that needs longer to start than the timeout of an inline step costs the step no time", async () => {
    const body = async (client: Perennial, directory: string): Promise<void> => {
      const started = await client.start(INLINE_HOLD, { seconds: 0.5, path: path.join(directory, "slow_inline") });

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind === "STARTED") {
        const ended = await client.wait(started.run, { maxWait: Duration.seconds(40) });

        assert.equal(ended.kind, "COMPLETED", JSON.stringify(ended));
        assert.equal(ended.kind === "COMPLETED" && ended.value, true, "the inline step completed");
      }
    };

    await withThreadWorker("thread_slow_inline", WORKER_RUNTIME, body, SLOW_SEAT_LOAD_MS);
  }, TIMEOUT_MS);

  test("thread tasks run concurrently in one child, and a timeout leaves its neighbour finished", async () => {
    await withThreadWorker("thread_concurrent", WORKER_RUNTIME, async (client, directory) => {
      const isolated = await sendAndWait(client, ISOLATED_PID, null);

      assert.equal(isolated["kind"], "COMPLETED", JSON.stringify(isolated));

      const culpritPath = path.join(directory, "culprit");
      const neighbourPath = path.join(directory, "neighbour");
      const culprit = await client.send(THREAD_HOLD, { seconds: 2.5, path: culpritPath });
      const neighbour = await client.send(THREAD_SLEEP, { seconds: 1, path: neighbourPath });

      assert.equal(culprit.kind, "SENT", JSON.stringify(culprit));
      assert.equal(neighbour.kind, "SENT", JSON.stringify(neighbour));

      if (culprit.kind !== "SENT" || neighbour.kind !== "SENT") {
        return;
      }

      const neighbourOut = (await client.wait(neighbour.run, { maxWait: Duration.seconds(25) })) as unknown as Record<string, unknown>;
      const culpritOut = (await client.wait(culprit.run, { maxWait: Duration.seconds(25) })) as unknown as Record<string, unknown>;

      assert.equal(neighbourOut["kind"], "COMPLETED", JSON.stringify(neighbourOut));
      assert.equal(culpritOut["kind"], "NOT_COMPLETED", JSON.stringify(culpritOut));

      const reason = culpritOut["reason"] as { readonly code: string };
      assert.ok(reason.code === "TASK_TIMEOUT" || reason.code === "TASK_STUCK", JSON.stringify(culpritOut));

      const threads = lines(culpritPath);
      assert.ok(threads.length > 0, "the culprit body did not run");

      const neighbourValue = neighbourOut["value"] as { readonly pid: number; readonly thread: number };
      const culpritPid = Number(threads[0]);

      assert.notEqual(culpritPid, isolated["value"], "the thread task ran in the isolated child");
      assert.equal(neighbourValue.pid, culpritPid, "the two thread tasks ran in different children");
      assert.notEqual(neighbourValue.thread, 0);
    });
  }, TIMEOUT_MS);

  test("a timed-out thread task ends when its body returns, its neighbour keeps its value, and the next task runs in a new child", async () => {
    await withThreadWorker("thread_timeout_retire", WORKER_RUNTIME, async (client, directory) => {
      const culpritPath = path.join(directory, "culprit");
      const neighbourPath = path.join(directory, "neighbour");
      const culprit = await client.send(THREAD_HOLD, { seconds: 3, path: culpritPath });

      assert.equal(culprit.kind, "SENT", JSON.stringify(culprit));

      if (culprit.kind !== "SENT") {
        return;
      }

      await until(() => lines(culpritPath).length > 0, "the culprit body starts");

      const neighbour = await client.send(THREAD_SLEEP, { seconds: 6, path: neighbourPath });

      assert.equal(neighbour.kind, "SENT", JSON.stringify(neighbour));

      if (neighbour.kind !== "SENT") {
        return;
      }

      const culpritOut = (await client.wait(culprit.run, { maxWait: Duration.seconds(40) })) as unknown as Record<string, unknown>;
      const neighbourOut = (await client.wait(neighbour.run, { maxWait: Duration.seconds(40) })) as unknown as Record<string, unknown>;

      assert.equal(culpritOut["kind"], "NOT_COMPLETED", JSON.stringify(culpritOut));
      assert.equal((culpritOut["reason"] as { readonly code: string }).code, "TASK_TIMEOUT", JSON.stringify(culpritOut));
      assert.equal(neighbourOut["kind"], "COMPLETED", JSON.stringify(neighbourOut));

      const neighbourValue = neighbourOut["value"] as { readonly pid: number; readonly thread: number };
      const oldPid = Number(lines(culpritPath)[0]);

      assert.equal(neighbourValue.pid, oldPid, "the neighbour did not run in the old child");

      const culpritAttempts = await client.attempts(culprit.run);

      assert.equal(culpritAttempts.kind, "FOUND", JSON.stringify(culpritAttempts));

      if (culpritAttempts.kind === "FOUND") {
        const first = culpritAttempts.value[0];

        assert.equal(first?.kind, "ENDED", JSON.stringify(first));

        if (first?.kind === "ENDED") {
          assert.equal(first.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(first));
        }
      }

      await new Promise<void>((resolve) => setTimeout(resolve, 500));

      const later = await sendAndWait(client, THREAD_SLEEP, { seconds: 0, path: path.join(directory, "later") });
      const laterValue = later["value"] as { readonly pid: number; readonly thread: number };

      assert.equal(later["kind"], "COMPLETED", JSON.stringify(later));
      assert.notEqual(laterValue.pid, oldPid, "the next thread task ran in the old child");
    });
  }, TIMEOUT_MS);

  test("a thread body reads the timeout through its stop request and sends on its attempt wire", async () => {
    await withThreadWorker("thread_stop_and_send", WORKER_RUNTIME, async (client, directory) => {
      const stopPath = path.join(directory, "stop");
      const stopAware = await client.send(THREAD_STOP_AWARE, { path: stopPath });

      assert.equal(stopAware.kind, "SENT", JSON.stringify(stopAware));

      if (stopAware.kind !== "SENT") {
        return;
      }

      const neighbour = await client.send(THREAD_SLEEP, { seconds: 3, path: path.join(directory, "neighbour") });

      assert.equal(neighbour.kind, "SENT", JSON.stringify(neighbour));

      if (neighbour.kind !== "SENT") {
        return;
      }

      const stopped = (await client.wait(stopAware.run, { maxWait: Duration.seconds(25) })) as unknown as Record<string, unknown>;

      assert.equal(stopped["kind"], "NOT_COMPLETED", JSON.stringify(stopped));
      assert.equal((stopped["reason"] as { readonly code: string }).code, "TASK_TIMEOUT", JSON.stringify(stopped));
      await until(() => lines(stopPath).includes("TIMEOUT_PASSED"), "the thread body reads the stop request");
      assert.deepEqual(lines(stopPath), ["TIMEOUT_PASSED"]);

      const neighbourDone = (await client.wait(neighbour.run, { maxWait: Duration.seconds(25) })) as unknown as Record<string, unknown>;

      assert.equal(neighbourDone["kind"], "COMPLETED", JSON.stringify(neighbourDone));

      const sentTaskRunId = await sendAndWait(client, THREAD_SENDS, 41);

      assert.equal(sentTaskRunId["kind"], "COMPLETED", JSON.stringify(sentTaskRunId));
      assert.equal(typeof sentTaskRunId["value"], "string");
      assert.ok((sentTaskRunId["value"] as string).startsWith("tr_"), String(sentTaskRunId["value"]));
    });
  }, TIMEOUT_MS);
});
