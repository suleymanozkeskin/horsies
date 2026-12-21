// Process lifecycle checks on live TypeScript workers: two workers run tasks at the same time, a worker without
// prefetch holds no extra claimed task, and a lower-priority queue runs while the high queue is at its cap.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import {
  Cap,
  Definitions,
  Duration,
  Horsies,
  Queue,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type SendOutcome,
  type TaskDefinition,
  type TaskRunRef,
  type WorkerFacts,
} from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { assertKind } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TEST_TIMEOUT_MS = 180_000;
const PROFILE_VAR = "HORSIES_LIFECYCLE_PROFILE";
const POLL_MS = 50;

interface SecondsInput {
  readonly seconds: number;
}

const SECONDS_IN = h.object({ seconds: h.float() });
const Q_HIGH = Queue("lv_high", { priority: 1, cap: Cap.atMost(2) });
const Q_NORMAL = Queue("lv_normal", { priority: 5 });

const ISOLATED = {
  execution: "ISOLATED",
  timeout: Duration.seconds(60),
  cancelGrace: Duration.milliseconds(500),
  retry: Retry.none(),
  retention: Retention.days(7),
} as const;

const SHORT_ISOLATED = defineTask({
  name: "lv_short_isolated",
  input: SECONDS_IN,
  output: h.int(),
  ...ISOLATED,
});

const SLOW_HIGH = defineTask({
  name: "lv_slow_on_high_queue",
  input: SECONDS_IN,
  output: h.int(),
  ...ISOLATED,
  queue: Q_HIGH,
});

const SLOW_NORMAL = defineTask({
  name: "lv_slow_on_normal_queue",
  input: SECONDS_IN,
  output: h.int(),
  ...ISOLATED,
  queue: Q_NORMAL,
});

const SENDER_DEFS = Definitions({
  tasks: [
    implement(SHORT_ISOLATED, async () => ok(0)),
    implement(SLOW_HIGH, async () => ok(0)),
    implement(SLOW_NORMAL, async () => ok(0)),
  ],
});

function workerSource(): string {
  return [
    `import { Cap, Definitions, Duration, Horsies, Queue, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));`,
    `const secondsIn = h.object({ seconds: h.float() });`,
    `const high = Queue("lv_high", { priority: 1, cap: Cap.atMost(2) });`,
    `const normal = Queue("lv_normal", { priority: 5 });`,
    `const isolated = { execution: "ISOLATED", timeout: Duration.seconds(60), cancelGrace: Duration.milliseconds(500), retry: Retry.none(), retention: Retention.days(7) };`,
    `const shortIsolated = defineTask({ name: "lv_short_isolated", input: secondsIn, output: h.int(), ...isolated });`,
    `const slowHigh = defineTask({ name: "lv_slow_on_high_queue", input: secondsIn, output: h.int(), ...isolated, queue: high });`,
    `const slowNormal = defineTask({ name: "lv_slow_on_normal_queue", input: secondsIn, output: h.int(), ...isolated, queue: normal });`,
    `const slowBody = async (_attempt, input) => { await sleep(input.seconds * 1000); return ok(process.pid); };`,
    `const definitions = Definitions({ tasks: [implement(shortIsolated, slowBody), implement(slowHigh, slowBody), implement(slowNormal, slowBody)] });`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const profile = process.env[${JSON.stringify(PROFILE_VAR)}] ?? "one";`,
    `let worker;`,
    `switch (profile) {`,
    `  case "only-one": worker = { name: "lv-only-one", isolated: { count: 1 } }; break;`,
    `  case "one": worker = { name: "lv-one", isolated: { count: 1 } }; break;`,
    `  case "main": worker = { name: "lv-main", isolated: { count: 2 } }; break;`,
    `  case "four": worker = { name: "lv-four", isolated: { count: 4 } }; break;`,
    `  default: throw new Error("unknown profile " + profile);`,
    `}`,
    `worker = { ...worker, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10), shutdownWaitLimit: Duration.seconds(10) };`,
    `const created = Horsies.create(definitions, { database: { url: process.env.HORSIES_CLI_DB_URL ?? "" }, worker });`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function sleep(ms: number): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, ms));
}

async function untilSent<R>(call: () => Promise<SendOutcome<R>>): Promise<R> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const outcome = await call();

    if (outcome.kind === "SENT") {
      return outcome.run;
    }

    if (outcome.kind === "NOT_SENT" && outcome.reason.retry === "LATER" && Date.now() < deadline) {
      await sleep(200);
      continue;
    }

    assert.fail(`send did not commit: ${JSON.stringify(outcome)}`);
  }
}

async function sendSeconds(
  client: Horsies,
  task: TaskDefinition<SecondsInput, number, never>,
  seconds: number,
): Promise<TaskRunRef<SecondsInput, number, never>> {
  return untilSent(() => client.send(task, { seconds }));
}

async function stateCodeOf(
  client: Horsies,
  run: TaskRunRef<SecondsInput, number, never>,
): Promise<string> {
  const state = assertKind(await client.state(run), "FOUND");

  return state.value.state.kind === "OPEN" ? state.value.state.code : "ENDED";
}

async function completedPid(
  client: Horsies,
  run: TaskRunRef<SecondsInput, number, never>,
  seconds = 30,
): Promise<number> {
  const ended = assertKind(await client.wait(run, { maxWait: Duration.seconds(seconds) }), "COMPLETED");

  return ended.value;
}

async function waitForWorkers(client: Horsies, count: number): Promise<void> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const health = await client.ops.health();

    if (health.kind === "FOUND") {
      const live = health.value.workers.filter(
        (worker): worker is WorkerFacts => worker.kind === "WORKER_FACTS" && worker.state === "LIVE",
      );

      if (live.length >= count) {
        await sleep(1_000);

        return;
      }
    }

    if (Date.now() > deadline) {
      throw new Error(`fewer than ${String(count)} live workers in 60 s: ${JSON.stringify(health)}`);
    }

    await sleep(150);
  }
}

async function untilRunning(
  client: Horsies,
  run: TaskRunRef<SecondsInput, number, never>,
  seconds = 20,
): Promise<void> {
  const deadline = Date.now() + seconds * 1_000;

  while (Date.now() < deadline) {
    if ((await stateCodeOf(client, run)) === "RUNNING") {
      return;
    }

    await sleep(POLL_MS);
  }

  throw new Error("the task did not reach RUNNING");
}

async function withLifecycleWorld(
  label: string,
  body: (client: Horsies, start: (profile: string) => ReturnType<typeof spawnWorker>) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-lifecycle-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "lifecycle_worker.ts");

      writeFileSync(scriptPath, workerSource(), "utf8");

      const created = Horsies.create(SENDER_DEFS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const spawned: ReturnType<typeof spawnWorker>[] = [];

      const start = (profile: string): ReturnType<typeof spawnWorker> => {
        const worker = spawnWorker([scriptPath], databaseUrl, { [PROFILE_VAR]: profile });

        spawned.push(worker);

        return worker;
      };

      try {
        await body(created.value, start);
      } catch (cause) {
        for (const worker of spawned) {
          console.log("LIFECYCLE WORKER STDERR", worker.stderr().slice(-3000));
        }

        throw cause;
      } finally {
        for (const worker of spawned) {
          if (worker.child.exitCode === null && worker.child.signalCode === null) {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended, 10_000, "lifecycle worker kill").catch(() => undefined);
          }
        }

        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("process lifecycle on live workers", () => {
  test("two worker processes run tasks at the same time and every task succeeds", async () => {
    await withLifecycleWorld("lifecycle_two_workers", async (client, start) => {
      start("one");
      start("main");

      await waitForWorkers(client, 2);

      const runs: TaskRunRef<SecondsInput, number, never>[] = [];

      for (let index = 0; index < 6; index += 1) {
        runs.push(await sendSeconds(client, SHORT_ISOLATED, 1.5));
      }

      const deadline = Date.now() + 40_000;
      let best = 0;
      let reached = false;

      while (Date.now() < deadline) {
        let running = 0;

        for (const run of runs) {
          if ((await stateCodeOf(client, run)) === "RUNNING") {
            running += 1;
          }
        }

        best = Math.max(best, running);

        if (running >= 2) {
          reached = true;
          break;
        }

        await sleep(POLL_MS);
      }

      assert.ok(reached, `at most ${String(best)} of ${String(runs.length)} runs were RUNNING at once within 40s`);

      const pids: number[] = [];

      for (const run of runs) {
        pids.push(await completedPid(client, run, 40));
      }

      assert.ok(new Set(pids).size >= 2, `every task ran in one child process: ${JSON.stringify(pids)}`);
    });
  }, TEST_TIMEOUT_MS);

  test("a worker without a claim ahead never holds more claimed tasks than it has free children", async () => {
    await withLifecycleWorld("lifecycle_no_prefetch", async (client, start) => {
      const worker = start("only-one");

      await untilLive(client, worker.stderr);

      const runs: TaskRunRef<SecondsInput, number, never>[] = [];

      for (let index = 0; index < 6; index += 1) {
        runs.push(await sendSeconds(client, SHORT_ISOLATED, 0.4));
      }

      let mostClaimedNotRunning = 0;
      let pending = [...runs];
      const deadline = Date.now() + 60_000;

      while (pending.length > 0 && Date.now() < deadline) {
        let claimed = 0;
        const stillOpen: TaskRunRef<SecondsInput, number, never>[] = [];

        for (const run of pending) {
          const code = await stateCodeOf(client, run);

          if (code !== "ENDED") {
            stillOpen.push(run);

            if (code === "CLAIMED") {
              claimed += 1;
            }
          }
        }

        mostClaimedNotRunning = Math.max(mostClaimedNotRunning, claimed);
        pending = stillOpen;
        await sleep(20);
      }

      assert.equal(pending.length, 0, "not every task ended");

      for (const run of runs) {
        assert.ok(Number.isInteger(await completedPid(client, run, 30)));
      }

      assert.ok(
        mostClaimedNotRunning <= 1,
        `the worker held ${String(mostClaimedNotRunning)} claimed tasks that did not run`,
      );
    });
  }, TEST_TIMEOUT_MS);

  test("a lower-priority queue runs while the high queue is at its cap and still has waiting tasks", async () => {
    await withLifecycleWorld("lifecycle_queue_backfill", async (client, start) => {
      const worker = start("four");

      await untilLive(client, worker.stderr);

      const high: TaskRunRef<SecondsInput, number, never>[] = [];

      for (let index = 0; index < 8; index += 1) {
        high.push(await sendSeconds(client, SLOW_HIGH, 4.0));
      }

      const firstHigh = high[0];

      assert.notEqual(firstHigh, undefined);

      if (firstHigh === undefined) {
        return;
      }

      await untilRunning(client, firstHigh);

      const normal = await sendSeconds(client, SLOW_NORMAL, 0.5);
      const normalEnd = await client.wait(normal, { maxWait: Duration.seconds(20) });

      assert.equal(normalEnd.kind, "COMPLETED", JSON.stringify(normalEnd));

      const lastHigh = high[high.length - 1];

      assert.notEqual(lastHigh, undefined);

      if (lastHigh === undefined) {
        return;
      }

      const lastHighState = await stateCodeOf(client, lastHigh);

      assert.notEqual(lastHighState, "ENDED", "the normal task ran only after the high queue drained");

      for (const run of high) {
        assert.ok(Number.isInteger(await completedPid(client, run, 60)));
      }
    });
  }, TEST_TIMEOUT_MS);
});
