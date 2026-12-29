// Live cluster tests: several worker processes on one database.
//
// Spread of tasks over two workers, the cluster cap and queue caps across workers, failure releasing a cap place, a
// retry budget spent on two workers, a worker killed while a task runs, a task claimed ahead and recovered once, two
// workers with short leases and claims ahead that never run a body twice, and the fencing token of each execution
// seat. Real worker processes, real PostgreSQL, real child processes.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import {
  Cap,
  Definitions,
  Duration,
  Perennial,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  defineError,
  defineTask,
  err,
  h,
  ignore,
  implement,
  ok,
  type TaskDefinition,
  type TaskRunRef,
} from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 180_000;
const POLL_MS = 150;
const PROFILE_VAR = "PERENNIAL_CLUSTER_PROFILE";

const LOSS_CODES = [...PROCESS_LOSS_CODES, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"] as const;

const SLOW_IN = h.object({ path: h.string(), seconds: h.float() });
const TOKEN_IN = h.object({ path: h.string(), token: h.string(), seconds: h.float() });

const Boom = defineError("IG_BOOM", h.object({ text: h.string() }));
const Q_CAP_ONE = Queue("ig_cap_one", { priority: 10, cap: Cap.atMost(1) });
const Q_CAP_TWO = Queue("ig_cap_two", { priority: 10, cap: Cap.atMost(2) });

const ISOLATED = { execution: "ISOLATED", timeout: Duration.seconds(120), cancelGrace: Duration.milliseconds(500), retention: Retention.days(7) } as const;

const SLOW = defineTask({ name: "ig_slow", input: SLOW_IN, output: h.int(), ...ISOLATED, retry: Retry.none() });
const SLOW_CAP_ONE = defineTask({ name: "ig_slow_cap_one", input: SLOW_IN, output: h.int(), ...ISOLATED, queue: Q_CAP_ONE, retry: Retry.none() });
const SLOW_CAP_TWO = defineTask({ name: "ig_slow_cap_two", input: SLOW_IN, output: h.int(), ...ISOLATED, queue: Q_CAP_TWO, retry: Retry.none() });
const TOKEN = defineTask({ name: "ig_token", input: TOKEN_IN, output: h.string(), ...ISOLATED, retry: Retry.none() });

const TOKEN_RETRIED = defineTask({
  name: "ig_token_retried",
  input: TOKEN_IN,
  output: h.string(),
  ...ISOLATED,
  retry: Retry.fixed({ maxAttempts: 4, delay: Duration.seconds(1), on: [...LOSS_CODES] }),
});

const FAIL_CAP = defineTask({ name: "ig_fail_cluster_cap", input: SLOW_IN, output: h.int(), errors: [Boom], ...ISOLATED, retry: Retry.none() });

const ALWAYS_FAILS = defineTask({
  name: "ig_always_fails",
  input: SLOW_IN,
  output: h.int(),
  errors: [Boom],
  ...ISOLATED,
  retry: Retry.fixed({ maxAttempts: 10, delay: Duration.seconds(1), on: [Boom] }),
});

const FENCE_ISOLATED = defineTask({
  name: "ig_fence_isolated",
  input: h.int(),
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.seconds(30),
  cancelGrace: Duration.milliseconds(500),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const FENCE_SHARED_ASYNC = defineTask({
  name: "ig_fence_shared_async",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  cancelGrace: Duration.milliseconds(500),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const FENCE_SHARED_THREAD = defineTask({
  name: "ig_fence_shared_thread",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const SENDER_DEFINITIONS = Definitions({
  tasks: [
    implement(SLOW, async () => ok(0)),
    implement(SLOW_CAP_ONE, async () => ok(0)),
    implement(SLOW_CAP_TWO, async () => ok(0)),
    implement(TOKEN, async () => ok("")),
    implement(TOKEN_RETRIED, async () => ok("")),
    implement(FAIL_CAP, async () => err(Boom({ text: "no" }))),
    implement(ALWAYS_FAILS, async () => err(Boom({ text: "no" }))),
    implement(FENCE_ISOLATED, async () => ok(0)),
    implement(FENCE_SHARED_ASYNC, async () => ok(0)),
    implement(FENCE_SHARED_THREAD, async () => ok(0)),
  ],
});

function workerSource(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Cap, Definitions, Duration, Perennial, PROCESS_LOSS_CODES, Queue, Retention, Retry, defineError, defineTask, err, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const LOSS_CODES = [...PROCESS_LOSS_CODES, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"];`,
    `const slowIn = h.object({ path: h.string(), seconds: h.float() });`,
    `const tokenIn = h.object({ path: h.string(), token: h.string(), seconds: h.float() });`,
    `const Boom = defineError("IG_BOOM", h.object({ text: h.string() }));`,
    `const qCapOne = Queue("ig_cap_one", { priority: 10, cap: Cap.atMost(1) });`,
    `const qCapTwo = Queue("ig_cap_two", { priority: 10, cap: Cap.atMost(2) });`,
    `const isolated = { execution: "ISOLATED", timeout: Duration.seconds(120), cancelGrace: Duration.milliseconds(500), retention: Retention.days(7) };`,
    `const slow = defineTask({ name: "ig_slow", input: slowIn, output: h.int(), ...isolated, retry: Retry.none() });`,
    `const slowCapOne = defineTask({ name: "ig_slow_cap_one", input: slowIn, output: h.int(), ...isolated, queue: qCapOne, retry: Retry.none() });`,
    `const slowCapTwo = defineTask({ name: "ig_slow_cap_two", input: slowIn, output: h.int(), ...isolated, queue: qCapTwo, retry: Retry.none() });`,
    `const token = defineTask({ name: "ig_token", input: tokenIn, output: h.string(), ...isolated, retry: Retry.none() });`,
    `const tokenRetried = defineTask({ name: "ig_token_retried", input: tokenIn, output: h.string(), ...isolated, retry: Retry.fixed({ maxAttempts: 4, delay: Duration.seconds(1), on: LOSS_CODES }) });`,
    `const failCap = defineTask({ name: "ig_fail_cluster_cap", input: slowIn, output: h.int(), errors: [Boom], ...isolated, retry: Retry.none() });`,
    `const alwaysFails = defineTask({ name: "ig_always_fails", input: slowIn, output: h.int(), errors: [Boom], ...isolated, retry: Retry.fixed({ maxAttempts: 10, delay: Duration.seconds(1), on: [Boom] }) });`,
    `const fenceIsolated = defineTask({ name: "ig_fence_isolated", input: h.int(), output: h.int(), execution: "ISOLATED", timeout: Duration.seconds(30), cancelGrace: Duration.milliseconds(500), retry: Retry.none(), retention: Retention.days(7) });`,
    `const fenceSharedAsync = defineTask({ name: "ig_fence_shared_async", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30), cancelGrace: Duration.milliseconds(500), retry: Retry.none(), retention: Retention.days(7) });`,
    `const fenceSharedThread = defineTask({ name: "ig_fence_shared_thread", input: h.int(), output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(7) });`,
    `const slowBody = (effect) => async (_a, value) => { append(value.path, "start:" + (Date.now() / 1000)); await sleep(value.seconds * 1000); append(value.path, "end:" + (Date.now() / 1000)); return ok(process.pid); };`,
    `const profile = process.env[${JSON.stringify(PROFILE_VAR)}] ?? "one";`,
    `const clusterCap = profile === "cluster2" ? Cap.atMost(2) : profile === "cluster1" ? Cap.atMost(1) : Cap.UNLIMITED;`,
    `const definitions = Definitions({`,
    `  cluster: { clusterCap },`,
    `  tasks: [`,
    `    implement(slow, slowBody()),`,
    `    implement(slowCapOne, slowBody()),`,
    `    implement(slowCapTwo, slowBody()),`,
    `    implement(token, async (_a, value) => { append(value.path, value.token + ":" + process.pid); await sleep(value.seconds * 1000); return ok(value.token); }),`,
    `    implement(tokenRetried, async (_a, value) => { append(value.path, value.token + ":" + process.pid); await sleep(value.seconds * 1000); return ok(value.token); }),`,
    `    implement(failCap, async () => err(Boom({ text: "no" }))),`,
    `    implement(alwaysFails, async (_a, value) => { await sleep(value.seconds * 1000); return err(Boom({ text: "no" })); }),`,
    `    implement(fenceIsolated, async (attempt) => ok(attempt.fencingToken)),`,
    `    implement(fenceSharedAsync, async (attempt) => ok(attempt.fencingToken)),`,
    `    implement(fenceSharedThread, async (attempt) => ok(attempt.fencingToken)),`,
    `  ],`,
    `});`,
    `const shortLease = { claimLease: Duration.seconds(3), beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(3), livenessMargin: Duration.seconds(1), shutdownWaitLimit: Duration.seconds(10) };`,
    `const sharedAsync = { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) };`,
    `const sharedThread = { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) };`,
    `let worker;`,
    `switch (profile) {`,
    `  case "one": worker = { name: "ig-one", isolated: { count: 1 }, ...shortLease }; break;`,
    `  case "two": worker = { name: "ig-two", isolated: { count: 2 }, ...shortLease }; break;`,
    `  case "cluster2": worker = { name: "ig-cluster-two", isolated: { count: 2 }, ...shortLease }; break;`,
    `  case "cluster1": worker = { name: "ig-cluster-one", isolated: { count: 2 }, ...shortLease }; break;`,
    `  case "lease": worker = { name: "ig-lease", isolated: { count: 1 }, ...shortLease }; break;`,
    `  case "prefetch": worker = { name: "ig-lease-ahead", isolated: { count: 1 }, prefetchBuffer: 1, ...shortLease }; break;`,
    `  case "all": worker = { name: "ig-seats", isolated: { count: 2 }, sharedAsync, sharedThread, ...shortLease }; break;`,
    `  default: throw new Error("unknown profile " + profile);`,
    `}`,
    `const created = Perennial.create(definitions, { database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" }, worker });`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

function lines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

function spans(file: string): [number, number][] {
  const starts: number[] = [];
  const ends: number[] = [];

  for (const line of lines(file)) {
    const [kind, stamp] = line.split(":");
    const value = Number(stamp);

    if (kind === "start") {
      starts.push(value);
    } else if (kind === "end") {
      ends.push(value);
    }
  }

  starts.sort((left, right) => left - right);
  ends.sort((left, right) => left - right);

  return starts.map((start, index) => [start, ends[index] ?? Number.NaN] as const);
}

function maxOverlap(intervals: readonly [number, number][]): number {
  const edges: [number, number][] = [];

  for (const [start, end] of intervals) {
    edges.push([start, 1], [end, -1]);
  }

  edges.sort((left, right) => (left[0] === right[0] ? left[1] - right[1] : left[0] - right[0]));

  let running = 0;
  let peak = 0;

  for (const [, delta] of edges) {
    running += delta;
    peak = Math.max(peak, running);
  }

  return peak;
}

async function sleep(ms: number): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, ms));
}

async function until(holds: () => boolean, label: string, timeoutMs = WAIT_BOUND_MS): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await sleep(POLL_MS);
  }

  throw new Error(`timed out waiting for ${label}`);
}

async function waitForWorkers(client: Perennial, count: number): Promise<void> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const health = await client.ops.health();

    if (health.kind === "FOUND" && health.value.workers.filter((worker) => worker.state === "LIVE").length >= count) {
      await sleep(1_000);

      return;
    }

    if (Date.now() > deadline) {
      throw new Error(`fewer than ${String(count)} live workers in 60 s: ${JSON.stringify(health)}`);
    }

    await sleep(POLL_MS);
  }
}

async function untilSent<O extends { readonly kind: string; readonly reason?: { readonly retry?: string } }>(
  call: () => Promise<O>,
): Promise<Extract<O, { readonly kind: "SENT" }>> {
  const deadline = Date.now() + 60_000;

  for (;;) {
    const outcome = await call();

    if (outcome.kind === "SENT") {
      return outcome as Extract<O, { readonly kind: "SENT" }>;
    }

    if (outcome.reason?.retry !== "LATER" || Date.now() > deadline) {
      assert.fail(`send did not commit: ${JSON.stringify(outcome)}`);
    }

    await sleep(200);
  }
}

async function workerIds(client: Perennial, run: Parameters<Perennial["attempts"]>[0]): Promise<string[]> {
  const found = await client.attempts(run);

  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind !== "FOUND") {
    return [];
  }

  return found.value.map((attempt) => attempt.worker.toText());
}

/** Waits until `run` has `count` attempts or more: every attempt before the last one has ended. */
async function untilAttempts(client: Perennial, run: Parameters<Perennial["attempts"]>[0], count: number): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while ((await workerIds(client, run)).length < count) {
    if (Date.now() > deadline) {
      throw new Error(`the run did not reach ${String(count)} attempts`);
    }

    await sleep(POLL_MS);
  }
}

async function completedValue<T>(
  read: () => Promise<{ readonly kind: string; readonly value?: T }>,
): Promise<T> {
  const outcome = await read();

  assert.equal(outcome.kind, "COMPLETED", JSON.stringify(outcome));

  if (outcome.kind !== "COMPLETED" || outcome.value === undefined) {
    throw new Error(`run did not complete: ${JSON.stringify(outcome)}`);
  }

  return outcome.value;
}

interface ClusterWorld {
  readonly client: Perennial;
  readonly directory: string;
  readonly start: (profile: string) => ReturnType<typeof spawnWorker>;
}

async function withClusterWorld(
  label: string,
  body: (world: ClusterWorld) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-cluster-live-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "cluster_worker.ts");

      writeFileSync(scriptPath, workerSource(), "utf8");

      const created = Perennial.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const client = created.value;
      const spawned: ReturnType<typeof spawnWorker>[] = [];

      const start = (profile: string): ReturnType<typeof spawnWorker> => {
        const worker = spawnWorker([scriptPath], databaseUrl, { [PROFILE_VAR]: profile });

        spawned.push(worker);

        return worker;
      };

      try {
        await body({ client, directory, start });
      } catch (cause) {
        for (const worker of spawned) {
          console.log("CLUSTER WORKER STDERR", worker.stderr().slice(-3000));
        }

        throw cause;
      } finally {
        for (const worker of spawned) {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended, 10_000, "cluster worker kill").catch(() => undefined);
        }

        await client.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

async function sendSlow(
  client: Perennial,
  task: TaskDefinition<{ readonly path: string; readonly seconds: number }, number, never>,
  file: string,
  seconds: number,
): Promise<TaskRunRef<{ readonly path: string; readonly seconds: number }, number, never>> {
  const sent = await untilSent(() => client.send(task, { path: file, seconds }));

  return sent.run;
}

describe("cluster on live workers", () => {
  test("two workers both claim some of ten tasks and every task completes", async () => {
    await withClusterWorld("cluster_spread", async ({ client, directory, start }) => {
      const file = path.join(directory, "spread");

      start("one");
      start("one");
      await waitForWorkers(client, 2);

      const runs = [];

      for (let index = 0; index < 10; index += 1) {
        runs.push(await sendSlow(client, SLOW, file, 0.5));
      }

      for (const run of runs) {
        await completedValue<number>(() => client.wait(run, { maxWait: Duration.seconds(60) }));
      }

      const workers = new Set<string>();

      for (const run of runs) {
        for (const id of await workerIds(client, run)) {
          workers.add(id);
        }
      }

      assert.equal(workers.size, 2, `one worker claimed every task: ${JSON.stringify([...workers])}`);
    });
  }, TEST_TIMEOUT_MS);

  test("the cluster cap holds the number of running tasks across two workers", async () => {
    await withClusterWorld("cluster_cap", async ({ client, directory, start }) => {
      const capFile = path.join(directory, "cap");

      start("cluster2");
      start("cluster2");
      await waitForWorkers(client, 2);

      const capped = [];

      for (let index = 0; index < 6; index += 1) {
        capped.push(await sendSlow(client, SLOW, capFile, 1.0));
      }

      for (const run of capped) {
        await completedValue<number>(() => client.wait(run, { maxWait: Duration.seconds(90) }));
      }

      assert.equal(spans(capFile).length, 6);
      assert.equal(maxOverlap(spans(capFile)), 2, "the cluster cap is 2: two tasks run at once, never three");
    });
  }, TEST_TIMEOUT_MS);

  test("a queue cap holds across two workers and two queues run at the same time each at its cap", async () => {
    await withClusterWorld("cluster_queue_caps", async ({ client, directory, start }) => {
      const oneFile = path.join(directory, "one");
      const twoFile = path.join(directory, "two");
      const cappedFile = path.join(directory, "capped");

      start("two");
      start("two");
      await waitForWorkers(client, 2);

      const capped = [];

      for (let index = 0; index < 6; index += 1) {
        capped.push(await sendSlow(client, SLOW_CAP_TWO, cappedFile, 1.0));
      }

      for (const run of capped) {
        await completedValue<number>(() => client.wait(run, { maxWait: Duration.seconds(90) }));
      }

      assert.equal(spans(cappedFile).length, 6);
      assert.equal(maxOverlap(spans(cappedFile)), 2, "the queue cap is 2: two run at once, never three");

      const one = [];
      const two = [];

      for (let index = 0; index < 3; index += 1) {
        one.push(await sendSlow(client, SLOW_CAP_ONE, oneFile, 1.0));
      }

      for (let index = 0; index < 4; index += 1) {
        two.push(await sendSlow(client, SLOW_CAP_TWO, twoFile, 1.0));
      }

      for (const run of [...one, ...two]) {
        await completedValue<number>(() => client.wait(run, { maxWait: Duration.seconds(90) }));
      }

      assert.equal(spans(oneFile).length, 3);
      assert.equal(spans(twoFile).length, 4);
      assert.equal(maxOverlap(spans(oneFile)), 1, "queue one has cap 1");
      assert.equal(maxOverlap(spans(twoFile)), 2, "queue two has cap 2");
      assert.equal(maxOverlap([...spans(oneFile), ...spans(twoFile)]), 3, "the two queues did not run at the same time");
    });
  }, TEST_TIMEOUT_MS);

  test("a failed task frees its cluster cap place and later tasks run", async () => {
    await withClusterWorld("cluster_fail", async ({ client, directory, start }) => {
      const file = path.join(directory, "fail");
      const fileAfter = path.join(directory, "after");

      start("cluster1");
      await waitForWorkers(client, 1);

      const failedRuns = [];

      for (let index = 0; index < 3; index += 1) {
        const sent = await untilSent(() => client.send(FAIL_CAP, { path: file, seconds: 0 }));

        failedRuns.push(sent.run);
      }

      for (const run of failedRuns) {
        const outcome = await client.wait(run, { maxWait: Duration.seconds(60) });

        assert.equal(outcome.kind, "IG_BOOM", JSON.stringify(outcome));
      }

      const later = [];

      for (let index = 0; index < 3; index += 1) {
        later.push(await sendSlow(client, SLOW, fileAfter, 0.3));
      }

      for (const run of later) {
        await completedValue<number>(() => client.wait(run, { maxWait: Duration.seconds(60) }));
      }

      assert.equal(maxOverlap(spans(fileAfter)), 1, "the cluster cap 1 was not freed by the failed tasks");
    });
  }, TEST_TIMEOUT_MS);

  test("a task that uses its retry budget on two workers is attempted by both", async () => {
    await withClusterWorld("cluster_retry_budget", async ({ client, directory, start }) => {
      const file = path.join(directory, "retry");
      const first = start("one");

      await waitForWorkers(client, 1);

      const sent = await untilSent(() => client.send(ALWAYS_FAILS, { path: file, seconds: 0 }));

      // The workers serve one after the other: two live workers race for each retry, and one can win every race.
      await untilAttempts(client, sent.run, 2);
      first.child.kill("SIGTERM");
      await endedWithin(first.ended, 20_000, "first worker stop");
      start("one");

      const outcome = await client.wait(sent.run, { maxWait: Duration.seconds(120) });

      assert.equal(outcome.kind, "IG_BOOM", JSON.stringify(outcome));
      const attempts = await workerIds(client, sent.run);

      assert.equal(attempts.length, 10, JSON.stringify(attempts));
      assert.equal(new Set(attempts).size, 2, `the two workers did not share the attempts: ${JSON.stringify(attempts)}`);
    });
  }, TEST_TIMEOUT_MS);

  test("a task that ran when its worker was killed fails as a lost attempt", async () => {
    await withClusterWorld("cluster_kill", async ({ client, directory, start }) => {
      const file = path.join(directory, "killed");
      const first = start("lease");

      await waitForWorkers(client, 1);
      const run = await sendSlow(client, SLOW, file, 60);

      await until(() => lines(file).some((line) => line.startsWith("start:")), "the task runs");
      first.child.kill("SIGKILL");
      await endedWithin(first.ended, 10_000, "first worker kill");

      start("lease");
      const outcome = await client.wait(run, { maxWait: Duration.seconds(120) });

      assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));

      if (outcome.kind === "NOT_COMPLETED") {
        assert.equal(outcome.reason.kind, "BUILT_IN_FAILURE", JSON.stringify(outcome));
        assert.equal(outcome.reason.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(outcome));
      }
    });
  }, TEST_TIMEOUT_MS);

  test("a task that a killed worker was running completes on another worker when the loss is retried", async () => {
    await withClusterWorld("cluster_retry_kill", async ({ client, directory, start }) => {
      const file = path.join(directory, "retried");
      const first = start("lease");

      await waitForWorkers(client, 1);
      const sent = await untilSent(() => client.send(TOKEN_RETRIED, { path: file, token: "retry", seconds: 1.0 }));
      await until(() => lines(file).some((line) => line.startsWith("retry:")), "the task runs");
      const firstWorkers = await workerIds(client, sent.run);

      assert.ok(firstWorkers.length >= 1);
      first.child.kill("SIGKILL");
      await endedWithin(first.ended, 10_000, "first worker kill");

      start("lease");
      assert.deepEqual(
        await completedValue<string>(() => client.wait(sent.run, { maxWait: Duration.seconds(120) })),
        "retry",
      );
      const workers = await workerIds(client, sent.run);

      assert.ok(workers.length >= 2, JSON.stringify(workers));
      assert.notEqual(workers[workers.length - 1], firstWorkers[0], JSON.stringify(workers));
    });
  }, TEST_TIMEOUT_MS);

  test("a task claimed ahead and a task with two workers and short leases never run a body twice", async () => {
    await withClusterWorld("cluster_prefetch", async ({ client, directory, start }) => {
      const tokensFile = path.join(directory, "once");
      const tokens = [0, 1, 2, 3, 4, 5].map((n) => `once_${String(n)}`);

      start("prefetch");
      start("prefetch");
      await waitForWorkers(client, 2);

      const runs = [];

      for (const token of tokens) {
        const sent = await untilSent(() => client.send(TOKEN, { path: tokensFile, token, seconds: 1.5 }));

        runs.push([token, sent.run] as const);
      }

      for (const [token, run] of runs) {
        assert.equal(
          await completedValue<string>(() => client.wait(run, { maxWait: Duration.seconds(90) })),
          token,
        );
      }

      const seen = lines(tokensFile).map((line) => line.split(":")[0] ?? "");

      assert.deepEqual([...seen].sort(), [...tokens].sort(), `a body ran twice or not at all: ${JSON.stringify(seen)}`);
    });
  }, TEST_TIMEOUT_MS);

  test("a task claimed ahead by a killed worker is taken by a live worker and runs once", async () => {
    await withClusterWorld("cluster_claim_ahead_kill", async ({ client, directory, start }) => {
      const file = path.join(directory, "ahead");
      const first = start("prefetch");
      const firstPid = first.child.pid ?? -1;

      await waitForWorkers(client, 1);
      ignore(await untilSent(() => client.send(TOKEN, { path: file, token: "blocker", seconds: 120 })));
      await until(() => lines(file).some((line) => line.startsWith("blocker:")), "the blocker runs");
      const ahead = await untilSent(() => client.send(TOKEN, { path: file, token: "ahead", seconds: 0.2 }));

      const claimed = async (): Promise<boolean> => {
        const found = await client.attempts(ahead.run);

        return found.kind === "FOUND" && found.value.length === 1;
      };

      const deadline = Date.now() + 20_000;

      while (!(await claimed()) && Date.now() < deadline) {
        await sleep(POLL_MS);
      }

      assert.ok(await claimed(), "the first worker did not claim the second task ahead");
      const firstWorker = (await workerIds(client, ahead.run))[0];
      assert.ok(firstPid > 0);
      first.child.kill("SIGKILL");
      await endedWithin(first.ended, 10_000, "first worker kill");
      assert.ok(firstWorker !== undefined);

      start("lease");
      assert.equal(
        await completedValue<string>(() => client.wait(ahead.run, { maxWait: Duration.seconds(90) })),
        "ahead",
      );
      const workers = await workerIds(client, ahead.run);
      const aheadRuns = lines(file).filter((line) => line.startsWith("ahead:"));

      assert.equal(aheadRuns.length, 1, `the body ran twice: ${JSON.stringify(aheadRuns)}`);
      assert.notEqual(workers[workers.length - 1], firstWorker, JSON.stringify(workers));
    });
  }, TEST_TIMEOUT_MS);

  test("each execution seat gives the fencing token of the first attempt of its run", async () => {
    await withClusterWorld("cluster_fencing", async ({ client, start }) => {
      start("all");
      await waitForWorkers(client, 1);

      const tasks = [FENCE_ISOLATED, FENCE_SHARED_ASYNC, FENCE_SHARED_THREAD];

      for (const task of tasks) {
        const sent = await untilSent(() => client.send(task, 0));

        assert.equal(
          await completedValue<number>(() => client.wait(sent.run, { maxWait: Duration.seconds(60) })),
          1,
          task.name,
        );
      }
    });
  }, TEST_TIMEOUT_MS);
});
