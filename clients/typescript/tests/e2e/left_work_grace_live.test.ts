// Timers that an async body creates on a live TypeScript worker: timers that the body awaits beyond the core run-work
// bound, setTimeout and setImmediate that end within the grace, a timer that starts more work inside the grace, a timer
// or an interval that stays alive after the grace and is cleared, a timer that outlives the deadline of the body, and
// timers that the body clears. Each case runs on a shared async seat and in an isolated child.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type SendOutcome,
  type TaskDefinition,
} from "../../horsies/src/index.ts";
import { getAddon, unwrapSync } from "../../horsies/src/engine/bridge.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TEST_TIMEOUT_MS = 120_000;
const AFTER_END_WAIT_MS = 3_500;
const RUN_WORK_BOUND = unwrapSync("hostWorkBound", () => getAddon().hostWorkBound());

const LEFT_INPUT = h.object({ path: h.string(), label: h.string() });

type LeftInput = h.infer<typeof LEFT_INPUT>;

type LeftKind = "shared" | "isolated";

type LeftCase =
  | "ends_within_grace"
  | "starts_more_in_grace"
  | "alive_after_grace"
  | "interval_after_grace"
  | "cleared_timers"
  | "starts_itself_again"
  | "past_the_deadline"
  | "awaits_many_timers";

const TIMEOUTS: Record<LeftCase, { readonly timeout: number; readonly grace: number }> = {
  ends_within_grace: { timeout: 10, grace: 2 },
  starts_more_in_grace: { timeout: 10, grace: 3 },
  alive_after_grace: { timeout: 10, grace: 1 },
  interval_after_grace: { timeout: 10, grace: 1 },
  cleared_timers: { timeout: 10, grace: 3 },
  starts_itself_again: { timeout: 10, grace: 3 },
  past_the_deadline: { timeout: 1, grace: 3 },
  awaits_many_timers: { timeout: 60, grace: 1 },
};

function leftTask(
  kind: LeftKind,
  caseName: LeftCase,
  timeout: number,
  grace: number,
): TaskDefinition<LeftInput, string, never> {
  return defineTask({
    name: `ts_left_${caseName}_${kind}`,
    input: LEFT_INPUT,
    output: h.string(),
    execution: kind === "shared" ? "SHARED_ASYNC" : "ISOLATED",
    timeout: Duration.seconds(timeout),
    cancelGrace: Duration.seconds(grace),
    retry: Retry.none(),
    retention: Retention.days(7),
  });
}

const TASKS: Record<LeftKind, Record<LeftCase, TaskDefinition<LeftInput, string, never>>> = {
  shared: {
    ends_within_grace: leftTask("shared", "ends_within_grace", TIMEOUTS.ends_within_grace.timeout, TIMEOUTS.ends_within_grace.grace),
    starts_more_in_grace: leftTask("shared", "starts_more_in_grace", TIMEOUTS.starts_more_in_grace.timeout, TIMEOUTS.starts_more_in_grace.grace),
    alive_after_grace: leftTask("shared", "alive_after_grace", TIMEOUTS.alive_after_grace.timeout, TIMEOUTS.alive_after_grace.grace),
    interval_after_grace: leftTask("shared", "interval_after_grace", TIMEOUTS.interval_after_grace.timeout, TIMEOUTS.interval_after_grace.grace),
    cleared_timers: leftTask("shared", "cleared_timers", TIMEOUTS.cleared_timers.timeout, TIMEOUTS.cleared_timers.grace),
    starts_itself_again: leftTask("shared", "starts_itself_again", TIMEOUTS.starts_itself_again.timeout, TIMEOUTS.starts_itself_again.grace),
    past_the_deadline: leftTask("shared", "past_the_deadline", TIMEOUTS.past_the_deadline.timeout, TIMEOUTS.past_the_deadline.grace),
    awaits_many_timers: leftTask("shared", "awaits_many_timers", TIMEOUTS.awaits_many_timers.timeout, TIMEOUTS.awaits_many_timers.grace),
  },
  isolated: {
    ends_within_grace: leftTask("isolated", "ends_within_grace", TIMEOUTS.ends_within_grace.timeout, TIMEOUTS.ends_within_grace.grace),
    starts_more_in_grace: leftTask("isolated", "starts_more_in_grace", TIMEOUTS.starts_more_in_grace.timeout, TIMEOUTS.starts_more_in_grace.grace),
    alive_after_grace: leftTask("isolated", "alive_after_grace", TIMEOUTS.alive_after_grace.timeout, TIMEOUTS.alive_after_grace.grace),
    interval_after_grace: leftTask("isolated", "interval_after_grace", TIMEOUTS.interval_after_grace.timeout, TIMEOUTS.interval_after_grace.grace),
    cleared_timers: leftTask("isolated", "cleared_timers", TIMEOUTS.cleared_timers.timeout, TIMEOUTS.cleared_timers.grace),
    starts_itself_again: leftTask("isolated", "starts_itself_again", TIMEOUTS.starts_itself_again.timeout, TIMEOUTS.starts_itself_again.grace),
    past_the_deadline: leftTask("isolated", "past_the_deadline", TIMEOUTS.past_the_deadline.timeout, TIMEOUTS.past_the_deadline.grace),
    awaits_many_timers: leftTask("isolated", "awaits_many_timers", TIMEOUTS.awaits_many_timers.timeout, TIMEOUTS.awaits_many_timers.grace),
  },
};

const ALL_TASKS: readonly TaskDefinition<LeftInput, string, never>[] = [
  TASKS.shared.ends_within_grace,
  TASKS.shared.starts_more_in_grace,
  TASKS.shared.alive_after_grace,
  TASKS.shared.interval_after_grace,
  TASKS.shared.cleared_timers,
  TASKS.shared.starts_itself_again,
  TASKS.shared.past_the_deadline,
  TASKS.shared.awaits_many_timers,
  TASKS.isolated.ends_within_grace,
  TASKS.isolated.starts_more_in_grace,
  TASKS.isolated.alive_after_grace,
  TASKS.isolated.interval_after_grace,
  TASKS.isolated.cleared_timers,
  TASKS.isolated.starts_itself_again,
  TASKS.isolated.past_the_deadline,
  TASKS.isolated.awaits_many_timers,
];

const SENDER_DEFS = Definitions({
  tasks: ALL_TASKS.map((task) => implement(task, async (_attempt, input) => ok(input.label))),
});

function workerSource(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));`,
    `const append = (file, line) => appendFileSync(file, line + "\\n");`,
    `const seconds = () => (Date.now() / 1000).toFixed(6);`,
    `const leftInput = h.object({ path: h.string(), label: h.string() });`,
    `const cases = {`,
    `  ends_within_grace: {`,
    `    timeout: 10, grace: 2,`,
    `    body: async (input) => {`,
    `      setImmediate(() => append(input.path, input.label + ":immediate_done"));`,
    `      setTimeout(() => append(input.path, input.label + ":left_done"), 800);`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  starts_more_in_grace: {`,
    `    timeout: 10, grace: 3,`,
    `    body: async (input) => {`,
    `      setTimeout(() => {`,
    `        setTimeout(() => append(input.path, input.label + ":inner_done"), 500);`,
    `        append(input.path, input.label + ":outer_done");`,
    `      }, 500);`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  alive_after_grace: {`,
    `    timeout: 10, grace: 1,`,
    `    body: async (input) => {`,
    `      append(input.path, input.label + ":returned:" + seconds());`,
    `      setTimeout(() => append(input.path, input.label + ":ran_on"), 2500);`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  interval_after_grace: {`,
    `    timeout: 10, grace: 1,`,
    `    body: async (input) => {`,
    `      append(input.path, input.label + ":returned:" + seconds());`,
    `      setInterval(() => append(input.path, input.label + ":still"), 300);`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  cleared_timers: {`,
    `    timeout: 10, grace: 3,`,
    `    body: async (input) => {`,
    `      clearTimeout(setTimeout(() => append(input.path, input.label + ":timeout_ran"), 600));`,
    `      clearInterval(setInterval(() => append(input.path, input.label + ":interval_ran"), 300));`,
    `      clearImmediate(setImmediate(() => append(input.path, input.label + ":immediate_ran")));`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  starts_itself_again: {`,
    `    timeout: 10, grace: 3,`,
    `    body: async (input) => {`,
    `      let runs = 0;`,
    `      const timer = setTimeout(() => {`,
    `        runs += 1;`,
    `        append(input.path, input.label + ":run_" + runs);`,
    `        if (runs < 3) { timer.refresh(); }`,
    `      }, 400);`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  past_the_deadline: {`,
    `    timeout: 1, grace: 3,`,
    `    body: async (input) => {`,
    `      setTimeout(() => append(input.path, input.label + ":left_done"), 1600);`,
    `      await sleep(200);`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `  awaits_many_timers: {`,
    `    timeout: 60, grace: 1,`,
    `    body: async (input) => {`,
    `      const bound = Number(process.env.HORSIES_E2E_RUN_WORK_BOUND ?? "0");`,
    `      const total = bound + 1;`,
    `      const waits = [];`,
    `      for (let index = 0; index < total; index += 1) {`,
    `        waits.push(new Promise((resolve) => setTimeout(resolve, 0)));`,
    `      }`,
    `      await Promise.all(waits);`,
    `      append(input.path, input.label + ":many_done");`,
    `      return ok("returned");`,
    `    },`,
    `  },`,
    `};`,
    `const tasks = [];`,
    `for (const kind of ["shared", "isolated"]) {`,
    `  for (const [name, spec] of Object.entries(cases)) {`,
    `    const task = defineTask({`,
    `      name: "ts_left_" + name + "_" + kind,`,
    `      input: leftInput,`,
    `      output: h.string(),`,
    `      execution: kind === "shared" ? "SHARED_ASYNC" : "ISOLATED",`,
    `      timeout: Duration.seconds(spec.timeout),`,
    `      cancelGrace: Duration.seconds(spec.grace),`,
    `      retry: Retry.none(),`,
    `      retention: Retention.days(7),`,
    `    });`,
    `    tasks.push(implement(task, async (_attempt, input) => spec.body(input)));`,
    `  }`,
    `}`,
    `const definitions = Definitions({ tasks });`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "ts-left-work-worker",`,
    `    isolated: { count: 1 },`,
    `    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(10),`,
    `    shutdownWaitLimit: Duration.seconds(10),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

function sleep(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

function lines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

function eventsOf(fileLines: readonly string[]): string[] {
  return fileLines.map((line) => {
    const event = line.split(":")[1];

    assert.notEqual(event, undefined, `a left-work line has no event: ${line}`);

    return event ?? "";
  });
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

interface LeftRun {
  readonly atEnd: string[];
  readonly later: string[];
  readonly startedAtSeconds: number;
  readonly endedAtSeconds: number;
}

async function runLeftCase(
  kind: LeftKind,
  caseName: LeftCase,
  label: string,
  waitSeconds = 30,
): Promise<LeftRun> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-ts-left-work-"));

  try {
    return await withTempDatabase(`left_${kind}_${caseName}`, async (databaseUrl) => {
      const scriptPath = path.join(directory, "left_worker.ts");
      const filePath = path.join(directory, "left");

      writeFileSync(scriptPath, workerSource(), "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, { HORSIES_E2E_RUN_WORK_BOUND: String(RUN_WORK_BOUND) });
      const created = Horsies.create(SENDER_DEFS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return { atEnd: [], later: [], startedAtSeconds: 0, endedAtSeconds: 0 };
      }

      try {
        await untilLive(created.value, worker.stderr);

        const startedAtSeconds = Date.now() / 1000;
        const run = await untilSent(() => created.value.send(TASKS[kind][caseName], { path: filePath, label }));
        const ended = await created.value.wait(run, { maxWait: Duration.seconds(waitSeconds) });
        const endedAtSeconds = Date.now() / 1000;
        const atEnd = lines(filePath);

        await sleep(AFTER_END_WAIT_MS);

        const later = lines(filePath);

        assert.equal(
          ended.kind,
          "COMPLETED",
          `the left-work run did not complete: ${JSON.stringify(ended)}; atEnd=${JSON.stringify(atEnd)}; later=${JSON.stringify(later)}`,
        );

        if (ended.kind === "COMPLETED") {
          assert.equal(ended.value, "returned", JSON.stringify(ended));
        }

        return { atEnd, later, startedAtSeconds, endedAtSeconds };
      } catch (cause) {
        console.log("LEFT WORKER STDERR", worker.stderr().slice(-3000));
        throw cause;
      } finally {
        if (worker.child.exitCode === null && worker.child.signalCode === null) {
          worker.child.kill("SIGKILL");
          await endedWithin(worker.ended, 10_000, "left-work worker kill").catch(() => undefined);
        }

        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

const KINDS: readonly LeftKind[] = ["shared", "isolated"];

describe("work left by an async body on a live worker", () => {
  for (const kind of KINDS) {
    test(`work that ends within the grace runs to its end before the run ends [${kind}]`, async () => {
      const { atEnd } = await runLeftCase(kind, "ends_within_grace", "a");

      assert.deepEqual(
        eventsOf(atEnd).sort(),
        ["immediate_done", "left_done"],
        `the run ended before its left work: ${JSON.stringify(atEnd)}`,
      );
    }, TEST_TIMEOUT_MS);

    test(`work that starts more work during the grace is waited for [${kind}]`, async () => {
      const { atEnd } = await runLeftCase(kind, "starts_more_in_grace", "b");
      const events = eventsOf(atEnd).sort();

      assert.deepEqual(events, ["inner_done", "outer_done"], `left work was not waited for: ${JSON.stringify(atEnd)}`);
    }, TEST_TIMEOUT_MS);

    test(`work alive after the grace is cancelled before the run ends and does not run on [${kind}]`, async () => {
      const { atEnd, later, endedAtSeconds } = await runLeftCase(kind, "alive_after_grace", "c");
      const events = eventsOf(atEnd);
      const returned = atEnd.find((line) => line.includes(":returned:"));

      assert.notEqual(returned, undefined, `no returned timestamp: ${JSON.stringify(atEnd)}`);
      assert.deepEqual(events, ["returned"], `the run ended with unexpected lines: ${JSON.stringify(atEnd)}`);

      if (returned !== undefined) {
        const returnedAtSeconds = Number(returned.split(":")[2]);
        const delta = endedAtSeconds - returnedAtSeconds;

        assert.ok(
          delta >= 1.0 && delta <= 2.5,
          `the run ended ${delta.toFixed(2)}s after the return, not after the 1s grace within one round`,
        );
      }

      assert.deepEqual(later, atEnd, `the left work ran on after the run ended: ${JSON.stringify(later)}`);
    }, TEST_TIMEOUT_MS);

    test(`an interval alive after the grace is cleared and writes no more [${kind}]`, async () => {
      const { atEnd, later, endedAtSeconds } = await runLeftCase(kind, "interval_after_grace", "d");
      const events = eventsOf(atEnd);
      const returned = atEnd.find((line) => line.includes(":returned:"));

      assert.notEqual(returned, undefined, `no returned timestamp: ${JSON.stringify(atEnd)}`);
      assert.equal(events[0], "returned", `unexpected first line: ${JSON.stringify(atEnd)}`);
      assert.ok(
        events.slice(1).every((event) => event === "still") && events.length - 1 >= 2,
        `the interval did not tick during the grace: ${JSON.stringify(atEnd)}`,
      );

      if (returned !== undefined) {
        const returnedAtSeconds = Number(returned.split(":")[2]);
        const delta = endedAtSeconds - returnedAtSeconds;

        assert.ok(
          delta >= 1.0 && delta <= 2.5,
          `the run ended ${delta.toFixed(2)}s after the return, not after the 1s grace within one round`,
        );
      }

      assert.deepEqual(later, atEnd, `the interval ran on after the run ended: ${JSON.stringify(later)}`);
    }, TEST_TIMEOUT_MS);

    test(`a timer cleared in the body ends before the run ends and does not run [${kind}]`, async () => {
      const { atEnd, later, startedAtSeconds, endedAtSeconds } = await runLeftCase(kind, "cleared_timers", "f");

      assert.deepEqual(atEnd, [], `a timer of the body did not end: ${JSON.stringify(atEnd)}`);
      assert.deepEqual(later, [], `a cleared timer ran after the run ended: ${JSON.stringify(later)}`);
      assert.ok(
        endedAtSeconds - startedAtSeconds < 2.0,
        `the run waited ${(endedAtSeconds - startedAtSeconds).toFixed(2)}s after its cleared timers`,
      );
    }, TEST_TIMEOUT_MS);

    test(`a timer that its own callback starts again is waited for until its last run [${kind}]`, async () => {
      const { atEnd, later } = await runLeftCase(kind, "starts_itself_again", "g");

      assert.deepEqual(eventsOf(atEnd), ["run_1", "run_2", "run_3"], `the run ended before the last run of its timer: ${JSON.stringify(later)}`);
      assert.deepEqual(later, atEnd);
    }, TEST_TIMEOUT_MS);

    test(`a deadline that passes while left work runs keeps the result that the body returned [${kind}]`, async () => {
      const { later } = await runLeftCase(kind, "past_the_deadline", "e");
      const events = eventsOf(later);

      assert.ok(
        (events.length === 0) || (events.length === 1 && events[0] === "left_done"),
        `later lines=${JSON.stringify(later)}`,
      );
    }, TEST_TIMEOUT_MS);

    test(`a body that awaits more timers than the core run work bound completes [${kind}]`, async () => {
      const { atEnd, later } = await runLeftCase(kind, "awaits_many_timers", "g", 90);

      assert.deepEqual(
        eventsOf(atEnd),
        ["many_done"],
        `the body did not complete after ${String(RUN_WORK_BOUND + 1)} awaited timers: ${JSON.stringify(atEnd)}`,
      );
      assert.deepEqual(later, atEnd, `later lines=${JSON.stringify(later)}`);
    }, TEST_TIMEOUT_MS);
  }
});
