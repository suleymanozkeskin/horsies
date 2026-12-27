// The timers that an async body leaves, on a live worker: a timer that ends by another way than `clearTimeout(handle)` does
// not hold the attempt, a timer with the mark of `unref()` neither holds the attempt nor is cleared, a timer that a detached
// part of the body makes just after the return is cleared after the grace, and a timer that code of an ended body makes
// later still runs. On Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry, type TaskDefinition } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;

/** Below the cancel grace of 8 seconds that a timer which is still tracked holds the attempt for. */
const PROMPT_END_MS = 5_000;

/** Below the 3 seconds after which a timer is due that its attempt waits for. */
const UNMARKED_WAIT_MS = 2_900;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const WAYS = ["clearTimeout(handle)", "clearTimeout(number)", "timer.close()", "timer[Symbol.dispose]()"] as const;

const OPTIONS = { execution: "SHARED_ASYNC", timeout: Duration.seconds(40), cancelGrace: Duration.seconds(8), retry: Retry.none(), retention: Retention.days(1) } as const;
const ENDS_TIMER = defineTask({ name: "ends_its_timer", input: h.string(), output: h.string(), ...OPTIONS });
const MARKS = defineTask({ name: "marks_its_timer", input: h.string(), output: h.string(), ...OPTIONS });
const MARKED_THAT_RAN = defineTask({ name: "gives_the_marked_timers_that_ran", input: h.none(), output: h.string(), ...OPTIONS });
const ARMS = defineTask({ name: "arms_a_later_timer", input: h.none(), output: h.string(), ...OPTIONS });
const ASKS = defineTask({ name: "asks_for_the_later_timer", input: h.none(), output: h.string(), ...OPTIONS });
const DETACHED = defineTask({ name: "leaves_a_detached_part", input: h.int(), output: h.string(), ...OPTIONS, cancelGrace: Duration.seconds(1) });
const NEIGHBOUR = defineTask({ name: "neighbour", input: h.none(), output: h.string(), ...OPTIONS });
const MANY = defineTask({ name: "leaves_many_timers", input: h.int(), output: h.string(), ...OPTIONS, cancelGrace: Duration.seconds(1) });
const HOLDS = defineTask({ name: "holds_the_loop_at_the_cancel_rounds", input: h.none(), output: h.string(), ...OPTIONS });

/** The timers with the mark of `unref()` when their run could end: each is due 6 s after its body, inside the grace. */
const MARKED = ["marked while the body runs", "marked after the return", "marked at its creation after the return"] as const;

/** The timers whose mark `ref()` took away: each is due 3 s after its body, and the run waits for it. */
const UNMARKED = ["unmarked while the body runs", "unmarked after the return"] as const;

/** Below the 10,000 pieces of work that one run may hold. */
const MANY_TIMERS = 9_000;

/** The promise turns between the return of the body and the timer of its detached part. */
const TURNS_AFTER_RETURN = [2, 8, 40] as const;

const SCRIPT = [
  `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
  `const options = { execution: "SHARED_ASYNC", timeout: Duration.seconds(40), cancelGrace: Duration.seconds(8), retry: Retry.none(), retention: Retention.days(1) };`,
  `const endsTimer = defineTask({ name: "ends_its_timer", input: h.string(), output: h.string(), ...options });`,
  `const marks = defineTask({ name: "marks_its_timer", input: h.string(), output: h.string(), ...options });`,
  `const markedThatRan = defineTask({ name: "gives_the_marked_timers_that_ran", input: h.none(), output: h.string(), ...options });`,
  `const ran = [];`,
  `const arms = defineTask({ name: "arms_a_later_timer", input: h.none(), output: h.string(), ...options });`,
  `const asks = defineTask({ name: "asks_for_the_later_timer", input: h.none(), output: h.string(), ...options });`,
  `const detached = defineTask({ name: "leaves_a_detached_part", input: h.int(), output: h.string(), ...options, cancelGrace: Duration.seconds(1) });`,
  `const neighbour = defineTask({ name: "neighbour", input: h.none(), output: h.string(), ...options });`,
  `const many = defineTask({ name: "leaves_many_timers", input: h.int(), output: h.string(), ...options, cancelGrace: Duration.seconds(1) });`,
  `const holds = defineTask({ name: "holds_the_loop_at_the_cancel_rounds", input: h.none(), output: h.string(), ...options });`,
  `const sleep = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));`,
  `let manyLeft = () => undefined;`,
  `const left = new Promise((resolve) => { manyLeft = resolve; });`,
  // What a client that a body made does: an event that comes after the body ended starts a timer (a reconnect).
  `let lose = () => undefined;`,
  `const lost = new Promise((resolve) => { lose = resolve; });`,
  `let reconnected = false;`,
  `const definitions = Definitions({ tasks: [`,
  `  implement(endsTimer, async (_attempt, way) => {`,
  `    const timer = setTimeout(() => undefined, 60_000);`,
  `    switch (way) {`,
  `      case "clearTimeout(handle)": clearTimeout(timer); break;`,
  `      case "clearTimeout(number)": clearTimeout(Number(timer)); break;`,
  `      case "timer.close()": timer.close(); break;`,
  `      case "timer[Symbol.dispose]()": timer[Symbol.dispose](); break;`,
  `    }`,
  `    return ok("returned");`,
  `  }),`,
  `  implement(marks, async (_attempt, way) => {`,
  `    const due = (milliseconds) => setTimeout(() => { ran.push(way); }, milliseconds);`,
  `    const afterTheReturn = (step) => { setTimeout(step, 100); };`,
  `    switch (way) {`,
  `      case "marked while the body runs": due(6_000).unref(); break;`,
  `      case "marked after the return": { const timer = due(6_000); afterTheReturn(() => { timer.unref(); }); break; }`,
  `      case "marked at its creation after the return": afterTheReturn(() => { due(6_000).unref(); }); break;`,
  `      case "unmarked while the body runs": due(3_000).unref().ref(); break;`,
  `      case "unmarked after the return": { const timer = due(3_000).unref(); afterTheReturn(() => { timer.ref(); }); break; }`,
  `    }`,
  `    return ok("returned");`,
  `  }),`,
  `  implement(markedThatRan, async () => ok(ran.join(", "))),`,
  `  implement(arms, async () => { void lost.then(() => { setTimeout(() => { reconnected = true; }, 20); }); return ok("armed"); }),`,
  `  implement(asks, async () => { lose(); await new Promise((resolve) => setTimeout(resolve, 1_000)); return ok(reconnected ? "reconnected" : "the timer never ran"); }),`,
  `  implement(detached, async (_attempt, turns) => {`,
  `    void (async () => { for (let turn = 0; turn < turns; turn += 1) { await null; } setTimeout(() => undefined, 60_000); })();`,
  `    return ok("returned");`,
  `  }),`,
  `  implement(neighbour, async () => { await new Promise((resolve) => setTimeout(resolve, 8_000)); return ok("finished"); }),`,
  `  implement(many, async (_attempt, count) => { for (let timer = 0; timer < count; timer += 1) { setTimeout(() => undefined, 60_000); } manyLeft(); return ok("returned"); }),`,
  // The cancel rounds come 1.0, 1.1 and 1.2 s after the return: the loop takes no stop call of a round before the last one.
  `  implement(holds, async () => { await left; await sleep(900); const until = performance.now() + 700; while (performance.now() < until) { /* hold the loop */ } await sleep(3_000); return ok("finished"); }),`,
  `] });`,
  `const created = Perennial.create(definitions, {`,
  `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
  `  worker: { name: "left-timer-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) } },`,
  `});`,
  `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
  `const stopped = await created.value.serve();`,
  `process.exit(stopped.kind === "OK" ? 0 : 3);`,
  "",
].join("\n");

async function withTimerWorker(runtime: string, runtimePath: string, body: (app: Perennial) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-left-timers-"));

  try {
    await withTempDatabase(`left_timers_${runtime}`, async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker_script.ts");

      writeFileSync(scriptPath, SCRIPT, "utf8");

      const worker = spawnWorker([scriptPath], databaseUrl, {}, runtimePath);

      const created = Perennial.create(
        Definitions({ tasks: [implement(ENDS_TIMER, async () => ok("")), implement(MARKS, async () => ok("")), implement(MARKED_THAT_RAN, async () => ok("")), implement(ARMS, async () => ok("")), implement(ASKS, async () => ok("")), implement(DETACHED, async () => ok("")), implement(NEIGHBOUR, async () => ok("")), implement(MANY, async () => ok("")), implement(HOLDS, async () => ok(""))] }),
        { database: { url: databaseUrl } },
      );

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        await untilLive(created.value, worker.stderr);
        await body(created.value);
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** Runs `task` with the input `way`: the time from the send to the end of the run, in milliseconds. */
async function timeOfRun(app: Perennial, task: TaskDefinition<string, string, never>, way: string): Promise<number> {
  const sentAt = Date.now();
  const sent = await app.send(task, way);

  assert.ok(sent.kind === "SENT", JSON.stringify(sent));

  const end = await app.wait(sent.run, { maxWait: Duration.seconds(30) });

  assert.equal(end.kind, "COMPLETED", JSON.stringify(end));

  return Date.now() - sentAt;
}

describe("the timers of an async body", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`a timer that the body ended does not hold the attempt, whatever way ended it [${runtime}]`, async () => {
      await withTimerWorker(runtime, runtimePath, async (app) => {
        const slow: string[] = [];

        for (const way of WAYS) {
          const elapsed = await timeOfRun(app, ENDS_TIMER, way);

          if (elapsed >= PROMPT_END_MS) {
            slow.push(`${way}: ${String(elapsed)} ms`);
          }
        }

        assert.deepEqual(slow, []);
      });
    }, TIMEOUT_MS);

    test(`a timer with the mark of unref() does not hold the attempt, and it still runs [${runtime}]`, async () => {
      await withTimerWorker(runtime, runtimePath, async (app) => {
        const slow: string[] = [];

        for (const way of MARKED) {
          const elapsed = await timeOfRun(app, MARKS, way);

          if (elapsed >= PROMPT_END_MS) {
            slow.push(`${way}: ${String(elapsed)} ms`);
          }
        }

        assert.deepEqual(slow, []);
        // The last of the timers is due 6.1 s after its body.
        await new Promise((resolve) => setTimeout(resolve, 7_000));

        const asked = await app.send(MARKED_THAT_RAN, null);

        assert.ok(asked.kind === "SENT", JSON.stringify(asked));

        const end = await app.wait(asked.run, { maxWait: Duration.seconds(30) });

        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), MARKED.join(", "));
      });
    }, TIMEOUT_MS);

    test(`the attempt waits for a timer whose mark ref() took away [${runtime}]`, async () => {
      await withTimerWorker(runtime, runtimePath, async (app) => {
        const early: string[] = [];

        for (const way of UNMARKED) {
          const elapsed = await timeOfRun(app, MARKS, way);

          if (elapsed < UNMARKED_WAIT_MS) {
            early.push(`${way}: ${String(elapsed)} ms`);
          }
        }

        assert.deepEqual(early, []);
      });
    }, TIMEOUT_MS);

    test(`a timer that a detached part makes just after the return is cleared after the grace, and the neighbour finishes [${runtime}]`, async () => {
      await withTimerWorker(runtime, runtimePath, async (app) => {
        const neighbour = await app.send(NEIGHBOUR, null);

        assert.ok(neighbour.kind === "SENT", JSON.stringify(neighbour));

        const ends = await Promise.all(
          TURNS_AFTER_RETURN.map(async (turns) => {
            const sent = await app.send(DETACHED, turns);

            assert.ok(sent.kind === "SENT", JSON.stringify(sent));

            return (await app.wait(sent.run, { maxWait: Duration.seconds(30) })).kind;
          }),
        );

        const end = await app.wait(neighbour.run, { maxWait: Duration.seconds(40) });

        assert.deepEqual(ends, TURNS_AFTER_RETURN.map(() => "COMPLETED"));
        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), "finished");
      });
    }, TIMEOUT_MS);

    test(`every one of thousands of timers that a body left is cleared after a busy time of the loop, so its run ends before its neighbour [${runtime}]`, async () => {
      await withTimerWorker(runtime, runtimePath, async (app) => {
        const neighbour = await app.send(HOLDS, null);

        assert.ok(neighbour.kind === "SENT", JSON.stringify(neighbour));

        const sent = await app.send(MANY, MANY_TIMERS);

        assert.ok(sent.kind === "SENT", JSON.stringify(sent));

        const ended: string[] = [];

        const [end, neighbourEnd] = await Promise.all([
          app.wait(sent.run, { maxWait: Duration.seconds(40) }).finally(() => ended.push("the run that left the timers")),
          app.wait(neighbour.run, { maxWait: Duration.seconds(40) }).finally(() => ended.push("its neighbour")),
        ]);

        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), "returned");
        assert.equal(neighbourEnd.kind === "COMPLETED" ? neighbourEnd.value : JSON.stringify(neighbourEnd), "finished");
        assert.deepEqual(ended, ["the run that left the timers", "its neighbour"]);
      });
    }, TIMEOUT_MS);

    test(`a timer that code of an ended body makes later still runs [${runtime}]`, async () => {
      await withTimerWorker(runtime, runtimePath, async (app) => {
        const armed = await app.send(ARMS, null);

        assert.ok(armed.kind === "SENT", JSON.stringify(armed));
        assert.equal((await app.wait(armed.run, { maxWait: Duration.seconds(30) })).kind, "COMPLETED");

        const asked = await app.send(ASKS, null);

        assert.ok(asked.kind === "SENT", JSON.stringify(asked));

        const end = await app.wait(asked.run, { maxWait: Duration.seconds(30) });

        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), "reconnected");
      });
    }, TIMEOUT_MS);
  }
});
