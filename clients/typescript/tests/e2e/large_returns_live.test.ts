// A body returned, and its value takes long to encode: the run keeps its end, and the runs beside it go on. The work after a
// return belongs to Perennial. It must not count as a blocked loop, and no bound of the body may end the run.
//
// The time of the encode does not come from the speed of the machine: each row takes `ROW_TIME_MS` when a member of it is
// read.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, Duration, Perennial, Retention, defineTask, h, implement, ok } from "../../perennial/src/index.ts";
import type { TaskRunRef } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { assertKind } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 180_000;
const ROW_TIME_MS = 1;

/** At least 8 s of encode in one step: a loop that does not turn for 5 s counts as blocked. */
const ROWS_PAST_THE_BLOCK_LIMIT = 8_000;

/** At least 14 s: more than the short timeout of 1 s and the 10 s that a child has to show progress after a return. */
const ROWS_PAST_EVERY_BOUND = 14_000;

/** The seats of the shared child, and the runs that return at the same time. */
const RETURNS_AT_ONCE = 16;

/** At least 1 s for each of the runs, and 16 s for all of them: the last one passes its timeout of 1 s and the 10 s that a child
 * has to show progress, when it waits for the encode of every other run. */
const ROWS_OF_EACH = 1_000;

/** The small task is in flight for the whole encode. */
const NEIGHBOUR_RUNS_MS = 12_000;
const SMALL_LABEL = 1;

/** The rows of `ROWS_PAST_THE_BLOCK_LIMIT` then hold 32 MiB, above the default limit of a stored value (8 MiB). */
const LABEL_PAST_THE_LIMIT = 4_096;

/** The tasks, for the worker and for the program that sends. */
const TASKS_SOURCE = `
const rows = h.object({ count: h.int(), labelBytes: h.int() });
const answer = h.array(h.object({ label: h.string() }));
const day = Retention.days(1);
const shared = defineTask({ name: "lr_shared", input: rows, output: answer, execution: "SHARED_ASYNC", timeout: Duration.minutes(2), retention: day });
const thread = defineTask({ name: "lr_thread", input: rows, output: answer, execution: "SHARED_THREAD", timeout: Duration.seconds(1), retention: day });
const isolated = defineTask({ name: "lr_isolated", input: rows, output: answer, execution: "ISOLATED", timeout: Duration.seconds(1), retention: day });
const many = defineTask({ name: "lr_many", input: rows, output: answer, execution: "SHARED_ASYNC", timeout: Duration.seconds(1), retention: day });
const neighbour = defineTask({ name: "lr_neighbour", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.minutes(2), retention: day });
`;

const WORKER_SOURCE = `
import { Definitions, Duration, Perennial, Retention, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};
${TASKS_SOURCE}
const made = ({ count, labelBytes }) => {
  const label = "x".repeat(labelBytes);
  const row = {
    get label() {
      const until = performance.now() + ${String(ROW_TIME_MS)};
      while (performance.now() < until) { /* the read of a row takes its time */ }
      return label;
    },
  };
  return ok(new Array(count).fill(row));
};
export const definitions = Definitions({
  tasks: [
    implement(shared, async (_attempt, input) => made(input)),
    implement(thread, async (_attempt, input) => made(input)),
    implement(isolated, async (_attempt, input) => made(input)),
    implement(many, async (_attempt, input) => made(input)),
    implement(neighbour, async (attempt) => {
      await new Promise((resolve) => setTimeout(resolve, ${String(NEIGHBOUR_RUNS_MS)}));
      return ok(attempt.number);
    }),
  ],
});
const created = Perennial.create(definitions, {
  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },
  worker: {
    name: "large-returns",
    sharedAsync: { count: 1, seatsPerProcess: ${String(RETURNS_AT_ONCE)}, maxDrainTime: Duration.seconds(5) },
    sharedThread: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },
    isolated: { count: 1 },
  },
});
if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`;

const rows = h.object({ count: h.int(), labelBytes: h.int() });
const answer = h.array(h.object({ label: h.string() }));
const day = Retention.days(1);
const shared = defineTask({ name: "lr_shared", input: rows, output: answer, execution: "SHARED_ASYNC", timeout: Duration.minutes(2), retention: day });
const thread = defineTask({ name: "lr_thread", input: rows, output: answer, execution: "SHARED_THREAD", timeout: Duration.seconds(1), retention: day });
const isolated = defineTask({ name: "lr_isolated", input: rows, output: answer, execution: "ISOLATED", timeout: Duration.seconds(1), retention: day });
const many = defineTask({ name: "lr_many", input: rows, output: answer, execution: "SHARED_ASYNC", timeout: Duration.seconds(1), retention: day });
const neighbour = defineTask({ name: "lr_neighbour", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.minutes(2), retention: day });

/** The definitions of the program that sends: it runs no body. */
const DEFINITIONS = Definitions({
  tasks: [
    implement(shared, async () => ok([])),
    implement(thread, async () => ok([])),
    implement(isolated, async () => ok([])),
    implement(many, async () => ok([])),
    implement(neighbour, async () => ok(0)),
  ],
});

/** Runs `use` with an app on a database that a live worker of `WORKER_SOURCE` serves. */
async function withLiveWorker<T>(use: (app: Perennial) => Promise<T>): Promise<T> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-large-returns-"));

  try {
    return await withTempDatabase("large_returns", async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker.ts");

      writeFileSync(scriptPath, WORKER_SOURCE, "utf8");

      const app = assertKind(Perennial.create(DEFINITIONS, { database: { url: databaseUrl } }), "OK").value;
      const worker = spawnWorker([scriptPath], databaseUrl);

      try {
        await untilLive(app, worker.stderr);

        return await use(app);
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended, 10_000, "the worker");
        await app.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

async function untilItRuns<I, O, E>(app: Perennial, run: TaskRunRef<I, O, E>): Promise<void> {
  const until = performance.now() + 30_000;

  while (performance.now() < until) {
    const { state } = assertKind(await app.state(run), "FOUND").value;

    if (state.kind === "OPEN" && state.code === "RUNNING") {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, 50));
  }

  throw new Error("the small task did not start within 30 s");
}

async function attemptsOf<I, O, E>(app: Perennial, run: TaskRunRef<I, O, E>): Promise<number> {
  return assertKind(await app.attempts(run), "FOUND").value.length;
}

/** How a run ended whose value takes long to encode: the count of its rows, or the code of its failure. The small task in the
 * same child process completes in its first attempt, and the large run has one attempt too. */
async function endBesideTheSmallTask(labelBytes: number): Promise<number | string> {
  return withLiveWorker(async (app) => {
    const small = assertKind(await app.send(neighbour, null), "SENT").run;

    await untilItRuns(app, small);

    const large = assertKind(await app.send(shared, { count: ROWS_PAST_THE_BLOCK_LIMIT, labelBytes }), "SENT").run;
    const options = { maxWait: Duration.seconds(90) };
    const [largeEnd, smallEnd] = await Promise.all([app.wait(large, options), app.wait(small, options)]);

    assert.equal(assertKind(smallEnd, "COMPLETED").value, 1, "the small task completes in its first attempt");
    assert.equal(await attemptsOf(app, large), 1);

    return largeEnd.kind === "COMPLETED" ? largeEnd.value.length : assertKind(largeEnd, "NOT_COMPLETED").reason.code;
  });
}

describe("a return that takes long to encode", () => {
  test("completes, and so does the small task beside it", async () => {
    assert.equal(await endBesideTheSmallTask(SMALL_LABEL), ROWS_PAST_THE_BLOCK_LIMIT);
  }, TEST_TIMEOUT_MS);

  test("ends RESULT_TOO_LARGE above the value limit, and the small task beside it completes", async () => {
    assert.equal(await endBesideTheSmallTask(LABEL_PAST_THE_LIMIT), "RESULT_TOO_LARGE");
  }, TEST_TIMEOUT_MS);

  test("completes for each of the runs that return at once in one shared child", async () => {
    const ends = await withLiveWorker(async (app) => {
      const sent = await Promise.all(
        Array.from({ length: RETURNS_AT_ONCE }, () => app.send(many, { count: ROWS_OF_EACH, labelBytes: SMALL_LABEL })),
      );

      return Promise.all(
        sent.map(async (outcome) => {
          const { run } = assertKind(outcome, "SENT");
          const end = await app.wait(run, { maxWait: Duration.seconds(90) });

          return [end.kind === "COMPLETED" ? end.value.length : assertKind(end, "NOT_COMPLETED").reason.code, await attemptsOf(app, run)];
        }),
      );
    });

    assert.deepEqual(ends, Array.from({ length: RETURNS_AT_ONCE }, () => [ROWS_OF_EACH, 1]));
  }, TEST_TIMEOUT_MS);

  for (const [name, task] of [["an isolated child", isolated], ["a thread seat", thread]] as const) {
    test(`completes in ${name} when it passes every bound of the body`, async () => {
      const [rowsRead, attempts] = await withLiveWorker(async (app) => {
        const { run } = assertKind(await app.send(task, { count: ROWS_PAST_EVERY_BOUND, labelBytes: SMALL_LABEL }), "SENT");
        const end = await app.wait(run, { maxWait: Duration.seconds(90) });

        return [end.kind === "COMPLETED" ? end.value.length : assertKind(end, "NOT_COMPLETED").reason.code, await attemptsOf(app, run)];
      });

      assert.deepEqual([rowsRead, attempts], [ROWS_PAST_EVERY_BOUND, 1]);
    }, TEST_TIMEOUT_MS);
  }
});
