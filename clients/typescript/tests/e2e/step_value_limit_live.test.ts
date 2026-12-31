// The value limit of the cluster (`cluster.storedValueLimit`) holds for each kind of step of a durable function: a
// queued step, an inline step and a database step. On a live worker that declares more than the default of 8 MiB, a value
// between the two is the input and the output of each step. On one that declares less, an output above the declared limit
// ends each step with `RESULT_TOO_LARGE`.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, Duration, Perennial, Retention, defineDurableFunction, h, implement, ok, RunDeadline } from "../../perennial/src/index.ts";
import { endedWithin, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const KIBIBYTE = 1_024;
const MEBIBYTE = 1_024 * KIBIBYTE;

interface LimitCase {
  /** The declared limit, as the source of the worker writes it. */
  readonly declaredLimit: string;
  /** The input of each step, and how often its output repeats it. */
  readonly inputLength: number;
  readonly times: number;
  /** What each of the three steps gives. */
  readonly end: string;
}

const CASES: Readonly<Record<string, LimitCase>> = {
  "a value above the default limit and below the declared one passes": {
    declaredLimit: `StoredValueLimit.atMostBytes(${String(64 * MEBIBYTE)})`,
    inputLength: 9 * MEBIBYTE,
    times: 1,
    end: `COMPLETED ${String(9 * MEBIBYTE)}`,
  },
  "a value above the default limit passes with the largest storable value": {
    declaredLimit: "StoredValueLimit.LARGEST_STORABLE",
    inputLength: 9 * MEBIBYTE,
    times: 1,
    end: `COMPLETED ${String(9 * MEBIBYTE)}`,
  },
  "an output above the declared limit and below the default one is refused": {
    declaredLimit: `StoredValueLimit.atMostBytes(${String(64 * KIBIBYTE)})`,
    inputLength: KIBIBYTE,
    times: 100,
    end: "NOT_COMPLETED RESULT_TOO_LARGE",
  },
};

/** The worker of a case: each of its three steps repeats its input. A child of the worker runs this program too: `serve`
 * is the child host there. */
function workerSource({ declaredLimit, inputLength, times }: LimitCase): string {
  return `
import { Definitions, Duration, Perennial, Retention, RunDeadline, StoredValueLimit, defineDatabaseStepTask, defineDurableFunction, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};

const text = { input: h.string(), output: h.string(), timeout: Duration.seconds(30) };
const repeated = (input) => ok(input.repeat(${String(times)}));
const queued = defineTask({ ...text, name: "step_limit_queued", execution: "SHARED_ASYNC", retention: Retention.days(1) });
const inline = defineTask({ ...text, name: "step_limit_inline", execution: "SHARED_ASYNC", retention: Retention.days(1) });
const database = defineDatabaseStepTask({ ...text, name: "step_limit_database" });
const flow = defineDurableFunction({ name: "step_limit_flow", version: 1, input: h.none(), output: h.array(h.string()), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)), retention: Retention.days(1), otherTargets: [queued, inline, database] });

const endText = (end) => (end.kind === "COMPLETED" ? "COMPLETED " + String(end.value.length) : end.kind + " " + String(end.reason?.code));

const definitions = Definitions({
  tasks: [
    implement(queued, async (_attempt, input) => repeated(input)),
    implement(inline, async (_attempt, input) => repeated(input)),
    implement(database, async (_tx, input) => repeated(input)),
  ],
  workflows: [
    implement(flow, async (ctx) => {
      const value = "x".repeat(${String(inputLength)});
      const ends = [await ctx.runStep(queued, value), await ctx.runInlineStep(inline, value), await ctx.runDatabaseStep(database, value)];
      return ok(ends.map(endText));
    }),
  ],
  cluster: { storedValueLimit: ${declaredLimit} },
});

const created = Perennial.create(definitions, {
  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },
  worker: {
    name: "step-limit-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) },
    workflows: { wakeUpCrashLimit: 3 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(30),
  },
});
if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`;
}

const flow = defineDurableFunction({
  name: "step_limit_flow",
  version: 1,
  input: h.none(),
  output: h.array(h.string()),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

/** What the three steps gave on a live worker of the case, in the order queued, inline, database. */
async function endsOnLiveWorker(limitCase: LimitCase): Promise<readonly string[]> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-step-limit-"));

  try {
    return await withTempDatabase("step_limit", async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker.ts");

      writeFileSync(scriptPath, workerSource(limitCase), "utf8");

      const definitions = Definitions({ workflows: [implement(flow, async () => ok([]))] });
      const app = assertOk(Perennial.create(definitions, { database: { url: databaseUrl } }));
      const worker = spawnWorker([scriptPath], databaseUrl);

      try {
        await untilLive(app, worker.stderr);

        const { run } = assertOk(await app.start(flow, null));

        return assertOk(await app.wait(run, { maxWait: Duration.seconds(60) }));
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

describe("the declared value limit of the cluster, for a queued step, an inline step and a database step", () => {
  for (const [name, limitCase] of Object.entries(CASES)) {
    test(name, async () => {
      assert.deepEqual(await endsOnLiveWorker(limitCase), [limitCase.end, limitCase.end, limitCase.end]);
    }, TEST_TIMEOUT_MS);
  }
});
