// Code of one run ends the process of a shared child with `process.exit()` while the child holds other runs. Each of
// them is lost with the child: a task run ends with the code of a lost shared child, and a durable function runs again
// in an isolated child. The end of the JavaScript environment gives no run an end of its own. On Bun and on Node.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import type { RunRefOf } from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 180_000;
const END_WAIT = { maxWait: Duration.seconds(60) };
const RUNS_OF_EACH_KIND = 5;

const WHERE = h.object({ directory: h.string() });

const holds = defineTask({
  name: "process_end_holds",
  input: WHERE,
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(100),
  retention: Retention.days(1),
});

const exits = defineTask({
  name: "process_end_exits",
  input: WHERE,
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(100),
  retention: Retention.days(1),
});

const flow = defineDurableFunction({
  name: "process_end_flow",
  version: 1,
  input: WHERE,
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

/** The URL of a module of the engine, as a text of the worker's source. Pure. */
function engineModule(file: string): string {
  return JSON.stringify(pathToFileURL(path.join(TS_ROOT, "horsies/src/engine", file)).href);
}

/**
 * The worker: one shared async child with a seat for every run, and one isolated child, which runs again alone each
 * durable function that the shared child lost. The body that ends the process waits until every other
 * body runs. It then writes log records, so the end of the environment takes the time to write them, and the core has
 * the time to act on each body that lost its environment.
 */
const WORKER_SOURCE = `
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { Definitions, Duration, Horsies, Retention, defineDurableFunction, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};
import { getAddon } from ${engineModule("bridge.ts")};
import { checkChildMode, serveChildProcess } from ${engineModule("child_host.ts")};

const WHERE = h.object({ directory: h.string() });
const parts = { input: WHERE, output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(100), retention: Retention.days(1) };
const holds = defineTask({ name: "process_end_holds", ...parts });
const exits = defineTask({ name: "process_end_exits", ...parts });
const flow = defineDurableFunction({ name: "process_end_flow", version: 1, input: WHERE, output: h.string(), execution: "SHARED_ASYNC", deadline: Duration.minutes(5), retention: Retention.days(1) });

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const startsIn = (directory) => (existsSync(directory + "/starts") ? readFileSync(directory + "/starts", "utf8").length : 0);
const hold = async (directory) => {
  appendFileSync(directory + "/starts", ".");
  await pause(90_000);
};

const definitions = Definitions({
  tasks: [
    implement(holds, async (_attempt, input) => {
      await hold(input.directory);
      return ok(null);
    }),
    implement(exits, async (_attempt, input) => {
      while (startsIn(input.directory) < ${String(2 * RUNS_OF_EACH_KIND)}) {
        await pause(20);
      }
      writeFileSync(input.directory + "/process_ended", "");
      for (let count = 0; count < 5_000; count += 1) {
        getAddon().logClientWarning("horsies.app", "a record that the end of the process writes");
      }
      process.exit(9);
    }),
  ],
  workflows: [
    implement(flow, async (_ctx, input) => {
      if (!existsSync(input.directory + "/process_ended")) {
        await hold(input.directory);
      }
      return ok("ran again");
    }),
  ],
});

const childMode = checkChildMode();
if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {
  process.exit(await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions }));
}
const created = Horsies.create(definitions, {
  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },
  worker: {
    name: "process-end-worker",
    sharedAsync: { count: 1, seatsPerProcess: ${String(2 * RUNS_OF_EACH_KIND + 1)}, maxDrainTime: Duration.seconds(5) },
    isolated: { count: 1 },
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

const SENDER_DEFINITIONS = Definitions({
  tasks: [implement(holds, async () => ok(null)), implement(exits, async () => ok(null))],
  workflows: [implement(flow, async () => ok(""))],
});

async function withWorker(program: string, run: (app: Horsies, directory: string) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-process-end-"));

  try {
    await withTempDatabase("process_end", async (databaseUrl) => {
      const scriptPath = path.join(directory, "worker.ts");

      writeFileSync(scriptPath, WORKER_SOURCE, "utf8");

      const app = assertOk(Horsies.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } }));
      const worker = spawnWorker([scriptPath], databaseUrl, {}, program);

      try {
        await untilLive(app, worker.stderr);
        await run(app, directory);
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

type End =
  | { readonly kind: "COMPLETED"; readonly value: unknown }
  | { readonly kind: "NOT_COMPLETED"; readonly reason: { readonly code: string } }
  | { readonly kind: "STILL_OPEN" }
  | { readonly kind: "NOT_READ" };

/** The end of a run in one text: the value of a completed run, or the code of the reason. Pure. */
function endText(end: End): string {
  switch (end.kind) {
    case "COMPLETED":
      return `COMPLETED ${String(end.value)}`;
    case "NOT_COMPLETED":
      return end.reason.code;
    case "STILL_OPEN":
    case "NOT_READ":
      return end.kind;
  }
}

describe("a body that ends the process of its shared child", () => {
  for (const [runtime, program] of [
    ["Bun", process.execPath],
    ["Node", "node"],
  ] as const) {
    test(`loses every other task run with the child, and every durable function runs again (${runtime})`, async () => {
      await withWorker(program, async (app, directory) => {
        const input = { directory };
        const taskRuns: RunRefOf<typeof holds>[] = [];
        const flowRuns: RunRefOf<typeof flow>[] = [];

        for (let count = 0; count < RUNS_OF_EACH_KIND; count += 1) {
          taskRuns.push(assertOk(await app.send(holds, input)).run);
          flowRuns.push(assertOk(await app.start(flow, input)).run);
        }

        taskRuns.push(assertOk(await app.send(exits, input)).run);

        const taskEnds: string[] = [];
        const flowEnds: string[] = [];

        for (const run of taskRuns) {
          taskEnds.push(endText(await app.wait(run, END_WAIT)));
        }

        for (const run of flowRuns) {
          flowEnds.push(endText(await app.wait(run, END_WAIT)));
        }

        assert.deepEqual(taskEnds, taskRuns.map(() => "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"));
        assert.deepEqual(flowEnds, flowRuns.map(() => "COMPLETED ran again"));
      });
    }, TEST_TIMEOUT_MS);
  }
});
