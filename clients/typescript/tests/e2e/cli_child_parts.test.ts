// The child processes of `perennial worker <module>` take their parts from the app that the module exports: they serve the
// definitions that the app was created with, the start hook of the worker config runs in each child, and the notice
// handlers that the module registered receive the events.
// Real worker process, real children, real Postgres. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from "../../perennial/src/index.ts";
import { BIN_PATH, PERENNIAL_INDEX_URL, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const POLL_MS = 100;

const TASK = defineTask({ name: "child_parts_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });

function moduleSource(directory: string): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const task = defineTask({ name: "child_parts_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `export const definitions = Definitions({ tasks: [implement(task, async (_attempt, input) => ok(input + 1))] });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "child-parts-worker",`,
    `    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(40),`,
    `    childProcessStart: { run: async () => { appendFileSync(${JSON.stringify(path.join(directory, "hook.txt"))}, "started\\n"); }, maxDuration: Duration.seconds(10) },`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    `app.ops.onNotice((event) => { appendFileSync(${JSON.stringify(path.join(directory, "notices.txt"))}, event.kind + "\\n"); });`,
    "",
  ].join("\n");
}

/** One task for each kind of seat. The module below gives each of them a body in its app. */
const SEAT_TASKS = (
  [
    ["on_an_isolated_seat", "ISOLATED"],
    ["on_an_async_seat", "SHARED_ASYNC"],
    ["on_a_thread_seat", "SHARED_THREAD"],
  ] as const
).map(([name, execution]) => defineTask({ name, input: h.none(), output: h.string(), execution, timeout: Duration.seconds(20), retention: Retention.days(1) }));

/** A module whose app serves the three seat tasks. `beside` is another value of `Definitions`, which has other bodies for
 * the first two and none for the third. Each body gives the name of its source. `exported`: the exports of the module. */
function moduleWithTwoSources(exported: readonly string[]): string {
  return [
    `import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const make = (name, execution) => defineTask({ name, input: h.none(), output: h.string(), execution, timeout: Duration.seconds(20), retention: Retention.days(1) });`,
    `const tasks = [make("on_an_isolated_seat", "ISOLATED"), make("on_an_async_seat", "SHARED_ASYNC"), make("on_a_thread_seat", "SHARED_THREAD")];`,
    `const bodies = (source, count) => Definitions({ tasks: tasks.slice(0, count).map((task) => implement(task, async () => ok(source))) });`,
    `const beside = bodies("the value beside the app", 2);`,
    `const created = Perennial.create(bodies("the app", 3), {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: {`,
    `    name: "two-sources-worker",`,
    `    isolated: { count: 1 },`,
    `    sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) },`,
    `    sharedThread: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) },`,
    `    beatInterval: Duration.seconds(1),`,
    `    selfStopAfter: Duration.seconds(40),`,
    `  },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    ...exported,
    "",
  ].join("\n");
}

/** Sends one run of `task` and gives the value that its body gave in a child of the worker. */
async function valueOfRun(client: Perennial, task: (typeof SEAT_TASKS)[number], stderr: () => string): Promise<string> {
  const sent = await client.send(task, null);

  assert.ok(sent.kind === "SENT", `${task.name}: ${sent.kind}; stderr=${stderr()}`);

  const end = await client.wait(sent.run, { maxWait: Duration.seconds(25) });

  assert.ok(end.kind === "COMPLETED", `${task.name}: ${JSON.stringify(end)}; stderr=${stderr()}`);

  return end.value;
}

async function untilTrue(condition: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    if (condition()) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`not reached within ${String(WAIT_BOUND_MS)} ms: ${what}`);
}

describe("the child processes of the worker command", () => {
  for (const [name, exported] of [
    ["the module also exports other definitions", [`export const definitions = beside;`, `export const app = created.value;`]],
    ["the module exports only its app, as default", [`export default created.value;`]],
  ] as const) {
    test(`each kind of seat runs the body that the app was created with: ${name}`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-two-sources-"));

      try {
        await withTempDatabase("two_sources", async (databaseUrl) => {
          const modulePath = path.join(directory, "worker_module.ts");

          writeFileSync(modulePath, moduleWithTwoSources(exported), "utf8");

          const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
          const created = Perennial.create(Definitions({ tasks: SEAT_TASKS.map((task) => implement(task, async () => ok("the test"))) }), { database: { url: databaseUrl } });

          assert.ok(created.kind === "OK");

          try {
            await untilLive(created.value, worker.stderr);

            for (const task of SEAT_TASKS) {
              assert.equal(await valueOfRun(created.value, task, worker.stderr), "the app", task.name);
            }
          } finally {
            worker.child.kill("SIGKILL");
            await created.value.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  }

  test("a child runs the start hook of the worker config, and the notice handlers of the module receive events", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-cli-child-parts-"));

    try {
      await withTempDatabase("child_parts", async (databaseUrl) => {
        const modulePath = path.join(directory, "worker_module.ts");
        const hookMarker = path.join(directory, "hook.txt");
        const noticeMarker = path.join(directory, "notices.txt");

        writeFileSync(modulePath, moduleSource(directory), "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl);
        const created = Perennial.create(Definitions({ tasks: [implement(TASK, async () => ok(0))] }), { database: { url: databaseUrl } });

        assert.ok(created.kind === "OK");

        try {
          await untilLive(created.value, worker.stderr);

          const sent = await created.value.send(TASK, 1);

          assert.equal(sent.kind, "SENT", worker.stderr());

          const end = await created.value.wait(sent.run, { maxWait: Duration.seconds(25) });

          assert.equal(end.kind, "COMPLETED", worker.stderr());
          assert.ok(existsSync(hookMarker), `the start hook did not run in a child; stderr=${worker.stderr()}`);
          assert.ok(readFileSync(hookMarker, "utf8").split("\n").filter((line) => line.length > 0).every((line) => line === "started"));
          await untilTrue(() => existsSync(noticeMarker) && readFileSync(noticeMarker, "utf8").length > 0, `a notice reached the handler; stderr=${worker.stderr()}`);
        } finally {
          worker.child.kill("SIGKILL");
          await created.value.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, TIMEOUT_MS);
});
