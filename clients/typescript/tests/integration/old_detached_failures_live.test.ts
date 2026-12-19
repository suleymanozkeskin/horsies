// A promise that rejects with nobody to handle it, and an error that is thrown from a timer, while an attempt runs on a
// real worker process: the run of the attempt ends as its body returned, and the worker serves the next run. 0.9.0 ends
// the child process (exit 1) and the run as ATTEMPT_CRASHED_ITS_CHILD_PROCESS, so each case is a `test.failing`: bun fails it
// when it starts to pass. Needs the addon and the test database.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Horsies, implement, ok, Retention } from "../../horsies/src/index.ts";
import { spawnWorker, untilLive, workerScriptSource } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;

/** The worker runs on Node: Bun does not end a process for a failure that nobody handles. */
const NODE_RUNTIME = "node";

const TASKS_SOURCE = `
const make = (name) => defineTask({ name, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(20), retention: Retention.days(1) });
const detachedRejection = make("detached_rejection");
const detachedThrow = make("detached_throw");
const echo = make("detached_echo");
const pause = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
const implementations = [
  implement(detachedRejection, async (_attempt, input) => { void Promise.reject(new Error("detached rejection")); await pause(100); return ok(input); }),
  implement(detachedThrow, async (_attempt, input) => { setTimeout(() => { throw new Error("detached throw"); }, 10); await pause(100); return ok(input); }),
  implement(echo, async (_attempt, input) => ok(input + 1)),
];
`;

const make = (name: string) =>
  defineTask({ name, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), timeout: Duration.seconds(20), retention: Retention.days(1) });

const DETACHED_REJECTION = make("detached_rejection");
const DETACHED_THROW = make("detached_throw");
const ECHO = make("detached_echo");

const SENDER_DEFINITIONS = Definitions({
  tasks: [
    implement(DETACHED_REJECTION, async () => ok(0)),
    implement(DETACHED_THROW, async () => ok(0)),
    implement(ECHO, async () => ok(0)),
  ],
});

async function sentAndDone(client: Horsies, task: typeof ECHO, input: number): Promise<unknown> {
  const sent = await client.send(task, input);

  assert.equal(sent.kind, "SENT");

  if (sent.kind !== "SENT") {
    return undefined;
  }

  const done = await client.wait(sent.run, { maxWait: Duration.seconds(25) });

  return done.kind === "COMPLETED" ? done.value : done;
}

describe("a failure that nobody handles while an attempt runs", () => {
  for (const [label, task, expected] of [
    ["a promise that rejects with nobody to handle it", DETACHED_REJECTION, 5],
    ["an error thrown from a timer", DETACHED_THROW, 5],
  ] as const) {
    test(`${label}: the run ends as the body returned, and the worker serves the next run`, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "horsies-detached-"));

      try {
        await withTempDatabase("detached", async (databaseUrl) => {
          const scriptPath = path.join(directory, "worker_script.ts");

          writeFileSync(scriptPath, workerScriptSource(TASKS_SOURCE), "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl, {}, NODE_RUNTIME);
          const client = Horsies.create(SENDER_DEFINITIONS, { database: { url: databaseUrl } });

          assert.ok(client.kind === "OK");

          try {
            await untilLive(client.value, worker.stderr);
            assert.equal(await sentAndDone(client.value, task, 5), expected, worker.stderr());
            assert.equal(await sentAndDone(client.value, ECHO, 1), 2, worker.stderr());
          } finally {
            worker.child.kill("SIGKILL");
            await client.value.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TEST_TIMEOUT_MS);
  }
});
