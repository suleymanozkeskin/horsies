// Regression test of the TypeScript defect that MOD-02 and MIX-01 to -03 found: the client marks the task run that holds
// the host event loop, so a shared async task that blocks the loop ends TASK_BLOCKED_EVENT_LOOP. The blocker blocks
// after an await, so the worker runs on Node, which announces each continuation (Bun does not:
// perennial/src/engine/loop_marks.ts), in each of its two modes (perennial/src/engine/continuation_hooks.ts). A body that
// blocks before its first await is named on Bun too: the client holds the run for the synchronous part of each body call.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from "../../../perennial/src/index.ts";
import { BIN_PATH, endedWithin, spawnWorker, untilLive, workerModuleSource } from "../../support/cli_worker.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersM from "./helpers_m.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { program } from "./programs/claims.ts";

const LOCATOR = "mix_claims:shared_async";

/** The flags of Node for each way to keep the async context. A worker starts its child processes with its own flags. */
const CONTEXT_IN_V8: readonly string[] = [];
const CONTEXT_ON_ASYNC_RESOURCES: readonly string[] = ["--no-async-context-frame"];

describe("a blocked shared event loop names its culprit", () => {
  const namesTheBlocker = (interpreterOptions: readonly string[]) => async (): Promise<void> => {
    await harness.withScenario("ts_bug_blocked_loop", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start(LOCATOR, { name: "w1", runtime: "NODE", interpreterOptions });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const culprit = await mix.sendTask(app, prog.blocker, { claimId: "ts-bug", seconds: 30 });

        await mix.waitBodyStarts(url, "block", "ts-bug", 1);
        const end = await helpersH.waitForEnd(app, culprit, { bound: mix.LOOP_BLOCK_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { claimId: "ts-bug" } }, JSON.stringify(end));
        const attempts = await invariants.attempts(app, culprit);

        assert.equal(attempts.length, 2, JSON.stringify(attempts));
        const first = helpersM.endedAttempt(attempts, 0, "blocker");

        assert.equal(first.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(first));

        if (first.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
          assert.equal(first.end.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(first));
        }
      });
    });
  };

  test("a shared async task that blocks the event loop after an await ends with TASK_BLOCKED_EVENT_LOOP (Node worker)", namesTheBlocker(CONTEXT_IN_V8), 120_000);
  test("the same with --no-async-context-frame (Node worker)", namesTheBlocker(CONTEXT_ON_ASYNC_RESOURCES), 120_000);
});

/** A body that blocks the loop in the synchronous part of its call (no await before the block). */
const SYNC_BLOCKER_SOURCE = `
const blocker = defineTask({
  name: "ts_bug_sync_blocker",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
  retention: Retention.days(1),
});
const implementations = [
  implement(blocker, async (_attempt, seconds) => {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, seconds * 1000);
    return ok(seconds);
  }),
];
`;

const SYNC_BLOCKER = defineTask({
  name: "ts_bug_sync_blocker",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
  retention: Retention.days(1),
});

describe("a blocked shared event loop names its culprit on the runtime of the tests", () => {
  test("a body that blocks the loop before its first await ends with TASK_BLOCKED_EVENT_LOOP", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-sync-blocker-"));

    try {
      await withTempDatabase("ts_bug_sync_blocker", async (url) => {
        const modulePath = path.join(directory, "worker_module.ts");

        writeFileSync(modulePath, workerModuleSource(SYNC_BLOCKER_SOURCE), "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", modulePath], url);

        const created = Perennial.create(Definitions({ tasks: [implement(SYNC_BLOCKER, async () => ok(0))] }), {
          database: { url },
        });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        const client = created.value;

        try {
          await untilLive(client, worker.stderr);
          const sent = await client.send(SYNC_BLOCKER, 30);

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind !== "SENT") {
            return;
          }

          const end = await client.wait(sent.run, { maxWait: mix.LOOP_BLOCK_BOUND });

          assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));

          if (end.kind === "NOT_COMPLETED") {
            const reason = end.reason as unknown as { readonly kind: string; readonly code: string };

            assert.equal(reason.kind, "BUILT_IN_FAILURE", JSON.stringify(end));
            assert.equal(reason.code, "TASK_BLOCKED_EVENT_LOOP", JSON.stringify(end));
          }
        } finally {
          worker.child.kill("SIGTERM");
          await endedWithin(worker.ended);
          await client.close();
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, 180_000);
});
