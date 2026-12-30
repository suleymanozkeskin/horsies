// Regression test of the TypeScript difference that CMP-09 found, on a live worker: a task body that waits through an
// app that its module keeps is refused (the app was called inside a worker child process), its attempt ends
// UNHANDLED_EXCEPTION, and the detail is `PerennialDefect: WAIT: <the defect text of the core>`: the `Type: message` that
// the Python client stores for the same body (`tests/e2e/test_pt_child_calls_live.py`). The refusal exists only in a
// worker child process (the test runtime runs bodies in its own process), so the test runs a worker.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from "../../../perennial/src/index.ts";
import { BIN_PATH, endedWithin, spawnWorker, untilLive, workerModuleSource } from "../../support/cli_worker.ts";
import { withTempDatabase } from "../../support/pg.ts";

/** The text of the core's defect `AppCallInsideWorkerChildProcess` (`core/model/src/refusal/defect.rs`). */
const DEFECT_TEXT = "the app was called inside a worker child process; a body uses its attempt or its context";

const TASK_OPTIONS = { execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) } as const;
const ARCHIVE = defineTask({ name: "ts_bug_digest_archive", input: h.int(), output: h.int(), ...TASK_OPTIONS });
const AGGREGATE = defineTask({ name: "ts_bug_digest_aggregate", input: h.int(), output: h.int(), ...TASK_OPTIONS });

const SENDER = Definitions({ tasks: [ARCHIVE, AGGREGATE].map((task) => implement(task, async () => ok(0))) });

/** The worker module: `aggregate` sends `archive`, then waits for it through the app that the module keeps. */
const TASKS_SOURCE = `
const options = { execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) };
const archive = defineTask({ name: "ts_bug_digest_archive", input: h.int(), output: h.int(), ...options });
const aggregate = defineTask({ name: "ts_bug_digest_aggregate", input: h.int(), output: h.int(), ...options });
let kept;
const implementations = [
  implement(archive, async (_attempt, input) => ok(input)),
  implement(aggregate, async (attempt, input) => {
    const sent = await attempt.app.send(archive, input);
    if (sent.kind !== "SENT") { throw new Error(JSON.stringify(sent)); }
    await kept.wait(sent.run, { maxWait: Duration.milliseconds(1) });
    return ok(input);
  }),
];
`;

const KEPT_APP_SOURCE = `
kept = created.value;
`;

describe("a kept app called in a task body", () => {
  test("ends the attempt UNHANDLED_EXCEPTION with the PerennialDefect text of Python", async () => {
    const directory = mkdtempSync(path.join(tmpdir(), "perennial-kept-app-"));

    try {
      await withTempDatabase("digest_finding_detail", async (url) => {
        const modulePath = path.join(directory, "worker_module.ts");

        writeFileSync(modulePath, `${workerModuleSource(TASKS_SOURCE)}${KEPT_APP_SOURCE}`, "utf8");

        const worker = spawnWorker([BIN_PATH, "worker", modulePath], url);
        const created = Perennial.create(SENDER, { database: { url } });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          return;
        }

        const client = created.value;

        try {
          await untilLive(client, worker.stderr);
          const sent = await client.send(AGGREGATE, 1);

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind !== "SENT") {
            return;
          }

          const outcome = await client.wait(sent.run, { maxWait: Duration.seconds(30) });

          assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));

          if (outcome.kind === "NOT_COMPLETED") {
            const reason = outcome.reason as unknown as { readonly kind: string; readonly code: string; readonly detail?: string };

            assert.equal(reason.kind, "BUILT_IN_FAILURE", JSON.stringify(outcome));
            assert.equal(reason.code, "UNHANDLED_EXCEPTION", JSON.stringify(outcome));
            assert.equal(reason.detail, `PerennialDefect: WAIT: ${DEFECT_TEXT}`, JSON.stringify(outcome));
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
  }, 120_000);
});
