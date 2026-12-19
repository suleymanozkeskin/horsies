// Smallest reproduction of the TypeScript product findings that CMP-09 hits:
// (1) a task body that waits through an app it keeps is refused, and the attempt ends UNHANDLED_EXCEPTION, but the
//     failure detail is the bridge panic text and does not name HorsiesDefect as the Python client does;
// (2) on the async seats a workflow wake-up that starts a queued step ends SUSPENDED, so a kill that lands while the
//     step body stands at a gate loses only the attempt and leaves no WORKER_LOST wake-up on the workflow run.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  Retry,
  TestRuntime,
  defineTask,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
} from "../../../horsies/src/index.ts";

import { withTempDatabase } from "../../support/pg.ts";

const ARCHIVE = defineTask({
  name: "ts_bug_digest_archive",
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const AGGREGATE = defineTask({
  name: "ts_bug_digest_aggregate",
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

let definitions: DefinitionsType | undefined;
let databaseUrl = "";

const AGGREGATE_BODY = implement(AGGREGATE, async (attempt, value) => {
  const sent = await attempt.app.send(ARCHIVE, value);

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  if (sent.kind !== "SENT" || definitions === undefined) {
    throw new Error("the send failed or the definitions are not built");
  }

  const created = Horsies.create(definitions, { database: { url: databaseUrl } });

  assert.equal(created.kind, "OK", JSON.stringify(created));

  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created));
  }

  await created.value.wait(sent.run, { maxWait: Duration.milliseconds(1) });

  return ok({ tag: value.tag });
});

definitions = Definitions({
  tasks: [implement(ARCHIVE, async (_attempt, value) => ok({ tag: value.tag })), AGGREGATE_BODY],
  workflows: [],
});

describe("TypeScript product findings of CMP-09", () => {
  test.failing("smallest reproduction: the kept-app wait failure detail names HorsiesDefect", async () => {
    await withTempDatabase("digest_finding_detail", async (url) => {
      databaseUrl = url;
      const created = await TestRuntime.create(definitions, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const rt = created.value;

      try {
        const sent = await rt.app.send(AGGREGATE, { tag: "x" });

        assert.equal(sent.kind, "SENT", JSON.stringify(sent));

        if (sent.kind !== "SENT") {
          return;
        }

        const idle = await rt.runUntilIdle({ maxSteps: 200 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const outcome = await rt.app.wait(sent.run, { maxWait: Duration.seconds(5) });

        assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));

        if (outcome.kind === "NOT_COMPLETED") {
          const reason = outcome.reason as unknown as { readonly kind: string; readonly detail?: string };

          assert.equal(reason.kind, "SYSTEM_FAILURE", JSON.stringify(outcome));
          assert.ok(reason.detail?.includes("HorsiesDefect") === true, JSON.stringify(outcome));
        }
      } finally {
        await rt.close();
      }
    });
  }, 30_000);
});
