// `app.waitReply` for a signal whose receiving run is not in the database: the answer is the reason of an absent run.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, RunDeadline, TestRuntime, defineDurableFunction, defineSignal, h, implement, ok } from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const question = defineSignal({ name: "roar_question", payload: h.object({ value: h.int() }), reply: h.string(), bufferLimit: 1 });

const receiver = defineDurableFunction({
  name: "roar_receiver",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  signals: [question],
});

const DEFINITIONS = Definitions({ workflows: [implement(receiver, async (_ctx, input) => ok(input.n))] });
const READ_ONCE = { maxWait: Duration.seconds(0) } as const;

async function onRuntime(prefix: string, body: (rt: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase(prefix, async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await body(rt);
    } finally {
      await rt.close();
    }
  });
}

describe("the wait for the reply of an absent run", () => {
  test("a run of another database is not found, and may still commit while its id range is open", async () => {
    await onRuntime("roar_a", async (rt) => {
      await onRuntime("roar_b", async (other) => {
        const started = assertKind(await rt.app.start(receiver, { n: 1 }), "STARTED");
        const signaled = assertKind(await rt.app.signal(started.run, question, { value: 1 }), "SIGNALED");

        assert.equal((await rt.app.waitReply(signaled.sent, READ_ONCE)).kind, "STILL_OPEN");

        const absent = assertKind(await other.app.waitReply(signaled.sent, READ_ONCE), "NOT_READ");

        assert.equal(absent.reason.kind, "RUN_NOT_FOUND_MAY_STILL_COMMIT", JSON.stringify(absent));
        assert.equal(absent.reason.subject.call, "WAIT_REPLY");
      });
    });
  });
});
