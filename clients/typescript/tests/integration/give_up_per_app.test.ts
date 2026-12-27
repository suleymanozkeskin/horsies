// `app.withGiveUpAfter` on a live database: the calls of the returned app have its bound, the calls of the app keep the
// bound of the app, and the two share one client.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, Queue, Retention, Retry, TestRuntime, defineTask, h, ignore, implement, ok } from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("give_up_work", { priority: 50 });

const Echo = defineTask({
  name: "give_up_echo",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const echo = implement(Echo, async (_attempt, input) => ok(input.n));

async function withRuntime(label: string, body: (runtime: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (dbUrl) => {
    const runtime = assertOk(await TestRuntime.create(Definitions({ tasks: [echo] }), { url: dbUrl }));

    try {
      await body(runtime);
    } finally {
      await runtime.close();
    }
  });
}

describe("app.withGiveUpAfter", () => {
  test("a send of the returned app has its bound and the app keeps its own", async () => {
    await withRuntime("give_up_send", async (runtime) => {
      const oneTry = runtime.app.withGiveUpAfter(Duration.seconds(0));

      runtime.loseNextReply("SEND");
      ignore(assertKind(await oneTry.send(Echo, { n: 1 }), "MAYBE_SENT"));

      runtime.loseNextReply("SEND");
      ignore(assertKind(await runtime.app.send(Echo, { n: 2 }), "SENT"));
    });
  });

  test("a part of the returned app has its bound", async () => {
    await withRuntime("give_up_queue", async (runtime) => {
      const oneTry = runtime.app.withGiveUpAfter(Duration.seconds(0));

      runtime.loseNextReply("PAUSE_QUEUE");
      ignore(assertKind(await oneTry.queues.pause(QUEUE.name, { reason: "one try" }), "MAYBE_APPLIED"));

      runtime.loseNextReply("PAUSE_QUEUE");
      const repeated = await runtime.app.queues.pause(QUEUE.name, { reason: "repeated" });

      assert.ok(!repeated.kind.startsWith("MAYBE_"), repeated.kind);
    });
  });
});
