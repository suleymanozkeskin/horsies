// `app.withGiveUpAfter` on a live database: a lost reply is repeated inside the bound of the app, and not at all with a
// bound of zero.

import { describe, test } from "node:test";

import { Definitions, Duration, Queue, Retention, Retry, TestRuntime, defineTask, h, ok } from "../../horsies/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("give_up_work", { priority: 50 });

const echo = defineTask({
  name: "give_up_echo",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
}).implement(async (_attempt, input) => ok(input.n));

describe("app.withGiveUpAfter", () => {
  test("a call of the returned app has its own bound", async () => {
    await withTempDatabase("give_up_per_app", async (dbUrl) => {
      const runtime = assertOk(await TestRuntime.create(Definitions({ tasks: [echo] }), { url: dbUrl }));

      try {
        runtime.loseNextReply("SEND");
        assertKind(await runtime.app.send(echo, { n: 1 }), "SENT");

        runtime.loseNextReply("SEND");
        assertKind(await runtime.app.withGiveUpAfter(Duration.seconds(0)).send(echo, { n: 2 }), "MAYBE_SENT");
      } finally {
        await runtime.close();
      }
    });
  });
});
