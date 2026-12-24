// `app.step` of a signal wait node of a graph: it is read with the signal that it waits for.
// Needs Postgres (HORSIES_TEST_DATABASE_URL) and the addon (HORSIES_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  Retention,
  Retry,
  TestRuntime,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from "horsies";

import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const Payment = defineSignal({ name: "wait_read_payment", payload: h.object({ cents: h.int() }), bufferLimit: 4 });
const Refund = defineSignal({ name: "wait_read_refund", payload: h.object({ cents: h.int() }), bufferLimit: 4 });

const Close = defineTask({
  name: "wait_read_close",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const Order = defineGraph({
  name: "wait_read_order",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.days(1),
  retention: Retention.days(1),
  signals: [Payment, Refund],
});

const DEFINITIONS = Definitions({
  tasks: [implement(Close, async (_attempt, order) => ok(order))],
  workflows: [
    implement(Order, {
      checkInputs: [1],
      build(g, order) {
        const payment = g.signalWait("payment", Payment, { until: Duration.hours(1) });
        const refund = g.signalWait("refund", Refund, { until: Duration.hours(1) });
        const closed = g.task("closed", Close, order, { waitsFor: AllOf([payment.ended(), refund.ended()]) });

        return g.end({ output: closed, completesWhen: AllOf([closed]) });
      },
    }),
  ],
});

describe("a signal wait node", () => {
  test("gives its payload or its time-out to a read with its signal", async () => {
    await withTempDatabase("signal_wait_reads", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      const runIdle = async (): Promise<void> => {
        assertDone(await rt.runUntilIdle({ maxItems: 200 }));
      };

      try {
        const { run } = assertOk(await rt.app.start(Order, 1));

        await runIdle();

        const waiting = assertOk(await rt.app.step(run, "payment", Payment));

        assert.equal(waiting.outcome, undefined);

        assertDone(await rt.app.signal(run, Payment, { cents: 458 }));
        await runIdle();
        assertDone(await rt.clock.advance(Duration.hours(2)));
        await runIdle();

        const taken = assertOk(await rt.app.step(run, "payment", Payment));

        assert.ok(taken.outcome?.kind === "COMPLETED", JSON.stringify(taken));

        const cents: number = taken.outcome.value.cents;

        assert.equal(cents, 458);

        const timedOut = assertOk(await rt.app.step(run, "refund", Refund));

        assert.ok(timedOut.outcome?.kind === "NOT_COMPLETED", JSON.stringify(timedOut));
        assert.ok(timedOut.outcome.reason.kind === "BUILT_IN_FAILURE", JSON.stringify(timedOut));
        assert.equal(timedOut.outcome.reason.code, "SIGNAL_WAIT_TIMED_OUT");

        const other = assertKind(await rt.app.step(run, "payment", Refund), "NOT_READ").reason;

        assert.ok(other.kind === "INVALID_CALL" && other.code === "STEP_OF_ANOTHER_DEFINITION", JSON.stringify(other));
      } finally {
        await rt.close();
      }
    });
  });
});
