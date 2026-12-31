// `app.step` of a signal wait node of a graph: it is read with the signal that it waits for. A signal wait can be the output
// of a graph, and a later node can read the outcome of a signal wait, a sleep and a join.
// Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from "perennial-engine";
import type { NodeOutcome } from "perennial-engine/sets";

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
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(1),
  signals: [Payment, Refund],
});

const ReadGates = defineTask({
  name: "wait_read_gates",
  input: h.object({ payment: h.nodeOutcome(Payment), refund: h.nodeOutcome(Refund), pause: h.nodeOutcome(), gate: h.nodeOutcome() }),
  output: h.array(h.string()),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const Paid = defineGraph({
  name: "wait_read_paid",
  version: 1,
  input: h.int(),
  output: h.object({ cents: h.int() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(1),
  signals: [Payment, Refund],
});

/** An outcome as one text: its value, or the code of its reason. */
function textOf(outcome: NodeOutcome<unknown, never>): string {
  switch (outcome.kind) {
    case "COMPLETED":
      return `completed ${JSON.stringify(outcome.value)}`;
    case "NOT_COMPLETED":
      return outcome.reason.kind === "BUILT_IN_FAILURE" ? outcome.reason.code : outcome.reason.kind;
    case "NODE_NOT_ENDED":
      return outcome.kind;
  }
}

const DEFINITIONS = Definitions({
  tasks: [
    implement(Close, async (_attempt, order) => ok(order)),
    implement(ReadGates, async (_attempt, { payment, refund, pause, gate }) => ok([payment, refund, pause, gate].map(textOf))),
  ],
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
    implement(Paid, {
      checkInputs: [1],
      build(g) {
        const payment = g.signalWait("payment", Payment, { until: Duration.hours(1) });
        const refund = g.signalWait("refund", Refund, { until: Duration.minutes(1) });
        const pause = g.sleep("pause", Duration.seconds(5));
        const gate = g.join("gate", AllOf([payment]));

        const read = g.task(
          "read",
          ReadGates,
          { payment: payment.outcome(), refund: refund.outcome(), pause: pause.outcome(), gate: gate.outcome() },
          { waitsFor: AllOf([payment, refund.ended(), pause.ended(), gate.ended()]) },
        );

        return g.end({ output: payment, completesWhen: AllOf([payment, read]) });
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

describe("a graph", () => {
  test("ends with a signal, and a node reads the outcome of each kind of node", async () => {
    await withTempDatabase("signal_wait_output", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        const { run } = assertOk(await rt.app.start(Paid, 1));

        assertDone(await rt.runUntilIdle({ maxItems: 200 }));
        assertDone(await rt.app.signal(run, Payment, { cents: 458 }));
        assertDone(await rt.runUntilIdle({ maxItems: 200 }));
        assertDone(await rt.clock.advance(Duration.minutes(2)));
        assertDone(await rt.runUntilIdle({ maxItems: 200 }));

        const read = assertOk(await rt.app.step(run, "read", ReadGates));

        assert.ok(read.outcome?.kind === "COMPLETED", JSON.stringify(read));
        assert.deepEqual(read.outcome.value, ['completed {"cents":458}', "SIGNAL_WAIT_TIMED_OUT", "completed null", "completed null"]);

        const ended = assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

        assert.deepEqual(ended.value, { cents: 458 });
      } finally {
        await rt.close();
      }
    });
  });
});
