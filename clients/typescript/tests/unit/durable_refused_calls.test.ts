// A value that does not fit its schema ends the wake-up, whatever the body does after it: the refusal comes before the core
// gets the call, and a body that catches it and returns a value would complete without the call. Each later call throws the
// same refusal, and the core gets no call. A scripted core stands for the native one. Needs the addon for the ids: set
// PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { durableBodyAnswer, encodeDurableResultToNativeAnswer } from "../../perennial/src/engine/app.ts";
import type { NativeDurableAnswer } from "../../perennial/src/engine/bridge.ts";
import { ChangeOf } from "../../perennial/src/engine/context.ts";
import type { WorkflowContextWithLedger } from "../../perennial/src/engine/context.ts";
import { defineDurableFunction, definePublishedValue, defineTask, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { PerennialDefect } from "../../perennial/src/defect.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { scriptedContext } from "../support/fake_durable_core.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const NO_CAUSE = { cancel_cause: null, deadline_cause: null, ended_at: 1_765_800_000_000_001, failure: null, stored_result: null } as const;

const STAGE = definePublishedValue({ name: "stage", value: h.int() });

const charge = defineTask({
  name: "charge",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
});

const settle = defineDurableFunction({
  name: "settle",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
  published: [STAGE],
});

/** A number that the type `number` takes and `h.int()` refuses. */
const WRONG = 1.5;

const CALLS: Readonly<Record<string, (ctx: WorkflowContextWithLedger) => Promise<unknown>>> = {
  runStep: (ctx) => ctx.runStep(charge, WRONG),
  startStep: (ctx) => ctx.startStep(charge, WRONG),
  startSteps: (ctx) => ctx.startSteps(charge, [{ input: WRONG }]),
  runInlineStep: (ctx) => ctx.runInlineStep(charge, WRONG),
  runChild: (ctx) => ctx.runChild(settle, WRONG),
  startChild: (ctx) => ctx.startChild(settle, WRONG, { whenParentEnds: "CANCEL" }),
  publish: (ctx) => ctx.publish(STAGE, WRONG),
};

/** The answer of a wake-up whose body runs `call`, catches what it throws, and returns a value. */
async function answerOfABodyThatCatches(
  ctx: WorkflowContextWithLedger,
  call: (ctx: WorkflowContextWithLedger) => Promise<unknown>,
): Promise<NativeDurableAnswer> {
  return durableBodyAnswer(
    ctx.ledger,
    () => "settle",
    async () => {
      await call(ctx).catch(() => undefined);

      return encodeDurableResultToNativeAnswer(ok(7), h.int(), [], ctx.ledger);
    },
  );
}

describe("a call of a durable function with a value that does not fit its schema", () => {
  for (const [name, call] of Object.entries(CALLS)) {
    test(`${name}: a body that catches the refusal does not complete`, async () => {
      const { ctx, calls } = scriptedContext("settle");
      const answer = await answerOfABodyThatCatches(ctx, call);

      assert.equal(answer.kind, "RAISED");
      assert.equal(answer.errorType, "PerennialDefect");
      assert.match(answer.message ?? "", /expected safe integer/u);
      assert.equal(calls.length, 0);
    });
  }

  test("a later call throws the same refusal and reaches no core", async () => {
    const { ctx, calls } = scriptedContext("settle");
    const thrown: unknown[] = [];

    for (const input of [WRONG, 3]) {
      await assert.rejects(ctx.runStep(charge, input), (refused: unknown) => thrown.push(refused) > 0);
    }

    assert.equal(thrown.length, 2);
    assert.ok(thrown[0] instanceof PerennialDefect);
    assert.equal(thrown[0], thrown[1]);
    assert.equal(calls.length, 0);
  });
});

describe("an answer of the core that breaks its contract", () => {
  test("a completed run with no stored value is a defect and not a null value", async () => {
    const member = 0;
    const flow = { kind: "workflow_ended", state: "COMPLETED", ...NO_CAUSE, codec_root: RUN_UUID } as const;
    const task = { kind: "task_ended", outcome: "COMPLETED", ...NO_CAUSE, codec_root: { kind: "task_run", id: RUN_UUID } } as const;

    const { ctx } = scriptedContext(
      "settle",
      () => ({ kind: "changed", member, answer: { kind: "observed", fact: flow } }),
      () => ({ kind: "changed", member, answer: { kind: "observed", fact: task } }),
    );

    const until = { until: Duration.hours(1) } as const;
    const noValue = /a completed end holds no stored value/u;

    await assert.rejects(ctx.wait(ChangeOf.end(settle.ref(makeWorkflowRunIdFromUuid(RUN_UUID))), until), noValue);
    await assert.rejects(ctx.wait(ChangeOf.end(charge.ref(makeTaskRunIdFromUuid(RUN_UUID))), until), noValue);
  });

  test("an answer of newSegment that is no new segment is a defect", () => {
    const { ctx } = scriptedContext("settle", () => ({ kind: "yield" }));

    assert.throws(() => ctx.newSegment(settle, 1), /the core answered with `yield`/u);
  });
});
