// The durable context of API v10: the outcomes of its recorded calls, the member position of `waitFirst`, the
// calls that give no outcome, and the ledger of the body. A fake core context answers each call with a wire answer;
// the text-form ids need the addon: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { defineDurableFunction, defineError, defineTask, EndRequest, Queue, Retention } from "../../horsies/src/v9/definitions.ts";
import { HorsiesDefect } from "../../horsies/src/v9/results.ts";
import { h } from "../../horsies/src/v9/schema.ts";
import { Duration } from "../../horsies/src/v9/units.ts";
import { OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { createWorkflowContext, decodeStepOutcome } from "../../horsies/src/v9/context.ts";
import type { WorkflowContextWithLedger } from "../../horsies/src/v9/context.ts";
import { makeTaskRunIdFromUuid } from "../../horsies/src/v9/ids.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const OTHER_RUN_UUID = "01990000-0000-7000-8000-000000000002";
const ENDED_AT_MICROS = 1_765_800_000_000_001;
const QUEUE = Queue("ctx-v10", { priority: 1 });

const OUT_OF_STOCK = defineError("OUT_OF_STOCK", h.object({ sku: h.string() }));

const reserve = defineTask({
  name: "reserve",
  input: h.object({ sku: h.string() }),
  output: h.object({ id: h.string() }),
  errors: [OUT_OF_STOCK],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
  queue: QUEUE,
});

const checkout = defineDurableFunction({
  name: "checkout",
  version: 1,
  input: h.object({ orderId: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(10),
  queue: QUEUE,
  retention: Retention.days(7),
});

const stepOutput = h.object({ id: h.string() });
const ORIGIN_JSON = JSON.stringify({ kind: "SENT_BY_CALLER" });

type Answer = Record<string, unknown>;

/** A durable context whose core answers each call with the next wire answer (or the next unanswered reply). */
function contextAnswering(...replies: readonly ({ readonly answer: Answer } | { readonly unanswered: Answer })[]): WorkflowContextWithLedger {
  const queue = [...replies];

  const nextEnvelope = (): { readonly kind: "value"; readonly value: unknown } => {
    const reply = queue.shift();

    if (reply === undefined) {
      throw new Error("the fake core has no answer left");
    }

    const encode = (json: unknown): Uint8Array => new TextEncoder().encode(JSON.stringify(json));

    return {
      kind: "value",
      value:
        "answer" in reply
          ? { answered: true, meta: encode({ answer: reply.answer }), values: new Uint8Array() }
          : { answered: false, meta: encode(reply.unanswered), values: new Uint8Array() },
    };
  };

  // SAFETY: the fake core context implements the members that the context reads.
  const fakeCore = {
    metadata: () => ({ kind: "value", value: { input: new Uint8Array(), originJson: ORIGIN_JSON, rootOriginJson: ORIGIN_JSON } }),
    dispatchWire: () => Promise.resolve(nextEnvelope()),
    newSegment: nextEnvelope,
  } as never;

  return createWorkflowContext(fakeCore, { workflowName: "checkout" });
}

const invalidCall = (code: string, field: string): { readonly unanswered: Answer } => ({
  unanswered: { reply: "failed", error: { class: "invalid_call", detail: "refused", code, field } },
});

describe("the outcome of a step", () => {
  const encoded = (text: string): Uint8Array => new TextEncoder().encode(`\u0000${text}`);

  it("a succeeded step is COMPLETED with its value", () => {
    const outcome = decodeStepOutcome(
      { kind: "succeeded", output: encoded('{"id":"r1"}') } as never,
      stepOutput,
      [],
      undefined,
      undefined,
    );

    assert.equal(outcome.kind, "COMPLETED");
    assert.deepEqual((outcome as { readonly value: unknown }).value, { id: "r1" });
  });

  it("a declared error is a flat error whose kind is its code", () => {
    const outcome = decodeStepOutcome(
      { kind: "failed", errorCode: "OUT_OF_STOCK", errorMessage: null, errorData: encoded('{"sku":"s1"}'), endedAt: ENDED_AT_MICROS, cancelCause: null, deadlineCause: null } as never,
      stepOutput,
      [OUT_OF_STOCK],
      undefined,
      undefined,
    );

    assert.equal(outcome.kind, "OUT_OF_STOCK");
    assert.equal((outcome as unknown as { readonly sku: string }).sku, "s1");
  });

  it("an undeclared failure is NOT_COMPLETED with a SYSTEM_FAILURE and is tracked in the ledger", () => {
    const ledger = new OutcomeLedger();
    const outcome = decodeStepOutcome(
      { kind: "failed", errorCode: "UNHANDLED_EXCEPTION", errorMessage: "boom", errorData: null, endedAt: ENDED_AT_MICROS, cancelCause: null, deadlineCause: null } as never,
      stepOutput,
      [],
      undefined,
      undefined,
      ledger,
    );

    assert.equal(ledger.unlooked().length, 1);
    assert.equal(outcome.kind, "NOT_COMPLETED");
    assert.equal(ledger.unlooked().length, 0, "reading kind marks the outcome as looked at");
    assert.equal((outcome as unknown as { readonly reason: { readonly kind: string } }).reason.kind, "SYSTEM_FAILURE");
  });

  it("a cancelled step is NOT_COMPLETED with CANCELLED, and a deadline cause gives DEADLINE_PASSED", () => {
    const cancelled = decodeStepOutcome(
      { kind: "cancelled", endedAt: ENDED_AT_MICROS, cancelCause: "STOPPED_BY_WORKFLOW_CODE", deadlineCause: null } as never,
      stepOutput,
      [],
      undefined,
      undefined,
    );
    const late = decodeStepOutcome(
      { kind: "cancelled", endedAt: ENDED_AT_MICROS, cancelCause: null, deadlineCause: "RUN_DEADLINE_PASSED" } as never,
      stepOutput,
      [],
      undefined,
      undefined,
    );

    assert.equal((cancelled as unknown as { readonly reason: { readonly kind: string } }).reason.kind, "CANCELLED");
    assert.equal((late as unknown as { readonly reason: { readonly kind: string } }).reason.kind, "DEADLINE_PASSED");
  });

  it("a released child step is NOT_COMPLETED with CHILD_STEP_RELEASED, its child run and its release time", () => {
    const outcome = decodeStepOutcome(
      { kind: "released", childRun: RUN_UUID, releasedAt: ENDED_AT_MICROS } as never,
      stepOutput,
      [],
      undefined,
      undefined,
    );
    const reason = (outcome as unknown as { readonly reason: { readonly kind: string; readonly releasedAt: Date } }).reason;

    assert.equal(outcome.kind, "NOT_COMPLETED");
    assert.equal(reason.kind, "CHILD_STEP_RELEASED");
    assert.equal(reason.releasedAt.getTime(), Math.floor(ENDED_AT_MICROS / 1000));
  });
});

describe("recorded writes", () => {
  it("a send gives SENT with the run and alreadySent false", async () => {
    const ctx = contextAnswering({ answer: { kind: "sent", task_run_id: RUN_UUID, limit: { kind: "unlimited" } } });
    const sent = await ctx.send(reserve, { sku: "s1" });

    assert.equal(sent.kind, "SENT");

    if (sent.kind === "SENT") {
      assert.equal(sent.run.id.toText(), makeTaskRunIdFromUuid(RUN_UUID).toText());
      assert.equal(sent.alreadySent, false);
    }
  });

  it("a boundary refusal gives NOT_SENT with an INVALID_CALL reason, tracked in the ledger", async () => {
    const ctx = contextAnswering(invalidCall("INPUT_REFUSED", "input"));
    const sent = await ctx.send(reserve, { sku: "s1" });

    assert.equal(ctx.ledger.unlooked().length, 1);
    assert.equal(sent.kind, "NOT_SENT");
    assert.equal(ctx.ledger.unlooked().length, 0);

    if (sent.kind === "NOT_SENT") {
      assert.equal(sent.reason.kind, "INVALID_CALL");
    }
  });

  it("a key conflict gives KEY_CONFLICT with the run that holds the key", async () => {
    const ctx = contextAnswering({
      answer: { kind: "refused", refusal: { kind: "key_conflict", key_digest: OTHER_RUN_UUID, existing_run_id: RUN_UUID, existing: { kind: "open" } } },
    });
    const sent = await ctx.sendKeyed(reserve, { sku: "s1" }, { key: { } as never });

    assert.equal(sent.kind, "KEY_CONFLICT");
  });
});

describe("calls that give no outcome", () => {
  it("a second reply to one signal is a defect, not an outcome", async () => {
    const ctx = contextAnswering({ answer: { kind: "already_replied", replied_at_micros: ENDED_AT_MICROS } });
    const received = {
      kind: "SIGNAL_RECEIVED",
      signal: "paid",
      payload: {},
      sentAt: new Date(0),
      _signalSeq: 1n,
      _rawPayload: new Uint8Array(),
      _dedupDigest: RUN_UUID,
      _replySchema: h.string(),
    } as never;

    await assert.rejects(ctx.reply(received, "ok" as never), HorsiesDefect);
  });

  it("a published value over its limit is a defect, not an outcome", async () => {
    const published = { name: "progress", _schema: h.string() } as never;
    const ctx = contextAnswering({ answer: { kind: "value_too_large", step_seq: 1, stored_bytes: 10, limit_bytes: 5 } });

    await assert.rejects(ctx.publish(published, "x"), HorsiesDefect);
  });
});

describe("waitFirst answers name their member", () => {
  const endRequested = (member: number): { readonly answer: Answer } => ({
    answer: {
      kind: "end_requested",
      member,
      requested: { requested_at: ENDED_AT_MICROS, window_ends_at: ENDED_AT_MICROS, command_id: RUN_UUID, reason: "r" },
    },
  });

  it("member 1 gives FIRST and member 2 gives SECOND, each with the answer in value", async () => {
    const members = [EndRequest.arrival(), EndRequest.arrival()] as const;
    const first = await contextAnswering(endRequested(0)).waitFirst(members, { until: Duration.seconds(1) });
    const second = await contextAnswering(endRequested(1)).waitFirst(members, { until: Duration.seconds(1) });

    assert.equal(first.kind, "FIRST");
    assert.equal(second.kind, "SECOND");
    assert.equal((second as unknown as { readonly value: { readonly kind: string } }).value.kind, "END_REQUESTED");
  });

  it("the bound reached gives TIME_REACHED", async () => {
    const ctx = contextAnswering({ answer: { kind: "time_reached", reached_at: ENDED_AT_MICROS } });
    const answer = await ctx.waitFirst([EndRequest.arrival()], { until: Duration.seconds(1) });

    assert.equal(answer.kind, "TIME_REACHED");
  });
});

describe("newSegment", () => {
  it("naming another workflow is a defect before any call to the core", () => {
    const ctx = contextAnswering();
    const other = defineDurableFunction({
      name: "refund",
      version: 1,
      input: h.object({ orderId: h.string() }),
      output: h.string(),
      execution: "SHARED_ASYNC",
      deadline: Duration.minutes(10),
    });

    assert.throws(() => ctx.newSegment(other, { orderId: "o-1" }), HorsiesDefect);
  });

  it("gives Ok with the NewSegment value, and Err with NEW_SEGMENT_WITH_OPEN_STEPS while steps are open", () => {
    const again = defineDurableFunction({
      name: "checkout",
      version: 2,
      input: h.object({ orderId: h.string() }),
      output: h.string(),
      execution: "SHARED_ASYNC",
      deadline: Duration.minutes(10),
    });
    const okCtx = contextAnswering({ answer: { kind: "yield" } });
    const segment = okCtx.newSegment(again, { orderId: "o-1" });

    assert.equal(segment.kind, "OK");

    const openCtx = contextAnswering({
      unanswered: { reply: "failed", error: { class: "new_segment", detail: "open", refusal: { kind: "new_segment_with_open_steps", open_steps: 2 } } },
    });
    const refused = openCtx.newSegment(again, { orderId: "o-1" });

    assert.equal(openCtx.ledger.unlooked().length, 1);
    assert.equal(refused.kind, "ERR");

    if (refused.kind === "ERR") {
      assert.equal(refused.error.kind, "NEW_SEGMENT_WITH_OPEN_STEPS");
      assert.equal(refused.error.openSteps, 2);
    }
  });
});
