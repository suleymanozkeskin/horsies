// The durable context of API v10: the outcomes of its recorded calls, the member position of `waitFirst`, the
// calls that give no outcome, and the ledger of the body. A fake core context answers each call with a wire answer;
// the text-form ids need the addon: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { STORED_VALUE_MAXIMUM } from "../../perennial/src/_catalog/defaults.ts";
import { createWorkflowContext, decodeStepOutcome, DurableLedger } from "../../perennial/src/engine/context.ts";
import type { WorkflowContextWithLedger } from "../../perennial/src/engine/context.ts";
import { defineDurableFunction, defineError, defineTask, EndRequest, Once, Queue, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { makeTaskRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const OTHER_RUN_UUID = "01990000-0000-7000-8000-000000000002";
const ENDED_AT_MICROS = 1_765_800_000_000_001;
const QUEUE = Queue("ctx-v10", { priority: 1 });
const ORIGIN_JSON = JSON.stringify({ kind: "SENT_BY_CALLER" });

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

const nextVersion = defineDurableFunction({
  name: "checkout",
  version: 2,
  input: h.object({ orderId: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
});

const otherWorkflow = defineDurableFunction({
  name: "refund",
  version: 1,
  input: h.object({ orderId: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
});

const stepOutput = h.object({ id: h.string() });

type StepValue = { readonly id: string };

type StepError = { readonly kind: "OUT_OF_STOCK"; readonly sku: string };

/** The outcome of a step answer, with a ledger when the test reads it. */
function decode(
  answer: never,
  errors: readonly (typeof OUT_OF_STOCK)[],
  ledger?: DurableLedger,
): ReturnType<typeof decodeStepOutcome<StepValue, StepError>> {
  return decodeStepOutcome<StepValue, StepError>(answer, stepOutput, errors, undefined, undefined, ledger);
}

type Fields = Readonly<Record<string, unknown>>;

/** A wire answer that the test builds by hand; the decoder reads only the members that the test sets. */
function wire(answer: Fields | string): never {
  // SAFETY: the test sets every member that the decoder under test reads.
  return answer as never;
}

/** The fields of an outcome, for a test that reads one field of a union. */
function fieldsOf(outcome: object): Fields {
  // SAFETY: an outcome is a plain object of named fields.
  return outcome as Fields;
}

/** The `answer` field of an outcome that carries one, as an object. */
function answerFieldsOf(outcome: object): Fields {
  // SAFETY: the tests read `answer` as an object only from outcomes whose answer is one.
  return fieldsOf(outcome)["answer"] as Fields;
}

/** The reason of an outcome that carries one. */
function reasonOf(outcome: object): Fields {
  // SAFETY: the tests read `reason` only from outcomes that carry one.
  return fieldsOf(outcome)["reason"] as Fields;
}

type Reply = { readonly answer: Fields } | { readonly unanswered: Fields };

/** A durable context whose core answers each call with the next wire answer (or the next unanswered reply). */
function contextAnswering(...replies: readonly Reply[]): WorkflowContextWithLedger {
  const queue = [...replies];
  const encode = (json: Fields): Uint8Array => new TextEncoder().encode(JSON.stringify(json));

  const nextEnvelope = (): { readonly kind: "value"; readonly value: Fields } => {
    const reply = queue.shift();

    if (reply === undefined) {
      throw new Error("the fake core has no answer left");
    }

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

const invalidCall = (code: string, field: string): Reply => ({
  unanswered: { reply: "failed", error: { class: "invalid_call", detail: "refused", code, field } },
});

describe("the outcome of a step", () => {
  const encoded = (text: string): Uint8Array => new TextEncoder().encode(`\u0000${text}`);

  it("a succeeded step is COMPLETED with its value", () => {
    const outcome = decode(wire({ kind: "succeeded", output: encoded('{"id":"r1"}') }), []);

    assert.equal(outcome.kind, "COMPLETED");
    assert.deepEqual(fieldsOf(outcome)["value"], { id: "r1" });
  });

  it("a declared error is a flat error whose kind is its code", () => {
    const failed = wire({
      kind: "failed",
      errorCode: "OUT_OF_STOCK",
      errorMessage: null,
      errorData: encoded('{"sku":"s1"}'),
      endedAt: ENDED_AT_MICROS,
      cancelCause: null,
      deadlineCause: null,
    });

    const outcome = decode(failed, [OUT_OF_STOCK]);

    assert.equal(outcome.kind, "OUT_OF_STOCK");
    assert.equal(fieldsOf(outcome)["sku"], "s1");
  });

  it("an undeclared failure is NOT_COMPLETED with a BUILT_IN_FAILURE and is tracked in the ledger", () => {
    const ledger = new DurableLedger();

    const failed = wire({
      kind: "failed",
      errorCode: "UNHANDLED_EXCEPTION",
      errorMessage: "boom",
      errorData: null,
      endedAt: ENDED_AT_MICROS,
      cancelCause: null,
      deadlineCause: null,
    });

    const outcome = decode(failed, [], ledger);

    assert.equal(ledger.unlooked().length, 1);
    assert.equal(outcome.kind, "NOT_COMPLETED");
    assert.equal(ledger.unlooked().length, 0, "reading kind marks the outcome as looked at");
    assert.equal(reasonOf(outcome)["kind"], "BUILT_IN_FAILURE");
  });

  it("a cancelled step is NOT_COMPLETED with CANCELLED, and a deadline cause gives DEADLINE_PASSED", () => {
    const cancelled = wire({ kind: "cancelled", endedAt: ENDED_AT_MICROS, cancelCause: "STOPPED_BY_WORKFLOW_CODE", deadlineCause: null });

    const late = wire({ kind: "cancelled", endedAt: ENDED_AT_MICROS, cancelCause: null, deadlineCause: "RUN_DEADLINE_PASSED" });

    assert.equal(reasonOf(decode(cancelled, []))["kind"], "CANCELLED");
    assert.equal(reasonOf(decode(late, []))["kind"], "DEADLINE_PASSED");
  });

  it("a kept child step is NOT_COMPLETED with CHILD_STEP_KEPT_RUNNING, its child run and its release time", () => {
    const released = wire({ kind: "kept_running", childRun: RUN_UUID, parentEndedAt: ENDED_AT_MICROS });
    const outcome = decode(released, []);
    const reason = reasonOf(outcome);

    assert.equal(outcome.kind, "NOT_COMPLETED");
    assert.equal(reason["kind"], "CHILD_STEP_KEPT_RUNNING");
    assert.deepEqual(reason["parentEndedAt"], Instant.fromEpochMicroseconds(BigInt(ENDED_AT_MICROS)));
  });
});

describe("recorded writes", () => {
  it("a send gives SENT with the run", async () => {
    const ctx = contextAnswering({ answer: { kind: "sent", task_run_id: RUN_UUID, limit: { kind: "unlimited" } } });
    const sent = await ctx.send(reserve, { sku: "s1" });

    assert.equal(sent.kind, "SENT");

    if (sent.kind === "SENT") {
      assert.equal(sent.run.id.toText(), makeTaskRunIdFromUuid(RUN_UUID).toText());
    }
  });

  it("the run of an earlier call is ALREADY_SENT for a send with a key, and a defect for one with no key", async () => {
    const replayed = { answer: { kind: "key_replayed", task_run_id: RUN_UUID, run: { kind: "open" } } };
    const keyed = await contextAnswering(replayed).sendKeyed(reserve, { sku: "s1" }, { key: Once("k", { keep: Duration.hours(1) }) });

    assert.equal(keyed.kind, "ALREADY_SENT");
    await assert.rejects(async () => await contextAnswering(replayed).send(reserve, { sku: "s1" }), /a call with no key answered the run of an earlier call/u);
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
    const refusal = { kind: "key_conflict", key_digest: OTHER_RUN_UUID, existing_run_id: RUN_UUID, existing: { kind: "open" } };
    const ctx = contextAnswering({ answer: { kind: "refused", refusal } });
    const sent = await ctx.sendKeyed(reserve, { sku: "s1" }, { key: Once("conflict-key", { keep: Duration.hours(1) }) });

    assert.equal(sent.kind, "KEY_CONFLICT");
  });
});

describe("calls that give no outcome", () => {
  it("a reply gives nothing back", async () => {
    const ctx = contextAnswering({ answer: {} });

    const received = wire({
      kind: "SIGNAL_RECEIVED",
      signal: "paid",
      payload: {},
      sentAt: new Date(0),
      _signalSeq: 1n,
      _rawPayload: new Uint8Array(),
      _dedupDigest: RUN_UUID,
      _replySchema: h.string(),
    });

    assert.equal(await ctx.reply(received, wire("ok")), undefined);
  });

  it("a published value that the core refuses as too large is a defect, not an outcome", async () => {
    const published = wire({ name: "progress", _schema: h.string() });
    const ctx = contextAnswering(invalidCall("VALUE_TOO_LARGE", "value"));

    await assert.rejects(ctx.publish(published, wire("x")), PerennialDefect);
  });
});

describe("waitFirst answers name their member", () => {
  const endRequested = (member: number): Reply => ({
    answer: {
      kind: "end_requested",
      member,
      requested: { requested_at: ENDED_AT_MICROS, window_ends_at: ENDED_AT_MICROS, command_id: RUN_UUID, reason: "r" },
    },
  });

  it("each position gives FIRST with the name of its member and the answer in answer", async () => {
    const members = { earlier: EndRequest.arrival(), later: EndRequest.arrival() };
    const first = await contextAnswering(endRequested(0)).waitFirst(members, { until: Duration.seconds(1) });
    const second = await contextAnswering(endRequested(1)).waitFirst(members, { until: Duration.seconds(1) });

    assert.ok(first.kind === "FIRST" && second.kind === "FIRST");
    assert.equal(first.member, "earlier");
    assert.equal(second.member, "later");
    assert.equal(answerFieldsOf(second)["kind"], "END_REQUESTED");
  });

  it("fewer than 2 members, more than 8, and a name that is no identifier are defects before any call", async () => {
    // A program with no type check reaches the run-time refusals.
    const ctx = contextAnswering() as unknown as { waitFirst(members: object, options: object): Promise<unknown> };
    const arrival = EndRequest.arrival();
    const nine = Object.fromEntries(["a", "b", "c", "d", "e", "f", "g", "h", "i"].map((name) => [name, arrival]));

    for (const members of [
      {},
      { only: arrival },
      nine,
      { 1: arrival, b: arrival },
      { "a-b": arrival, b: arrival },
      { _: arrival, b: arrival },
      { "": arrival, b: arrival },
      { __proto__: arrival, b: arrival, c: arrival },
      { ["__proto__"]: arrival, b: arrival },
    ]) {
      await assert.rejects(ctx.waitFirst(members, { until: Duration.seconds(1) }), PerennialDefect, JSON.stringify(Object.keys(members)));
    }
  });

  it("the bound reached gives TIME_REACHED", async () => {
    const ctx = contextAnswering({ answer: { kind: "time_reached", reached_at: ENDED_AT_MICROS } });
    const answer = await ctx.wait(EndRequest.arrival(), { until: Duration.seconds(1) });

    assert.equal(answer.kind, "TIME_REACHED");
  });
});

describe("the request of an input above the largest stored value", () => {
  // Many references to one text; the quotes and the commas of its JSON put it above the maximum.
  const mebibyteText = "x".repeat(1024 * 1024);
  const tooLarge = Array.from({ length: STORED_VALUE_MAXIMUM / mebibyteText.length }, () => mebibyteText);

  const takesTexts = defineTask({
    name: "takes_texts",
    input: h.array(h.string()),
    output: h.int(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(5),
    queue: QUEUE,
  });

  const continues = defineDurableFunction({
    name: "checkout",
    version: 2,
    input: h.array(h.string()),
    output: h.string(),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.minutes(10)),
  });

  /** The member `name` of the request in `meta`, and how many bytes of values go with it. */
  const requestOf = (meta: Uint8Array, values: Uint8Array, name: string): readonly [unknown, number] => {
    // SAFETY: the metadata of a request is a JSON object that the generated encoder wrote.
    const request = JSON.parse(new TextDecoder().decode(meta)) as Fields;

    return [request[name], values.length];
  };

  it("names the size only, for a step and for a new segment", async () => {
    const requests: (readonly [Uint8Array, Uint8Array])[] = [];

    const refuse = (meta: Uint8Array, values: Uint8Array): never => {
      requests.push([meta, values]);
      throw new Error("the fake core stops here");
    };

    // SAFETY: the fake core context implements the members that the context reads.
    const fakeCore = {
      metadata: () => ({ kind: "value", value: { input: new Uint8Array(), originJson: ORIGIN_JSON, rootOriginJson: ORIGIN_JSON } }),
      dispatchWire: refuse,
      newSegment: refuse,
    } as never;

    // A context for each call: the failure of the fake core ends the wake-up.
    const context = (): WorkflowContextWithLedger => createWorkflowContext(fakeCore, { workflowName: "checkout" });

    await assert.rejects(async () => context().runStep(takesTexts, tooLarge));
    assert.throws(() => context().newSegment(continues, tooLarge));

    const [step, segment] = requests;

    assert.ok(step !== undefined && segment !== undefined);
    assert.deepEqual(requestOf(...step, "plain_input"), [{ kind: "above_stored_maximum" }, 0]);
    assert.deepEqual(requestOf(...segment, "carry"), [{ kind: "above_stored_maximum" }, 0]);
  });
});

describe("newSegment", () => {
  it("naming another workflow is a defect before any call to the core", () => {
    const ctx = contextAnswering();

    assert.throws(() => ctx.newSegment(otherWorkflow, { orderId: "o-1" }), PerennialDefect);
  });

  it("gives Ok with the NewSegment value, and Err with NEW_SEGMENT_WITH_OPEN_STEPS while steps are open", () => {
    const okCtx = contextAnswering({ answer: { kind: "new_segment", carry: { offset: 0, length: 0 }, target_version: null } });
    const segment = okCtx.newSegment(nextVersion, { orderId: "o-1" });

    assert.equal(segment.kind, "OK");

    const open = { class: "new_segment", detail: "open", refusal: { kind: "new_segment_with_open_steps", open_steps: 2 } };
    const openCtx = contextAnswering({ unanswered: { reply: "failed", error: open } });
    const refused = openCtx.newSegment(nextVersion, { orderId: "o-1" });

    assert.equal(openCtx.ledger.unlooked().length, 1);
    assert.equal(refused.kind, "ERR");

    if (refused.kind === "ERR") {
      assert.equal(refused.error.kind, "NEW_SEGMENT_WITH_OPEN_STEPS");
      assert.equal(refused.error.openSteps, 2);
    }
  });
});
