import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  defineDurableFunction,
  defineError,
  defineTask,
  Duration,
  err,
  h,
  ok,
  Queue,
  Retention,
  Retry,
  RunDeadline,
} from "../../perennial/src/index.ts";
import {
  checkSchemaBytes,
  decodeEncodedValue,
  decodeSchemaBytes as decodeSchemaBytesResult,
  encodeSchemaBytes as encodeSchemaBytesResult,
  encodeSegmentInput,
  fromWireJsonValue as fromWireJsonValueResult,
} from "../../perennial/src/engine/schema.ts";
import { toWireJsonValue as toWireJsonValueResult } from "../support/schema_throwing.ts";
import type { SchemaFailure, SchemaResult } from "../../perennial/src/engine/schema.ts";
import { Instant, isInstant } from "../../perennial/src/engine/value_kinds.ts";
import { runEndKindOf } from "../../perennial/src/engine/end_kind.ts";

/** The test adapter of a refused schema result: the failure that the schema named, thrown to the assertion. */
class SchemaRefused extends Error {
  readonly failure: SchemaFailure;

  constructor(failure: SchemaFailure) {
    super(failure.message);
    this.name = "SchemaRefused";
    this.failure = failure;
  }
}

function unwrap<T>(result: SchemaResult<T>): T {
  if (!result.ok) {
    throw new SchemaRefused(result.error);
  }

  return result.value;
}

const decodeSchemaBytes = <T>(schema: Parameters<typeof decodeSchemaBytesResult<T>>[0], bytes: Uint8Array): T =>
  unwrap(decodeSchemaBytesResult(schema, bytes));

const encodeSchemaBytes = <T>(schema: Parameters<typeof encodeSchemaBytesResult<T>>[0], value: T): Uint8Array =>
  unwrap(encodeSchemaBytesResult(schema, value));

const fromWireJsonValue = <T>(schema: Parameters<typeof fromWireJsonValueResult<T>>[0], raw: unknown): T =>
  unwrap(fromWireJsonValueResult(schema, raw));

const toWireJsonValue = (schema: Parameters<typeof toWireJsonValueResult>[0], value: unknown): unknown =>
  unwrap(toWireJsonValueResult(schema, value));

const SAMPLE_WF_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";
const SAMPLE_CHILD_UUID = "01945a2b-7c3d-7e8f-9a0b-999999999999";

describe("h.* primitive and composite schemas", () => {
  it("round-trips every primitive schema across wire JSON bytes", () => {
    const strSchema = h.string();
    const intSchema = h.int();
    const floatSchema = h.float();
    const boolSchema = h.bool();
    const instantSchema = h.instant();
    const noneSchema = h.none();

    assert.equal(decodeSchemaBytes(strSchema, encodeSchemaBytes(strSchema, "hello")), "hello");
    assert.equal(decodeSchemaBytes(intSchema, encodeSchemaBytes(intSchema, -42)), -42);
    assert.equal(decodeSchemaBytes(floatSchema, encodeSchemaBytes(floatSchema, 3.25)), 3.25);
    assert.equal(decodeSchemaBytes(boolSchema, encodeSchemaBytes(boolSchema, true)), true);
    assert.equal(decodeSchemaBytes(noneSchema, encodeSchemaBytes(noneSchema, null)), null);

    const instant = Instant.fromDate(new Date("2026-06-15T12:30:45.123Z"));
    const revivedInstant = decodeSchemaBytes(instantSchema, encodeSchemaBytes(instantSchema, instant));

    assert.equal(revivedInstant.epochMicroseconds, instant.epochMicroseconds);
    assert.equal(revivedInstant.toDate().toISOString(), "2026-06-15T12:30:45.123Z");
    assert.equal(checkSchemaBytes(instantSchema, encodeSchemaBytes(instantSchema, instant)), null);
  });

  it("round-trips array, optional, enumOf, and nested object schemas", () => {
    const schema = h.object({
      id: h.string(),
      count: h.int(),
      score: h.float(),
      active: h.bool(),
      createdAt: h.instant(),
      status: h.enumOf(["OPEN", "CLOSED", "PENDING"]),
      tags: h.array(h.string()),
      note: h.optional(h.string()),
      empty: h.none(),
    });

    const sampleWithNote = {
      id: "ord-1",
      count: 3,
      score: 98.5,
      active: true,
      createdAt: Instant.fromDate(new Date("2026-07-01T00:00:00.000Z")),
      status: "OPEN" as const,
      tags: ["vip", "rush"],
      note: "handle with care",
      empty: null,
    };

    const roundTripped = decodeSchemaBytes(schema, encodeSchemaBytes(schema, sampleWithNote));

    assert.deepEqual(roundTripped, sampleWithNote);

    const sampleWithoutNote = {
      ...sampleWithNote,
      note: undefined,
    };

    // SAFETY: `toWireJsonValue` on an `h.object(...)` schema always returns a plain JSON object.
    const wireJson = toWireJsonValue(schema, sampleWithoutNote) as Record<string, unknown>;

    assert.equal(wireJson["note"], null);
    const revivedWithoutNote = fromWireJsonValue(schema, wireJson);

    assert.equal(revivedWithoutNote.note, undefined);
    assert.equal(revivedWithoutNote.id, "ord-1");
  });

  it("takes an optional member that is absent when its name is the name of a method of every object", () => {
    const schema = h.object({ name: h.string(), constructor: h.optional(h.string()), valueOf: h.optional(h.int()) });

    assert.deepEqual(toWireJsonValue(schema, { name: "a" }), { name: "a", constructor: null, valueOf: null });
    assert.deepEqual(toWireJsonValue(schema, { name: "a", constructor: "b", valueOf: 1 }), {
      name: "a",
      constructor: "b",
      valueOf: 1,
    });
  });

  it("refuses invalid primitive and composite values with a named failure", () => {
    assert.throws(() => toWireJsonValue(h.string(), 123), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.int(), 1.5), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.int(), Number.MAX_SAFE_INTEGER + 1), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.int(), "42"), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.float(), Number.NaN), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.float(), Number.POSITIVE_INFINITY), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.float(), Number.NEGATIVE_INFINITY), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.bool(), "true"), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.instant(), new Date("invalid-date")), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.instant(), new Date("2026-01-01T00:00:00Z")), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.instant(), "not-a-date"), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.none(), undefined), SchemaRefused);
    assert.throws(() => toWireJsonValue(h.none(), 0), SchemaRefused);

    const statusSchema = h.enumOf(["A", "B"]);

    assert.throws(() => toWireJsonValue(statusSchema, "C"), SchemaRefused);
    assert.throws(() => fromWireJsonValue(statusSchema, 1), SchemaRefused);

    const arrSchema = h.array(h.int());

    assert.throws(() => toWireJsonValue(arrSchema, "not-an-array"), SchemaRefused);
    assert.throws(() => toWireJsonValue(arrSchema, [1, 2.5]), SchemaRefused);

    const objSchema = h.object({ requiredName: h.string(), count: h.int() });

    assert.throws(() => toWireJsonValue(objSchema, null), SchemaRefused);
    assert.throws(() => toWireJsonValue(objSchema, []), SchemaRefused);
    assert.throws(() => fromWireJsonValue(objSchema, { requiredName: "x" }), SchemaRefused);

    const invalidCheck = checkSchemaBytes(
      objSchema,
      new TextEncoder().encode(JSON.stringify({ requiredName: "x" })),
    );

    assert.ok(invalidCheck !== null);
  });

  it("refuses bytes that are no UTF-8 text, for a typed value as for an untyped one", () => {
    // A value codec of the app that reads with another key gives such bytes.
    const bytes = new Uint8Array([0x22, 0x61, 0xff, 0x22]);
    const typed = decodeSchemaBytesResult(h.string(), bytes);

    assert.deepEqual(typed, decodeEncodedValue(bytes));
    assert.equal(typed.ok ? undefined : typed.error.kind, "BYTES_NOT_JSON");
  });
});

describe("defineError, ok, and err helpers", () => {
  it("creates void and typed-data error definitions and ok/err envelopes", () => {
    const NotFound = defineError("NOT_FOUND");

    const Declined = defineError(
      "CARD_DECLINED",
      h.object({ reason: h.string(), amountCents: h.int() }),
    );

    assert.equal(NotFound.code, "NOT_FOUND");
    assert.equal(Declined.code, "CARD_DECLINED");

    const notFoundVal = NotFound();

    assert.deepEqual(notFoundVal, { kind: "NOT_FOUND" });
    assert.ok(Object.isFrozen(notFoundVal));

    const declinedVal = Declined({ reason: "insufficient_funds", amountCents: 2500 });

    assert.deepEqual(declinedVal, {
      kind: "CARD_DECLINED",
      reason: "insufficient_funds",
      amountCents: 2500,
    });
    assert.ok(Object.isFrozen(declinedVal));

    assert.deepEqual(ok("done"), { kind: "OK", value: "done" });
    assert.deepEqual(err(notFoundVal), { kind: "ERR", error: { kind: "NOT_FOUND" } });
    assert.deepEqual(err(declinedVal), { kind: "ERR", error: declinedVal });
  });
});

describe("h.nodeOutcome, h.runEndHookInput, and h.stepEndHookInput", () => {
  const NotFound = defineError("NOT_FOUND");
  const Declined = defineError("DECLINED", h.object({ reason: h.string() }));
  const queue = Queue("default", { priority: 1 });

  const chargeTask = defineTask({
    name: "charge",
    input: h.object({ orderId: h.string() }),
      output: h.object({ chargeId: h.string(), chargedAt: h.instant() }),
      errors: [NotFound, Declined] as const,
    execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: queue,
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(7),
  });

  const orderWf = defineDurableFunction({
    name: "order_wf",
    version: 1,
    input: h.object({ orderId: h.string() }),
      output: h.object({ receiptId: h.string() }),
      errors: [Declined] as const,
    execution: "SHARED_ASYNC", queue: queue,
    deadline: RunDeadline.after(Duration.minutes(10)),
    retention: Retention.days(7),
  });

  it("decodes h.nodeOutcome for ok, declared errors, system errors, skipped, and terminal outcomes with metadata", () => {
    const outcomeSchema = h.nodeOutcome(chargeTask);

    const okOutcome = fromWireJsonValue(outcomeSchema, {
      kind: "COMPLETED",
      value: { chargeId: "ch_1", chargedAt: "2026-06-15T10:00:00.000Z" },
    });

    assert.equal(okOutcome.kind, "COMPLETED");

    if (okOutcome.kind === "COMPLETED") {
      assert.equal(okOutcome.value.chargeId, "ch_1");
      assert.ok(isInstant(okOutcome.value.chargedAt));
    }

    const declaredVoid = fromWireJsonValue(outcomeSchema, {
      kind: "FAILED",
      error_code: "NOT_FOUND",
    });

    assert.equal(declaredVoid.kind, "NOT_FOUND");

    const declaredTyped = fromWireJsonValue(outcomeSchema, {
      kind: "ERR",
      error_code: "DECLINED",
      error_data: { reason: "expired_card" },
    });

    assert.equal(declaredTyped.kind, "DECLINED");

    if (declaredTyped.kind === "DECLINED") {
      assert.equal(declaredTyped.reason, "expired_card");
    }

    const systemFailure = fromWireJsonValue(outcomeSchema, {
      kind: "FAILED",
      error_code: "TASK_TIMEOUT",
      error_message: "attempt exceeded timeout",
      ended_at: "2026-06-15T10:04:00.000000Z",
      cancel_cause: null,
      deadline_cause: null,
    });

    assert.equal(systemFailure.kind, "NOT_COMPLETED");

    if (systemFailure.kind === "NOT_COMPLETED") {
      const reason = systemFailure.reason;

      assert.equal(reason.kind, "BUILT_IN_FAILURE");
      assert.equal(reason.code, "TASK_TIMEOUT");
      assert.equal(reason.detail, "attempt exceeded timeout");
      assert.equal(reason.kind === "BUILT_IN_FAILURE" ? reason.endedAt.toDate().toISOString() : "", "2026-06-15T10:04:00.000Z");
    }

    assert.throws(
      () => fromWireJsonValue(outcomeSchema, { kind: "err", code: "TASK_TIMEOUT", message: null, ended_at: null }),
      /core gave no ended_at for a failed step \(TASK_TIMEOUT\)/,
    );

    const cancelledByDeadline = fromWireJsonValue(outcomeSchema, {
      kind: "cancelled",
      ended_at: "2026-06-15T10:04:30.000000Z",
      cancel_cause: null,
      deadline_cause: "WORKFLOW_RUN_DEADLINE_PASSED",
    });

    assert.equal(cancelledByDeadline.kind, "NOT_COMPLETED");
    assert.equal(cancelledByDeadline.kind === "NOT_COMPLETED" ? cancelledByDeadline.reason.kind : "", "DEADLINE_PASSED");

    const skipped = fromWireJsonValue(outcomeSchema, {
      kind: "SKIPPED",
      node_id: "charge_step",
    });

    assert.equal(skipped.kind, "NOT_COMPLETED");

    if (skipped.kind === "NOT_COMPLETED") {
      assert.equal(skipped.reason.kind, "NODE_SKIPPED");
      assert.equal(skipped.reason.kind === "NODE_SKIPPED" ? skipped.reason.node : "", "charge_step");
      assert.equal(skipped.reason.retry, "NEVER");
    }

    const released = fromWireJsonValue(outcomeSchema, {
      kind: "kept_running",
      code: "CHILD_STEP_KEPT_RUNNING",
      node_id: "child_step",
      step_seq: 2,
      child_run: "01a280de-3852-7000-9c5d-fc8707f5100c",
      parent_ended_at: "2026-06-15T10:06:00.000006Z",
    });

    assert.equal(released.kind, "NOT_COMPLETED");

    // SAFETY: the node outcome type of a plain node omits the reason of a kept child step; the wire gives it.
    const releasedReason = (released as unknown as { reason: { kind: string; parentEndedAt: Instant } }).reason;

    assert.equal(releasedReason.kind, "CHILD_STEP_KEPT_RUNNING");
    assert.equal(releasedReason.parentEndedAt.toJSON(), "2026-06-15T10:06:00.000006Z");

    const cancelled = fromWireJsonValue(outcomeSchema, {
      kind: "CANCELLED",
      cancel_cause: "CANCELLED_BY_OPERATOR",
      ended_at: "2026-06-15T10:05:00.000Z",
    });

    assert.equal(cancelled.kind, "NOT_COMPLETED");

    if (cancelled.kind === "NOT_COMPLETED" && cancelled.reason.kind === "CANCELLED") {
      assert.equal(cancelled.reason.code, "CANCELLED_BY_OPERATOR");
      assert.equal(cancelled.reason.endedAt.toDate().toISOString(), "2026-06-15T10:05:00.000Z");
    } else {
      assert.fail("a cancelled node gives NOT_COMPLETED with a CANCELLED reason");
    }

    const deadlinePassed = fromWireJsonValue(outcomeSchema, {
      kind: "DEADLINE_PASSED",
      deadline_cause: "DEADLINE_PASSED_BEFORE_ATTEMPT",
      ended_at: "2026-06-15T10:06:00.000Z",
    });

    assert.equal(deadlinePassed.kind, "NOT_COMPLETED");

    if (deadlinePassed.kind === "NOT_COMPLETED" && deadlinePassed.reason.kind === "DEADLINE_PASSED") {
      assert.equal(deadlinePassed.reason.code, "DEADLINE_PASSED_BEFORE_ATTEMPT");
      assert.equal(deadlinePassed.reason.endedAt.toDate().toISOString(), "2026-06-15T10:06:00.000Z");
    } else {
      assert.fail("a deadline node gives NOT_COMPLETED with a DEADLINE_PASSED reason");
    }

    const wfOutcomeSchema = h.nodeOutcome(orderWf);

    const endJoinNotMet = fromWireJsonValue(wfOutcomeSchema, {
      kind: "END_JOIN_NOT_MET",
      not_completed: ["step_a", "step_b"],
      total: 3,
      ended_at: "2026-06-15T10:07:00.000Z",
    });

    assert.equal(endJoinNotMet.kind, "NOT_COMPLETED");

    // SAFETY: the node outcome of a graph child can end with the join reason; the test reads its fields.
    const joinReason = (endJoinNotMet as unknown as {
      readonly reason: { readonly kind: string; readonly notCompleted: readonly string[]; readonly total: number; readonly endedAt: Instant };
    }).reason;

    assert.equal(joinReason.kind, "END_JOIN_NOT_MET");
    assert.deepEqual(joinReason.notCompleted, ["step_a", "step_b"]);
    assert.equal(joinReason.total, 3);
    assert.equal(joinReason.endedAt.toJSON(), "2026-06-15T10:07:00Z");
  });

  it("refuses to invent missing ended_at or cause on CANCELLED, DEADLINE_PASSED, and END_JOIN_NOT_MET", () => {
    const taskOutcomeSchema = h.nodeOutcome(chargeTask);
    const wfOutcomeSchema = h.nodeOutcome(orderWf);

    assert.throws(
      () => fromWireJsonValue(taskOutcomeSchema, { kind: "CANCELLED" }),
      { name: "PerennialDefect", subject: "h.nodeOutcome" },
    );
    assert.throws(
      () =>
        fromWireJsonValue(taskOutcomeSchema, {
          kind: "CANCELLED",
          cause: "CANCELLED_BY_OPERATOR",
        }),
      { name: "PerennialDefect", subject: "h.nodeOutcome" },
    );
    assert.throws(
      () =>
        fromWireJsonValue(taskOutcomeSchema, {
          kind: "CANCELLED",
          ended_at: "2026-06-15T10:05:00.000Z",
        }),
      { name: "PerennialDefect", subject: "h.nodeOutcome" },
    );

    assert.throws(
      () => fromWireJsonValue(taskOutcomeSchema, { kind: "DEADLINE_PASSED" }),
      { name: "PerennialDefect", subject: "h.nodeOutcome" },
    );
    assert.throws(
      () =>
        fromWireJsonValue(taskOutcomeSchema, {
          kind: "DEADLINE_PASSED",
          cause: "DEADLINE_PASSED_BEFORE_ATTEMPT",
        }),
      { name: "PerennialDefect", subject: "h.nodeOutcome" },
    );

    assert.throws(
      () =>
        fromWireJsonValue(wfOutcomeSchema, {
          kind: "END_JOIN_NOT_MET",
          not_completed: ["s1"],
          total: 2,
        }),
      { name: "PerennialDefect", subject: "h.nodeOutcome" },
    );
  });

  it("carries the input of an end hook into the next segment as it was stored", () => {
    const text = JSON.stringify({
      end_hook_input: 2,
      subject: "RUN_END",
      run_id: SAMPLE_WF_UUID,
      workflow_name: "order_wf",
      workflow_version: 1,
      form: "DURABLE_FUNCTION",
      input: { orderId: "ord-99" },
      end_kind: "COMPLETED",
      end_cause: { kind: "NONE" },
      outcome: { kind: "VALUE", value: { receiptId: "rcpt-99" } },
      ended_at: "2026-06-15T10:05:00.123456Z",
    });

    const schema = h.runEndHookInput(orderWf);
    const read = decodeSchemaBytesResult(schema, new TextEncoder().encode(text));

    assert.ok(read.ok);

    const carried = encodeSegmentInput(schema, read.value);

    assert.ok(carried.ok);
    assert.equal(new TextDecoder().decode(carried.value), text);
    // A schema of another version that the stored form does not fit, and a value that the program built itself.
    assert.ok(!encodeSegmentInput<unknown>(h.stepEndHookInput(orderWf), read.value).ok);
    assert.ok(!encodeSegmentInput(schema, { ...read.value }).ok);
    assert.deepEqual(encodeSegmentInput(h.string(), "next"), encodeSchemaBytesResult(h.string(), "next"));
  });

  it("decodes h.runEndHookInput and h.stepEndHookInput from the end hook input text of format version 2", () => {
    const runHookSchema = h.runEndHookInput(orderWf);
    const endedAt = "2026-06-15T10:05:00.123456Z";

    const runHook = fromWireJsonValue(runHookSchema, {
      end_hook_input: 2,
      subject: "RUN_END",
      run_id: SAMPLE_WF_UUID,
      workflow_name: "order_wf",
      workflow_version: 1,
      form: "DURABLE_FUNCTION",
      input: { orderId: "ord-99" },
      end_kind: "COMPLETED",
      end_cause: { kind: "NONE" },
      outcome: { kind: "VALUE", value: { receiptId: "rcpt-99" } },
      ended_at: endedAt,
      end_request: { kind: "NOT_REQUESTED" },
    });

    assert.equal(runHook.run.workflowName, "order_wf");
    assert.equal(runHook.run.workflowVersion, 1);
    assert.ok(runHook.run.id.toText().startsWith("wr_"));
    assert.deepEqual(runHook.input, { orderId: "ord-99" });
    assert.equal(runHook.endKind, "COMPLETED");
    assert.equal(runHook.end.kind, "COMPLETED");

    const cancelledRunHook = fromWireJsonValue(runHookSchema, {
      end_hook_input: 2,
      subject: "RUN_END",
      run_id: SAMPLE_WF_UUID,
      workflow_name: "order_wf",
      workflow_version: 1,
      form: "DURABLE_FUNCTION",
      input: { orderId: "ord-99" },
      end_kind: "CANCELLED",
      end_cause: { kind: "CANCEL", code: "CANCELLED_BY_OPERATOR" },
      outcome: { kind: "NONE" },
      ended_at: endedAt,
      end_request: { kind: "NOT_REQUESTED" },
    });

    assert.equal(cancelledRunHook.endKind, "CANCELLED");
    assert.equal(cancelledRunHook.end.kind, "NOT_COMPLETED");

    const stepHookSchema = h.stepEndHookInput(orderWf);

    const succeededStepHook = fromWireJsonValue(stepHookSchema, {
      end_hook_input: 2,
      subject: "STEP_END",
      run_id: SAMPLE_WF_UUID,
      step_seq: 2,
      step_state: "SUCCEEDED",
      end_cause: { kind: "NONE" },
      work: { kind: "TASK_RUN", id: SAMPLE_CHILD_UUID, superseded_attempts: 0 },
      input: { orderId: "ord-101" },
      outcome: { kind: "VALUE", value: { receiptId: "rcpt-101" } },
      ended_at: endedAt,
    });

    assert.equal(succeededStepHook.step, 2);
    assert.equal(succeededStepHook.endKind, "COMPLETED");
    assert.equal(succeededStepHook.end.kind, "COMPLETED");

    const releasedStepHook = fromWireJsonValue(stepHookSchema, {
      end_hook_input: 2,
      subject: "STEP_END",
      run_id: SAMPLE_WF_UUID,
      step_seq: 4,
      step_state: "KEPT_RUNNING",
      end_cause: { kind: "CHILD_KEPT_RUNNING" },
      work: { kind: "CHILD_RUN", id: SAMPLE_CHILD_UUID },
      input: { orderId: "ord-100" },
      outcome: { kind: "NONE" },
      ended_at: "2026-06-15T11:00:00.000Z",
    });

    assert.equal(releasedStepHook.step, 4);
    assert.equal(releasedStepHook.endKind, "CHILD_KEPT_RUNNING");
    assert.equal(releasedStepHook.end.kind, "NOT_COMPLETED");

    if (releasedStepHook.end.kind === "NOT_COMPLETED" && releasedStepHook.end.reason.kind === "CHILD_STEP_KEPT_RUNNING") {
      assert.ok(releasedStepHook.end.reason.child.toText().startsWith("wr_"));
      assert.equal(releasedStepHook.end.reason.parentEndedAt.toDate().toISOString(), "2026-06-15T11:00:00.000Z");
    } else {
      assert.fail("a kept step gives NOT_COMPLETED with a CHILD_STEP_KEPT_RUNNING reason");
    }
  });

  // One row for each way that a step ends, as the core writes it. A child step is `FAILED` also when its child run was
  // cancelled or passed its deadline: `end_cause` names that end.
  const NO_OUTCOME = { kind: "NONE" };
  const STORED_ERROR = { kind: "STORED_ERROR" };
  const RETURNED_OUTCOME = { v: 1, kind: "FAILED_OUTCOME", code: "RUN_LIMIT_FULL", message: null, data_text: null };

  const STEP_ENDS: readonly (readonly [what: string, end: Record<string, unknown>, endKind: string, reason: string | undefined])[] = [
    ["a declared error", { step_state: "FAILED", end_cause: STORED_ERROR, outcome: { kind: "ERROR", code: "DECLINED", data: { reason: "no" } } }, "FAILED", undefined],
    ["a failure of Perennial", { step_state: "FAILED", end_cause: STORED_ERROR, outcome: { kind: "ERROR", code: "TASK_TIMEOUT", message: "m" } }, "FAILED", "BUILT_IN_FAILURE"],
    ["a returned failed outcome", { step_state: "FAILED", end_cause: STORED_ERROR, outcome: { kind: "ERROR", code: "FAILED_OUTCOME_RETURNED", data: RETURNED_OUTCOME } }, "FAILED", "FAILED_OUTCOME_RETURNED"],
    ["an unmet end join of a child graph", { step_state: "FAILED", end_cause: STORED_ERROR, outcome: { kind: "ERROR", code: "END_JOIN_NOT_MET", data: { not_completed_node_ids: ["a"], total_not_completed: 1 } } }, "FAILED", "END_JOIN_NOT_MET"],
    ["a fail command on the child run", { step_state: "FAILED", end_cause: { kind: "WORKFLOW_FAILURE", code: "FAILED_BY_OPERATOR", reason: "r" }, outcome: NO_OUTCOME }, "FAILED", "BUILT_IN_FAILURE"],
    ["a cancel", { step_state: "CANCELLED", end_cause: { kind: "CANCEL", code: "CANCELLED_BY_RUN" }, outcome: NO_OUTCOME }, "CANCELLED", "CANCELLED"],
    ["a cancel of the child run", { step_state: "FAILED", end_cause: { kind: "CANCEL", code: "CANCELLED_BY_OPERATOR" }, outcome: { kind: "ERROR", code: "CANCELLED_BY_OPERATOR" } }, "CANCELLED", "CANCELLED"],
    ["a full run limit", { step_state: "FAILED", end_cause: { kind: "CANCEL", code: "REFUSED_BY_RUN_LIMIT" }, outcome: { kind: "ERROR", code: "RUN_LIMIT_FULL", message: "run limit is full" } }, "CANCELLED", "CANCELLED"],
    ["a passed deadline", { step_state: "CANCELLED", end_cause: { kind: "DEADLINE", code: "DEADLINE_PASSED_BEFORE_ATTEMPT" }, outcome: NO_OUTCOME }, "DEADLINE_PASSED", "DEADLINE_PASSED"],
    ["a passed deadline of the child run", { step_state: "FAILED", end_cause: { kind: "DEADLINE", code: "WORKFLOW_RUN_DEADLINE_PASSED" }, outcome: { kind: "ERROR", code: "WORKFLOW_RUN_DEADLINE_PASSED" } }, "DEADLINE_PASSED", "DEADLINE_PASSED"],
  ];

  for (const [what, end, endKind, reason] of STEP_ENDS) {
    it(`gives the hook of a step that ended by ${what} the end kind ${endKind}`, () => {
      const hook = fromWireJsonValue(h.stepEndHookInput(orderWf), {
        end_hook_input: 2,
        subject: "STEP_END",
        run_id: SAMPLE_WF_UUID,
        step_seq: 4,
        work: { kind: "CHILD_RUN", id: SAMPLE_CHILD_UUID },
        input: { orderId: "ord-102" },
        ended_at: "2026-06-15T11:00:00.000000Z",
        ...end,
      });

      assert.equal(hook.endKind, endKind);
      assert.equal(hook.end.kind === "NOT_COMPLETED" ? hook.end.reason.kind : undefined, reason);
    });
  }

  // The start of the step was refused: it has no task run and no child run.
  const REFUSED_STARTS: readonly (readonly [code: string, endCause: Record<string, unknown>, endKind: string])[] = [
    ["RUN_LIMIT_FULL", STORED_ERROR, "FAILED"],
    ["CHILD_DEPTH_LIMIT_REACHED", STORED_ERROR, "FAILED"],
    ["DEADLINE_PASSED_BEFORE_ATTEMPT", { kind: "DEADLINE", code: "DEADLINE_PASSED_BEFORE_ATTEMPT" }, "DEADLINE_PASSED"],
  ];

  const refusedStart = (code: string, endCause: Record<string, unknown>): Record<string, unknown> => ({
    end_hook_input: 2,
    subject: "STEP_END",
    run_id: SAMPLE_WF_UUID,
    step_seq: 4,
    step_state: "FAILED",
    end_cause: endCause,
    work: { kind: "NO_RUN" },
    outcome: { kind: "ERROR", code, message: "refused" },
    ended_at: "2026-06-15T11:00:00.000000Z",
  });

  for (const [code, endCause, endKind] of REFUSED_STARTS) {
    it(`gives the hook of a step whose start was refused by ${code} the input and the end of the step`, () => {
      const hook = fromWireJsonValue(h.stepEndHookInput(orderWf), {
        ...refusedStart(code, endCause),
        input: { orderId: "ord-103" },
      });

      assert.deepEqual(hook.input, { orderId: "ord-103" });
      assert.equal(hook.endKind, endKind);
      assert.equal(hook.end.kind === "NOT_COMPLETED" ? hook.end.reason.code : undefined, code);
    });
  }

  it("refuses the hook input of a refused start whose input no row could hold", () => {
    assert.throws(
      () => fromWireJsonValue(h.stepEndHookInput(orderWf), refusedStart("STEP_INPUT_REFUSED", STORED_ERROR)),
      /no member input/,
    );
  });

  it("writes an outcome of a node that a caller passes on so that it reads back the same, for each way to end", () => {
    const schema = h.nodeOutcome(chargeTask);
    const ended_at = "2026-06-15T10:00:00.000Z";

    const forms = {
      completed: { kind: "ok", value: { chargeId: "ch_1", chargedAt: "2026-06-15T10:00:00.123456Z" } },
      declared: { kind: "err", code: "DECLINED", message: null, data: { reason: "funds" }, ended_at },
      declaredWithNoData: { kind: "err", code: "NOT_FOUND", message: null, data: null, ended_at },
      builtIn: { kind: "err", code: "UNHANDLED_EXCEPTION", message: "boom", data: null, ended_at },
      returnedOutcome: {
        kind: "err",
        code: "FAILED_OUTCOME_RETURNED",
        message: "returned",
        data: { v: 1, kind: "FAILED_OUTCOME", code: "RUN_LIMIT_FULL", message: "full", data_text: null, cause: null },
        ended_at,
      },
      unmetEndJoin: {
        kind: "err",
        code: "END_JOIN_NOT_MET",
        message: "the join did not hold",
        data: { not_completed_node_ids: ["a"], total_not_completed: 1 },
        ended_at,
      },
      skipped: { kind: "skipped", code: "NODE_SKIPPED", node_id: "a", step_seq: 1 },
      notEnded: { kind: "not_ended", node_id: "a", step_seq: 1 },
      cancelled: { kind: "cancelled", node_id: "a", ended_at, cancel_cause: "CANCELLED_BY_OPERATOR", deadline_cause: null },
      deadlinePassed: { kind: "cancelled", node_id: "a", ended_at, cancel_cause: null, deadline_cause: "TASK_EXPIRED" },
      released: { kind: "kept_running", node_id: "a", child_run: SAMPLE_CHILD_UUID, parent_ended_at: ended_at },
    };

    for (const [end, form] of Object.entries(forms)) {
      const outcome = fromWireJsonValue(schema, form);
      const again = decodeSchemaBytes(schema, encodeSchemaBytes(schema, outcome));

      assert.equal(JSON.stringify(again), JSON.stringify(outcome), end);
    }

    assert.throws(() => toWireJsonValue(schema, { kind: "NO_SUCH_END" }), SchemaRefused);
    assert.throws(() => toWireJsonValue(schema, { kind: "NOT_COMPLETED", reason: { kind: "CANCELLED", code: "CANCELLED_BY_RUN" } }), SchemaRefused);
  });

  it("reads an output of null under h.json() as the value null, in a node outcome and in both end hook inputs", () => {
    const anyJson = defineTask({
      name: "any_json",
      input: h.none(),
      output: h.json(),
      execution: "SHARED_ASYNC", queue: queue,
      timeout: Duration.seconds(30),
    });

    const anyJsonFlow = defineDurableFunction({
      name: "any_json_flow",
      version: 1,
      input: h.none(),
      output: h.json(),
      execution: "SHARED_ASYNC", queue: queue,
      deadline: RunDeadline.NO_DEADLINE,
    });

    const outcome = fromWireJsonValue(h.nodeOutcome(anyJson), { kind: "ok", value: null });

    const run = fromWireJsonValue(h.runEndHookInput(anyJsonFlow), {
      end_hook_input: 2,
      subject: "RUN_END",
      run_id: SAMPLE_WF_UUID,
      workflow_name: "any_json_flow",
      workflow_version: 1,
      form: "DURABLE_FUNCTION",
      input: null,
      end_kind: "COMPLETED",
      end_cause: { kind: "NONE" },
      outcome: { kind: "VALUE", value: null },
      ended_at: "2026-06-15T10:05:00.123456Z",
      end_request: { kind: "NOT_REQUESTED" },
    });

    const step = fromWireJsonValue(h.stepEndHookInput(anyJson), {
      end_hook_input: 2,
      subject: "STEP_END",
      run_id: SAMPLE_WF_UUID,
      step_seq: 1,
      step_state: "SUCCEEDED",
      end_cause: { kind: "NONE" },
      work: { kind: "TASK_RUN", id: SAMPLE_CHILD_UUID, superseded_attempts: 0 },
      input: null,
      outcome: { kind: "VALUE", value: null },
      ended_at: "2026-06-15T10:05:00.123456Z",
    });

    for (const ended of [outcome, run.end, step.end]) {
      assert.equal(ended.kind, "COMPLETED");
      assert.equal(ended.kind === "COMPLETED" ? ended.value : undefined, null);
    }
  });

  it("refuses an end hook input text of another format version or of the other subject", () => {
    assert.throws(
      () => fromWireJsonValue(h.runEndHookInput(orderWf), { end_hook_input: 1, subject: "RUN_END" }),
      SchemaRefused,
    );
    assert.throws(
      () => fromWireJsonValue(h.stepEndHookInput(orderWf), { end_hook_input: 2, subject: "RUN_END" }),
      SchemaRefused,
    );
  });

  it("refuses an unknown end kind as a defect with its subject and text, and a missing run hook end_kind as a malformed input", () => {
    const runHookSchema = h.runEndHookInput(orderWf);
    const endedAt = "2026-06-15T10:05:00.123456Z";

    const fields = {
      end_hook_input: 2,
      subject: "RUN_END",
      run_id: SAMPLE_WF_UUID,
      form: "DURABLE_FUNCTION",
      workflow_name: "order_wf",
      workflow_version: 1,
      input: { orderId: "ord-99" },
      end_cause: { kind: "NONE" },
      outcome: { kind: "VALUE", value: { receiptId: "rcpt-99" } },
      ended_at: endedAt,
      end_request: { kind: "NOT_REQUESTED" },
    };

    assert.throws(
      () => fromWireJsonValue(runHookSchema, { ...fields, end_kind: "SIDEWAYS" }),
      { name: "PerennialDefect", subject: "RunEndHookInput" },
    );
    assert.throws(
      () => fromWireJsonValue(runHookSchema, fields),
      SchemaRefused,
    );
    assert.throws(
      () => runEndKindOf("SIDEWAYS", "wire.step"),
      { name: "PerennialDefect", subject: "wire.step" },
    );
    assert.equal(runEndKindOf("DEADLINE_PASSED", "wire.step"), "DEADLINE_PASSED");
  });
});

describe("the unmet end join of a failed child graph, as the core writes it", () => {
  it("reads the members that did not complete and how many from the data of the error object", () => {
    const wfOutcomeSchema = h.nodeOutcome(
      defineDurableFunction({
        name: "unmet_join_wf",
        version: 1,
        input: h.none(),
        output: h.int(),
        execution: "SHARED_ASYNC",
        queue: Queue("default", { priority: 1 }),
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(1),
      }),
    );

    const outcome = fromWireJsonValue(wfOutcomeSchema, {
      kind: "err",
      code: "END_JOIN_NOT_MET",
      message: "end join not met (1 members did not complete)",
      data: { not_completed_node_ids: ["only"], total_not_completed: 1, primary_error_code: null, primary_error_message: null },
      ended_at: "2026-06-15T12:30:45.000000Z",
      cancel_cause: null,
      deadline_cause: null,
    }) as unknown as {
      readonly kind: string;
      readonly reason: { readonly kind: string; readonly notCompleted: readonly string[]; readonly total: number };
    };

    assert.equal(outcome.kind, "NOT_COMPLETED");
    assert.equal(outcome.reason.kind, "END_JOIN_NOT_MET");
    assert.deepEqual(outcome.reason.notCompleted, ["only"]);
    assert.equal(outcome.reason.total, 1);
  });
});

describe("a node that has not ended, as the core writes it", () => {
  it("is a NODE_NOT_ENDED outcome that names the node", () => {
    const task = defineTask({
      name: "not_ended_task",
      input: h.none(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue: Queue("default", { priority: 1 }),
      timeout: Duration.seconds(5),
      retry: Retry.none(),
      retention: Retention.days(1),
    });

    const outcome = fromWireJsonValue(h.nodeOutcome(task), { kind: "not_ended", node_id: "slow" }) as unknown as {
      readonly kind: string;
      readonly node: string;
    };

    assert.equal(outcome.kind, "NODE_NOT_ENDED");
    assert.equal(outcome.node, "slow");
  });

  it("with no node name is refused as a missing member", () => {
    const task = defineTask({
      name: "not_ended_task_two",
      input: h.none(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      queue: Queue("default", { priority: 1 }),
      timeout: Duration.seconds(5),
      retry: Retry.none(),
      retention: Retention.days(1),
    });

    assert.throws(() => fromWireJsonValue(h.nodeOutcome(task), { kind: "not_ended" }), SchemaRefused);
  });
});

describe("h.object refuses an input member that its schema does not name", () => {
  const schema = h.object({ a: h.int(), note: h.optional(h.string()) });

  it("a value with an unnamed member does not fit, and names the place of the member", () => {
    const result = toWireJsonValueResult(schema, { a: 1, extra: 2 });

    assert.equal(result.ok, false);
    assert.ok(!result.ok && result.error.kind === "VALUE_DOES_NOT_FIT" && result.error.message.startsWith("$[entry 1]: "));
  });

  it("a value with exactly the named members fits, and an absent optional member fits", () => {
    assert.deepEqual(toWireJsonValueResult(schema, { a: 1 }), { ok: true, value: { a: 1, note: null } });
    assert.deepEqual(toWireJsonValueResult(schema, { a: 1, note: "x" }), { ok: true, value: { a: 1, note: "x" } });
  });

  it("an unnamed member of a nested object is refused with its path", () => {
    const nested = h.object({ inner: h.object({ n: h.int() }) });
    const result = toWireJsonValueResult(nested, { inner: { n: 1, m: 2 } });

    assert.ok(!result.ok && result.error.message.startsWith("$.inner[entry 1]: "));
  });

  it("a decoded value with an unnamed member does not fit, and names the place of the member", () => {
    const result = fromWireJsonValueResult(schema, { a: 1, extra: 2 });

    assert.equal(result.ok, false);
    assert.ok(!result.ok && result.error.kind === "VALUE_DOES_NOT_FIT" && result.error.message.startsWith("$[entry 1]: "));
  });

  it("a decoded value with exactly the named members fits", () => {
    assert.deepEqual(fromWireJsonValueResult(schema, { a: 1 }), { ok: true, value: { a: 1 } });
    assert.deepEqual(fromWireJsonValueResult(schema, { a: 1, note: "x" }), { ok: true, value: { a: 1, note: "x" } });
  });
});
