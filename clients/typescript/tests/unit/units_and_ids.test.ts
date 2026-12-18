import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { describe, it } from "node:test";

import { HorsiesDefect } from "../../horsies/src/defect.ts";

import {
  ChangeToken,
  DeferredCall,
  defineDurableFunction,
  defineTask,
  Duration,
  FeedPosition,
  h,
  parseLostCall,
  PageCursor,
  QuarantineId,
  Queue,
  Retention,
  Retry,
  TaskRunId,
  TaskRunRef,
  WorkerId,
  WorkflowRunId,
  DurableRunRef,
  GraphRunRef,
} from "../../horsies/src/index.ts";
import { getAddon, unwrapSync } from "../../horsies/src/v9/bridge.ts";
import {
  durationFromMicros,
  durationToMicros,
  DurationNotWholeMicroseconds,
} from "../../horsies/src/v9/units.ts";

const SAMPLE_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";
const CHECKSUM_DOMAIN = Buffer.from("horsies.text_form.v1\0", "utf8");

function encodeOpaqueTextForm(
  prefix: string,
  version: number,
  kindByte: number,
  payload: Uint8Array,
): string {
  const headerAndPayload = Buffer.concat([Buffer.from([version, kindByte]), Buffer.from(payload)]);
  const digest = createHash("sha256").update(CHECKSUM_DOMAIN).update(headerAndPayload).digest();
  const envelope = Buffer.concat([headerAndPayload, digest.subarray(0, 4)]);

  return `${prefix}${envelope.toString("base64url")}`;
}

describe("Duration unit constructors and validation", () => {
  it("constructs frozen Duration values for milliseconds, seconds, minutes, hours, and days", () => {
    const zero = Duration.milliseconds(0);
    const ms = Duration.milliseconds(250);
    const sec = Duration.seconds(5);
    const halfSec = Duration.seconds(1.5);
    const min = Duration.minutes(2);
    const hr = Duration.hours(1);
    const day = Duration.days(7);

    assert.equal(zero.microseconds, 0);
    assert.equal(ms.microseconds, 250_000);
    assert.equal(sec.microseconds, 5_000_000);
    assert.equal(halfSec.microseconds, 1_500_000);
    assert.equal(min.microseconds, 120_000_000);
    assert.equal(hr.microseconds, 3_600_000_000);
    assert.equal(day.microseconds, 604_800_000_000);
    assert.ok(Object.isFrozen(sec));

    assert.equal(durationToMicros(sec, "input"), 5_000_000);
    assert.equal(durationFromMicros(42_999).microseconds, 42_999);
    assert.equal(durationToMicros(durationFromMicros(42_999), "input"), 42_999);
  });

  it("holds a length with a part below one millisecond as whole microseconds", () => {
    assert.equal(durationToMicros(Duration.milliseconds(1.5), "input"), 1_500);
    assert.equal(durationToMicros(Duration.milliseconds(0.1), "input"), 100);
    assert.equal(Duration.milliseconds(1.5).microseconds, 1_500);
  });

  it("answers a part below one microsecond with DURATION_NOT_WHOLE_MICROSECONDS, not a defect", () => {
    const fine = Duration.milliseconds(0.0005);

    assert.throws(
      () => durationToMicros(fine, "input"),
      (error: Error) =>
        error instanceof DurationNotWholeMicroseconds &&
        error.code === "DURATION_NOT_WHOLE_MICROSECONDS" &&
        error.field === "input" &&
        !(error instanceof HorsiesDefect),
    );
  });

  it("a non-finite value is a HorsiesDefect", () => {
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      assert.throws(() => Duration.milliseconds(bad), HorsiesDefect);
      assert.throws(() => Duration.seconds(bad), HorsiesDefect);
      assert.throws(() => Duration.minutes(bad), HorsiesDefect);
      assert.throws(() => Duration.hours(bad), HorsiesDefect);
      assert.throws(() => Duration.days(bad), HorsiesDefect);
    }
  });

  it("builds a length with a part below one microsecond without a defect", () => {
    assert.doesNotThrow(() => Duration.microseconds(1.5));
    assert.doesNotThrow(() => Duration.microseconds(-0.25));
    assert.doesNotThrow(() => Duration.milliseconds(-0.0005));
    assert.doesNotThrow(() => Duration.seconds(0.0000005));
    assert.equal(Duration.microseconds(7).microseconds, 7);
  });

  it("a value outside the safe integer microsecond range is a HorsiesDefect", () => {
    assert.throws(() => Duration.microseconds(Number.MAX_SAFE_INTEGER + 1), HorsiesDefect);
    assert.throws(() => Duration.microseconds(-(Number.MAX_SAFE_INTEGER + 1)), HorsiesDefect);
    assert.throws(() => Duration.days(1e12), HorsiesDefect);
  });

  it("preserves negative whole-millisecond durations so call/check boundaries can refuse them", () => {
    const negMs = Duration.milliseconds(-1);
    const negSec = Duration.seconds(-5);

    assert.equal(negMs.microseconds, -1_000);
    assert.equal(negSec.microseconds, -5_000_000);
  });
});

describe("opaque text IDs, parsers, and refs via native bridge", () => {
  const addon = getAddon();

  const formattedTaskRunId = unwrapSync("formatTaskRunId", () =>
    addon.formatTaskRunId(SAMPLE_UUID),
  ).value!;

  const formattedWorkflowRunId = unwrapSync("formatWorkflowRunId", () =>
    addon.formatWorkflowRunId(SAMPLE_UUID),
  ).value!;

  const formattedQuarantineId = unwrapSync("formatQuarantineId", () =>
    addon.formatQuarantineId(42n, SAMPLE_UUID),
  ).value!;

  const formattedQuarantineIdNoRun = unwrapSync("formatQuarantineId", () =>
    addon.formatQuarantineId(7n, null),
  ).value!;

  const formattedWorkerId = unwrapSync("formatWorkerId", () => addon.formatWorkerId(17)).value!;

  const formattedFeedPosEvent = unwrapSync("formatFeedPosition", () =>
    addon.formatFeedPosition("EVENT", 100n, 3),
  ).value!;

  const formattedFeedPosEnd = unwrapSync("formatFeedPosition", () =>
    addon.formatFeedPosition("END_OF_GROUP", 100n, 0),
  ).value!;

  const sampleChangeToken = encodeOpaqueTextForm("ct_", 1, 6, Uint8Array.from([1, 2, 3, 4]));
  const samplePageCursor = encodeOpaqueTextForm("pc_", 1, 7, Uint8Array.from([5, 6, 7, 8]));
  const sampleDeferredCall = encodeOpaqueTextForm("dc_", 1, 8, Uint8Array.from([9, 10, 11]));

  const sampleOutcomeUnknownTaskSend = encodeOpaqueTextForm(
    "ou_",
    2,
    9,
    Uint8Array.from([1, 0xaa, 0xbb]),
  );

  const sampleOutcomeUnknownWorkflowStart = encodeOpaqueTextForm(
    "ou_",
    2,
    9,
    Uint8Array.from([3, 0xcc, 0xdd]),
  );

  it("round-trips TaskRunId and rejects malformed or wrong-kind text", () => {
    assert.ok(formattedTaskRunId.startsWith("tr_"));
    const parsed = TaskRunId.parse(formattedTaskRunId);

    assert.equal(parsed.kind, "OK");
    assert.equal(parsed.value.kind, "TASK_RUN_ID");
    assert.equal(parsed.value.toText(), formattedTaskRunId);

    const malformed = TaskRunId.parse("tr_not_valid!!!");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.kind, "INVALID_CALL");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = TaskRunId.parse(formattedWorkflowRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.kind, "INVALID_CALL");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips WorkflowRunId and rejects malformed or wrong-kind text", () => {
    assert.ok(formattedWorkflowRunId.startsWith("wr_"));
    const parsed = WorkflowRunId.parse(formattedWorkflowRunId);

    assert.equal(parsed.kind, "OK");
    assert.equal(parsed.value.kind, "WORKFLOW_RUN_ID");
    assert.equal(parsed.value.toText(), formattedWorkflowRunId);

    const malformed = WorkflowRunId.parse("not-a-workflow-id");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = WorkflowRunId.parse(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips QuarantineId (with and without workflow run) and rejects malformed/wrong kind", () => {
    assert.ok(formattedQuarantineId.startsWith("qr_"));
    assert.ok(formattedQuarantineIdNoRun.startsWith("qr_"));

    const p1 = QuarantineId.parse(formattedQuarantineId);

    assert.equal(p1.kind, "OK");
    assert.equal(p1.value.toText(), formattedQuarantineId);

    const p2 = QuarantineId.parse(formattedQuarantineIdNoRun);

    assert.equal(p2.kind, "OK");
    assert.equal(p2.value.toText(), formattedQuarantineIdNoRun);

    const malformed = QuarantineId.parse("qr_bad");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = QuarantineId.parse(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips WorkerId and rejects malformed or wrong-kind text", () => {
    assert.ok(formattedWorkerId.startsWith("wk_"));
    const parsed = WorkerId.parse(formattedWorkerId);

    assert.equal(parsed.kind, "OK");
    assert.equal(parsed.value.toText(), formattedWorkerId);

    const malformed = WorkerId.parse("wk_!!!");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = WorkerId.parse(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips FeedPosition (EVENT and END_OF_GROUP) and rejects malformed/wrong kind", () => {
    assert.ok(formattedFeedPosEvent.startsWith("fp_"));
    assert.ok(formattedFeedPosEnd.startsWith("fp_"));

    const p1 = FeedPosition.parse(formattedFeedPosEvent);

    assert.equal(p1.kind, "OK");
    assert.equal(p1.value.toText(), formattedFeedPosEvent);

    const p2 = FeedPosition.parse(formattedFeedPosEnd);

    assert.equal(p2.kind, "OK");
    assert.equal(p2.value.toText(), formattedFeedPosEnd);

    const malformed = FeedPosition.parse("fp_corrupt");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = FeedPosition.parse(formattedWorkerId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips ChangeToken and rejects malformed or wrong-kind text", () => {
    const parsed = ChangeToken.parse(sampleChangeToken);

    assert.equal(parsed.kind, "OK");
    assert.equal(parsed.value.toText(), sampleChangeToken);

    const malformed = ChangeToken.parse("ct_broken");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = ChangeToken.parse(samplePageCursor);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips PageCursor and rejects malformed or wrong-kind text", () => {
    const parsed = PageCursor.parse(samplePageCursor);

    assert.equal(parsed.kind, "OK");
    assert.equal(parsed.value.toText(), samplePageCursor);

    const malformed = PageCursor.parse("pc_broken");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = PageCursor.parse(sampleChangeToken);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips DeferredCall and rejects malformed or wrong-kind text", () => {
    const parsed = DeferredCall.parse(sampleDeferredCall);

    assert.equal(parsed.kind, "OK");
    assert.throws(() => parsed.value.kind, /names no verb/);
    assert.equal(parsed.value.toText(), sampleDeferredCall);

    const malformed = DeferredCall.parse("dc_broken");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = DeferredCall.parse(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("round-trips parseLostCall and typed parseLostSend / parseLostStart subtag checks", () => {
    const parsed = parseLostCall(sampleOutcomeUnknownTaskSend);

    assert.equal(parsed.kind, "OK");
    assert.equal(parsed.value.kind, "MAYBE_SENT");
    assert.equal(parsed.value.reason.retry, "ONLY_AS_REPEAT");
    assert.equal(parsed.value.toText(), sampleOutcomeUnknownTaskSend);

    const badSubtag = parseLostCall(
      encodeOpaqueTextForm("ou_", 2, 9, Uint8Array.from([99])),
    );

    assert.equal(badSubtag.kind, "ERR");
    assert.equal(badSubtag.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = parseLostCall(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");

    const queue = Queue("default", { priority: 1 });

    const taskDef = defineTask({
      name: "demo_task",
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: queue,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const wfDef = defineDurableFunction({
      name: "demo_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", queue: queue,
      deadline: Duration.minutes(5),
      retention: Retention.days(7),
    });

    const lostSendOk = taskDef.parseLostSend(sampleOutcomeUnknownTaskSend);

    assert.equal(lostSendOk.kind, "OK");
    assert.equal(lostSendOk.value.toText(), sampleOutcomeUnknownTaskSend);

    const lostSendWrongSubtag = taskDef.parseLostSend(sampleOutcomeUnknownWorkflowStart);

    assert.equal(lostSendWrongSubtag.kind, "ERR");
    assert.equal(lostSendWrongSubtag.error.code, "TEXT_OF_ANOTHER_KIND");

    const lostStartOk = wfDef.parseLostStart(sampleOutcomeUnknownWorkflowStart);

    assert.equal(lostStartOk.kind, "OK");
    assert.equal(lostStartOk.value.toText(), sampleOutcomeUnknownWorkflowStart);

    const lostStartWrongSubtag = wfDef.parseLostStart(sampleOutcomeUnknownTaskSend);

    assert.equal(lostStartWrongSubtag.kind, "ERR");
    assert.equal(lostStartWrongSubtag.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("constructs untyped and typed TaskRunRef / WorkflowRunRef from parsed IDs", () => {
    const taskId = TaskRunId.parse(formattedTaskRunId);
    const wfId = WorkflowRunId.parse(formattedWorkflowRunId);

    assert.equal(taskId.kind, "OK");
    assert.equal(wfId.kind, "OK");

    const untypedTaskRef = TaskRunRef.ofId(taskId.value);

    assert.equal(untypedTaskRef.id.toText(), formattedTaskRunId);
    assert.throws(() => untypedTaskRef.taskName, /a ref from an id carries no task name/u);

    const untypedWfRef = DurableRunRef.ofId(wfId.value);
    const untypedGraphRef = GraphRunRef.ofId(wfId.value);

    assert.equal(untypedWfRef.form, "DURABLE_FUNCTION");
    assert.equal(untypedGraphRef.form, "GRAPH");

    assert.equal(untypedWfRef.id.toText(), formattedWorkflowRunId);
    assert.throws(() => untypedWfRef.workflowName, /a ref from an id carries no workflow name/u);
    assert.throws(() => untypedWfRef.workflowVersion, /a ref from an id carries no workflow version/u);

    const queue = Queue("default", { priority: 1 });

    const taskDef = defineTask({
      name: "ref_task",
      input: h.string(), output: h.int(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: queue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(1),
    });

    const wfDef = defineDurableFunction({
      name: "ref_wf",
      version: 3,
      input: h.string(), output: h.int(),
      execution: "SHARED_ASYNC", queue: queue,
      deadline: Duration.minutes(5),
      retention: Retention.days(1),
    });

    const typedTaskRef = taskDef.ref(taskId.value);

    assert.equal(typedTaskRef.id.toText(), formattedTaskRunId);
    assert.equal(typedTaskRef.taskName, "ref_task");

    const typedWfRef = wfDef.ref(wfId.value);

    assert.equal(typedWfRef.id.toText(), formattedWorkflowRunId);
    assert.equal(typedWfRef.workflowName, "ref_wf");
    assert.equal(typedWfRef.workflowVersion, 3);
  });
});
