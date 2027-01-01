import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { describe, it } from "node:test";

import { PerennialDefect } from "../../perennial/src/defect.ts";

import {
  ChangeToken,
  HeldCall,
  defineDurableFunction,
  defineTask,
  Duration,
  FeedPosition,
  h,
  NOT_KNOWN,
  parseLostCall,
  PageCursor,
  ChildProcessIncidentId,
  QuarantineId,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  TaskRunId,
  TaskRunRef,
  TraceLink,
  WorkerId,
  WorkflowRunId,
  DurableRunRef,
  GraphRunRef,
} from "../../perennial/src/index.ts";
import { waitBoundMicros } from "../../perennial/src/engine/units.ts";
import { getAddon, unwrapSync } from "../../perennial/src/engine/bridge.ts";
import { makeChildProcessIncidentId, makeEncodedValue } from "../../perennial/src/engine/ids.ts";
import { decodeEncodedValue } from "../../perennial/src/engine/schema.ts";
import {
  durationFromMicros,
  durationToMicros,
  DurationNotWholeMicroseconds,
} from "../../perennial/src/engine/units.ts";

const SAMPLE_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";
const CHECKSUM_DOMAIN = Buffer.from("perennial.text_form.v1\0", "utf8");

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
        !(error instanceof PerennialDefect),
    );
  });

  it("a non-finite value is a PerennialDefect", () => {
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      assert.throws(() => Duration.milliseconds(bad), PerennialDefect);
      assert.throws(() => Duration.seconds(bad), PerennialDefect);
      assert.throws(() => Duration.minutes(bad), PerennialDefect);
      assert.throws(() => Duration.hours(bad), PerennialDefect);
      assert.throws(() => Duration.days(bad), PerennialDefect);
    }
  });

  it("builds a length with a part below one microsecond without a defect", () => {
    assert.doesNotThrow(() => Duration.microseconds(1.5));
    assert.doesNotThrow(() => Duration.microseconds(-0.25));
    assert.doesNotThrow(() => Duration.milliseconds(-0.0005));
    assert.doesNotThrow(() => Duration.seconds(0.0000005));
    assert.equal(Duration.microseconds(7).microseconds, 7);
  });

  it("a value outside the safe integer microsecond range is a PerennialDefect", () => {
    assert.throws(() => Duration.microseconds(Number.MAX_SAFE_INTEGER + 1), PerennialDefect);
    assert.throws(() => Duration.microseconds(-(Number.MAX_SAFE_INTEGER + 1)), PerennialDefect);
    assert.throws(() => Duration.days(1e12), PerennialDefect);
  });

  it("preserves negative whole-millisecond durations so call/check boundaries can refuse them", () => {
    const negMs = Duration.milliseconds(-1);
    const negSec = Duration.seconds(-5);

    assert.equal(negMs.microseconds, -1_000);
    assert.equal(negSec.microseconds, -5_000_000);
  });
});

describe("the bound of a wait in microseconds", () => {
  it("rounds a part below one microsecond up", () => {
    assert.equal(waitBoundMicros(Duration.milliseconds(4_999.8734)), 4_999_874);
    assert.equal(waitBoundMicros(Duration.microseconds(0.5)), 1);
  });

  it("keeps a whole number of microseconds and zero", () => {
    assert.equal(waitBoundMicros(Duration.seconds(1.5)), 1_500_000);
    assert.equal(waitBoundMicros(Duration.seconds(0)), 0);
  });
});

describe("encoded-value text without a valid UTF-8 form", () => {
  it("refuses bytes that are not UTF-8 with a defect that names the value and the byte offset", () => {
    assert.throws(
      () => makeEncodedValue(new Uint8Array([0xff, 0x41])),
      (error: Error) =>
        error instanceof PerennialDefect &&
        error.subject === "EncodedValue" &&
        error.cause.includes("byte offset 0") &&
        error.cause.includes("0xff") &&
        error.cause.includes("2 bytes"),
    );
    assert.throws(
      () => makeEncodedValue(new Uint8Array([0x41, 0x80])),
      (error: Error) => error instanceof PerennialDefect && error.cause.includes("byte offset 1"),
    );
    assert.throws(
      () => makeEncodedValue(new Uint8Array([0xe2, 0x82])),
      (error: Error) => error instanceof PerennialDefect && error.cause.includes("byte offset 0"),
    );
    assert.throws(
      () => makeEncodedValue(new Uint8Array([0xed, 0xa0, 0x80])),
      (error: Error) => error instanceof PerennialDefect && error.cause.includes("byte offset 0"),
    );
  });

  it("decodes valid UTF-8 text and keeps its byte size", () => {
    const value = makeEncodedValue(new TextEncoder().encode("Aé😀"));

    assert.equal(value.text, "Aé😀");
    assert.equal(value.sizeBytes, 7);
  });

  it("gives the read's unreadable-record failure for bytes that are not UTF-8", () => {
    const decoded = decodeEncodedValue(new Uint8Array([0x41, 0xff]));

    assert.equal(decoded.ok, false);
    assert.equal(decoded.ok ? "" : decoded.error.kind, "BYTES_NOT_JSON");
    assert.match(decoded.ok ? "" : decoded.error.message, /byte offset 1/u);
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

  // A state-change token as the core writes it (core/store/src/broker/workflow_waits/change.rs `to_bytes`): the workflow run
  // id (16 bytes), the kind 1 (a state change), the count 3 (big-endian i32) and no value name (0).
  const stateChangeTokenBody = Uint8Array.from([
    ...Array.from({ length: 16 }, (_unused, index) => index + 1),
    1,
    0, 0, 0, 3,
    0, 0, 0, 0,
  ]);

  const sampleChangeToken = encodeOpaqueTextForm("ct_", 1, 6, stateChangeTokenBody);
  const samplePageCursor = encodeOpaqueTextForm("pc_", 1, 7, Uint8Array.from([5, 6, 7, 8]));
  // The current form of a held call text (version 4) with a storage tag that no storage has, and a newer form.
  const sampleHeldCall = encodeOpaqueTextForm("dc_", 1, 8, Uint8Array.from([4, 99, 1]));
  const newerHeldCall = encodeOpaqueTextForm("dc_", 1, 8, Uint8Array.from([9, 10, 11]));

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

  it("TraceLink.parse reads a template, and a text that is none names the rule that does not hold", () => {
    const template = "https://traces.example.com/t/{trace_id}";
    const link = TraceLink.parse(template);

    assert.equal(link.kind, "OK");
    assert.equal(link.value.toText(), template);

    for (const [text, rule] of [
      ["", "bytes"],
      ["https://traces.example.com/t", "0 times"],
      ["ftp://traces.example.com/{trace_id}", "https:// or http://"],
      ["https:///{trace_id}", "no host"],
    ] as const) {
      const refused = TraceLink.parse(text);

      assert.equal(refused.kind, "ERR");
      assert.equal(refused.error.code, "TEXT_FORM_MALFORMED");
      assert.equal(refused.error.field, "text");
      assert.ok(refused.error.detail?.includes(rule), refused.error.detail);
    }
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

  /** The text of a held call with one run, as the core writes it (`HeldCallRecord::to_text`). */
  function heldCallText(verb: number, storage: number, definition: Uint8Array, callId: string): string {
    const bytesOf = (id: string): Buffer => Buffer.from(id.replaceAll("-", ""), "hex");
    const database = Buffer.from("sales");
    const nameLength = Buffer.alloc(4);

    nameLength.writeUInt32BE(database.length);

    return encodeOpaqueTextForm(
      "dc_",
      1,
      8,
      Buffer.concat([
        Buffer.from([5, storage, verb]),
        nameLength,
        database,
        bytesOf(callId),
        // No transaction id of the caller, then one run in the retention class 7.
        Buffer.from([0, 0, 1, 1]),
        bytesOf("01900000-0000-7000-8000-00000000000a"),
        Buffer.from([0, 7]),
        definition,
      ]),
    );
  }

  const heldCallId = "01900000-0000-7000-8000-00000000000c";
  const taskDefinition = Buffer.concat([Buffer.from([1, 0, 0, 0, 4]), Buffer.from("echo")]);
  const signalTarget = Buffer.from([3]);

  for (const [name, verb, definition, kind] of [
    ["send", 2, taskDefinition, "SEND_KEYED"],
    ["batch", 4, taskDefinition, "SEND_BATCH_KEYED"],
    ["signal", 13, signalTarget, "SIGNAL"],
  ] as const) {
    for (const [database, storage] of [["the Perennial database", 2], ["an app database", 3]] as const) {
      it(`gives the id that the text of a held ${name} of ${database} holds`, () => {
        const parsed = HeldCall.parse(heldCallText(verb, storage, definition, heldCallId));

        assert.equal(parsed.kind, "OK");
        assert.equal(parsed.value.kind, kind);
        assert.equal(parsed.value.id, heldCallId);

        const again = HeldCall.parse(parsed.value.toText());

        assert.equal(again.kind, "OK");
        assert.equal(again.value.id, heldCallId);
      });
    }
  }

  it("refuses a write of the id of a held call", () => {
    const parsed = HeldCall.parse(heldCallText(2, 2, taskDefinition, heldCallId));

    assert.equal(parsed.kind, "OK");
    assert.equal(Reflect.set(parsed.value, "id", "another id"), false);
    assert.equal(parsed.value.id, heldCallId);
  });

  // A held call text names its verb and the definition of its runs, so a text that the core reads comes from a real
  // held call: `tests/integration/caller_tx_and_subsurfaces.test.ts` reads real texts back. A framed text with a made-up
  // payload is refused, and so are a malformed text and a text of another kind.
  it("rejects a made-up, a malformed and a wrong-kind HeldCall text", () => {
    const madeUp = HeldCall.parse(sampleHeldCall);

    assert.equal(madeUp.kind, "ERR");
    assert.equal(madeUp.error.code, "TEXT_FORM_MALFORMED");

    const newer = HeldCall.parse(newerHeldCall);

    assert.equal(newer.kind, "ERR");
    assert.equal(newer.error.code, "TEXT_FROM_NEWER_FORMAT");

    const malformed = HeldCall.parse("dc_broken");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = HeldCall.parse(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  // A text above the bound of its kind is no text that Perennial ever wrote. The core has a code of its own for it, which no
  it("round-trips ChildProcessIncidentId over the whole range of the number, and rejects malformed or wrong-kind text", () => {
    for (const incident of [1n, 9_223_372_036_854_775_807n]) {
      const text = makeChildProcessIncidentId(incident).toText();

      assert.ok(text.startsWith("ci_"));

      const parsed = ChildProcessIncidentId.parse(text);

      assert.equal(parsed.kind, "OK");
      assert.equal(parsed.value.toText(), text);
    }

    assert.notEqual(makeChildProcessIncidentId(9_007_199_254_740_993n).toText(), makeChildProcessIncidentId(9_007_199_254_740_992n).toText());

    const malformed = ChildProcessIncidentId.parse("ci_!!!");

    assert.equal(malformed.kind, "ERR");
    assert.equal(malformed.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = ChildProcessIncidentId.parse(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  // A text above the bound of the present format is no text that Perennial ever wrote. The core has a code of its own for
  // it, which no parse declares: the parse answers that the text is malformed, with the size and the bound. A text of a
  // newer format can be longer, and the parse names the newer format at each size.
  function textOf(prefix: string, version: number, kindByte: number, bodyLength: number): string {
    const header = Buffer.from([version, kindByte, 0]).toString("base64url");

    return `${prefix}${header}${"A".repeat(bodyLength - header.length)}`;
  }

  type Parsed =
    | { readonly kind: "OK" }
    | { readonly kind: "ERR"; readonly error: { readonly code: string; readonly field?: string | undefined; readonly detail: string } };

  const TOO_LONG: readonly (readonly [name: string, parse: (text: string) => Parsed, prefix: string, kindByte: number, bodyLength: number, bound: number])[] = [
    ["TaskRunId", (text) => TaskRunId.parse(text), "tr_", 1, 5_000, 128],
    ["WorkflowRunId", (text) => WorkflowRunId.parse(text), "wr_", 2, 5_000, 128],
    ["QuarantineId", (text) => QuarantineId.parse(text), "qr_", 3, 5_000, 128],
    ["WorkerId", (text) => WorkerId.parse(text), "wk_", 4, 5_000, 64],
    ["ChildProcessIncidentId", (text) => ChildProcessIncidentId.parse(text), "ci_", 10, 5_000, 64],
    ["FeedPosition", (text) => FeedPosition.parse(text), "fp_", 5, 5_000, 64],
    ["ChangeToken", (text) => ChangeToken.parse(text), "ct_", 6, 5_000, 256],
    ["PageCursor", (text) => PageCursor.parse(text), "pc_", 7, 5_000, 1_024],
    ["HeldCall", (text) => HeldCall.parse(text), "dc_", 8, 32_768, 32_768],
  ];

  for (const [name, parse, prefix, kindByte, bodyLength, bound] of TOO_LONG) {
    const size = prefix.length + bodyLength;

    it(`refuses a ${name} text of ${String(size)} bytes as malformed, with its size and its bound`, () => {
      const parsed = parse(textOf(prefix, 1, kindByte, bodyLength));

      assert.ok(parsed.kind === "ERR", "the text was accepted");

      const { error } = parsed;

      assert.deepEqual([error.code, error.field], ["TEXT_FORM_MALFORMED", "text"]);
      assert.match(error.detail, new RegExp(`${String(size)} UTF-8 bytes exceeds maximum of ${String(bound)} bytes`, "u"));
    });

    it(`names the newer format of a ${name} text of ${String(size)} bytes`, () => {
      const parsed = parse(textOf(prefix, 2, kindByte, bodyLength));

      assert.ok(parsed.kind === "ERR", "the text was accepted");

      const { error } = parsed;

      assert.deepEqual([error.code, error.field], ["TEXT_FROM_NEWER_FORMAT", "text"]);
    });
  }

  it("a refusal of a text with a code that its parse does not declare is a defect that names the code", () => {
    // The test gives one function of the addon an answer that no text form has, and puts the function back.
    const addon = getAddon();
    const { parseTaskRunId } = addon;

    addon.parseTaskRunId = () => ({ kind: "value", value: { ok: false, code: "NAME_INVALID", detail: "d" } });

    try {
      assert.throws(() => TaskRunId.parse("tr_x"), { name: "PerennialDefect", message: /NAME_INVALID/u });
    } finally {
      addon.parseTaskRunId = parseTaskRunId;
    }
  });

  // A lost call text names its runs and their definition, so a text that the core reads comes from a real lost
  // reply: `tests/integration/lost_call_parse.test.ts` reads real texts back. These checks need no valid text.
  it("refuses a lost call text with an unknown subtag and a text of another kind", () => {
    const badSubtag = parseLostCall(
      encodeOpaqueTextForm("ou_", 2, 9, Uint8Array.from([99])),
    );

    assert.equal(badSubtag.kind, "ERR");
    assert.equal(badSubtag.error.code, "TEXT_FORM_MALFORMED");

    const wrongKind = parseLostCall(formattedTaskRunId);

    assert.equal(wrongKind.kind, "ERR");
    assert.equal(wrongKind.error.code, "TEXT_OF_ANOTHER_KIND");
  });

  it("constructs untyped and typed TaskRunRef / WorkflowRunRef from parsed IDs", () => {
    const taskId = TaskRunId.parse(formattedTaskRunId);
    const wfId = WorkflowRunId.parse(formattedWorkflowRunId);

    assert.equal(taskId.kind, "OK");
    assert.equal(wfId.kind, "OK");

    const untypedTaskRef = TaskRunRef.ofId(taskId.value);

    assert.equal(untypedTaskRef.id.toText(), formattedTaskRunId);
    assert.equal(untypedTaskRef.taskName, NOT_KNOWN);
    assert.deepEqual(untypedTaskRef.taskName, { kind: "NOT_KNOWN" });

    const untypedWfRef = DurableRunRef.ofId(wfId.value);
    const untypedGraphRef = GraphRunRef.ofId(wfId.value);

    assert.equal(untypedWfRef.form, "DURABLE_FUNCTION");
    assert.equal(untypedGraphRef.form, "GRAPH");

    assert.equal(untypedWfRef.id.toText(), formattedWorkflowRunId);
    assert.equal(untypedWfRef.workflowName, NOT_KNOWN);
    assert.equal(untypedWfRef.workflowVersion, NOT_KNOWN);
    assert.equal(untypedGraphRef.workflowName, NOT_KNOWN);
    assert.equal(untypedGraphRef.workflowVersion, NOT_KNOWN);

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
      deadline: RunDeadline.after(Duration.minutes(5)),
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
