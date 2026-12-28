// An absent fact of the core has its own form: no made-up value takes its place.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { makeInvalidCall } from "../../perennial/src/engine/results.ts";
import { makeEncodedError, makeEncodedValue, makeErrorDataErased } from "../../perennial/src/engine/ids.ts";
import { endReason } from "../../perennial/src/engine/schema.ts";
import { convertWorkflowRunNotice } from "../../perennial/src/engine/subsurfaces.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

describe("an absent fact of the core", () => {
  it("a declared error with no data has no data member, and never the text null", () => {
    const error = makeEncodedError("CARD_DECLINED");

    assert.equal(error.code, "CARD_DECLINED");
    assert.equal("data" in error, false);
  });

  it("a declared error with data has the text of that data", () => {
    const error = makeEncodedError("CARD_DECLINED", makeEncodedValue(new TextEncoder().encode('{"cents":5}')));

    assert.deepEqual(error.data, { text: '{"cents":5}', sizeBytes: 11 });
  });

  it("a declared error with erased data keeps the erased state beside the no-data state", () => {
    const error = makeEncodedError("CARD_DECLINED", makeErrorDataErased());

    assert.deepEqual(error.data, { kind: "ERROR_DATA_ERASED" });
  });

  it("a failure with no message has no detail, and a failure with an empty message keeps it", () => {
    const endedAt = Instant.fromDate(new Date(0));

    assert.equal("detail" in endReason("BUILT_IN_FAILURE", "UNHANDLED_EXCEPTION", undefined, endedAt), false);
    assert.equal(endReason("BUILT_IN_FAILURE", "UNHANDLED_EXCEPTION", "", endedAt).detail, "");
    assert.equal(endReason("BUILT_IN_FAILURE", "UNHANDLED_EXCEPTION", "the worker died", endedAt).detail, "the worker died");
  });

  it("an invalid call that names no field has no field member, and one that names a field keeps it", () => {
    assert.equal("field" in makeInvalidCall("INPUT_REFUSED", "SEND", "bad"), false);
    assert.equal(makeInvalidCall("INPUT_REFUSED", "SEND", "bad", "input").field, "input");
  });
});

describe("the reason of a command that was applied", () => {
  const notice = (reason: { readonly tag: "Absent" } | { readonly tag: "Present"; readonly value: string }): never =>
    // SAFETY: the test builds the decoded notice by hand; the converter reads only these members.
    ({
      tag: "CommandApplied",
      run: "01990000-0000-7000-8000-000000000001",
      eventSeq: 1n,
      action: "CANCEL",
      command: { tag: "NoCommand" },
      reason,
    }) as never;

  it("a command with no reason gives an event with no reason member", () => {
    const event = convertWorkflowRunNotice(notice({ tag: "Absent" }));

    assert.equal(event.kind, "COMMAND_APPLIED_EVENT");
    assert.equal("reason" in event, false);
  });

  it("a command with a reason gives an event with that reason", () => {
    const event = convertWorkflowRunNotice(notice({ tag: "Present", value: "ops" }));

    assert.equal(event.kind === "COMMAND_APPLIED_EVENT" ? event.reason : undefined, "ops");
  });
});
