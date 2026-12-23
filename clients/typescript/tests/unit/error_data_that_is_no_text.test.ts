// The stored data of an error that is no UTF-8 text: a value codec of the app that has another key gives such bytes. A
// reader that knows no declaration of the error gives the data as text, so these bytes are a failure of the read with its
// reason, never a defect. Needs the addon for the ids: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { ReadAttemptsAnsAttemptsItem } from "../../horsies/src/_catalog/wire_ops.ts";
import { decodeAttemptEnd } from "../../horsies/src/engine/app.ts";
import { ChangeOf, UnreadableRecordSignal } from "../../horsies/src/engine/context.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../horsies/src/engine/ids.ts";
import { Duration } from "../../horsies/src/engine/units.ts";
import { DurableRunRef, TaskRunRef } from "../../horsies/src/index.ts";
import type { ValueCodec } from "../../horsies/src/index.ts";
import { scriptedContextWith } from "../support/fake_durable_core.ts";
import type { ScriptedAnswer } from "../support/fake_durable_core.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const ENDED_AT = 1_765_800_000_000_000;

/** 0xff starts no UTF-8 sequence. */
const NO_TEXT = new Uint8Array([0xff, 0xfe]);

/** The text of a stored value that a value codec wrote. */
const SEALED = "\u0001sealed";

type Member = Parameters<ReturnType<typeof scriptedContextWith>["ctx"]["waitFirst"]>[0][number];

const codecWithAnotherKey: ValueCodec = {
  encode: (data) => data,
  decode: () => NO_TEXT,
};

function failedAttempt(errorData: ReadAttemptsAnsAttemptsItem["errorData"]): ReadAttemptsAnsAttemptsItem {
  return {
    attempt: 1,
    status: { kind: "final", end: "FAILED" },
    claims: 1,
    workerId: 1,
    claimedAt: ENDED_AT - 2_000_000,
    beganAt: ENDED_AT - 1_000_000,
    endedAt: ENDED_AT,
    retryDueAt: null,
    endedBy: "WORKER",
    endedHow: null,
    exitKind: null,
    exitValue: null,
    cause: { kind: "declared_error", error: { code: "DECLINED" } },
    errorCode: "DECLINED",
    errorMessage: null,
    errorData,
  };
}

/** The answer of a wait in which the one member saw a run that ended with the error `DECLINED` and sealed data. */
function failedRun(kind: "task_ended" | "workflow_ended"): ScriptedAnswer {
  const ended = { ended_at: ENDED_AT, cancel_cause: null, deadline_cause: null } as const;
  const failure = { error_code: "DECLINED", message: { kind: "not_given" } } as const;

  return (slot) => ({
    kind: "changed",
    member: 0,
    answer: {
      kind: "observed",
      fact:
        kind === "task_ended"
          ? { kind, outcome: "FAILED", ...ended, failure: { ...failure, stored_error_data: slot(SEALED) }, stored_result: null, codec_root: { kind: "task_run", id: RUN_UUID } }
          : { kind, state: "FAILED", ...ended, failure, stored_result: slot(SEALED), codec_root: RUN_UUID },
    },
  });
}

describe("error data that is no UTF-8 text", () => {
  test("of an attempt: the read of the attempts fails with the place of the first bad byte", () => {
    const end = decodeAttemptEnd(failedAttempt({ kind: "decoded", value: NO_TEXT }));

    assert.equal(end.ok, false);
    assert.match(end.ok ? "" : end.error.message, /not UTF-8 at byte offset 0/u);
  });

  test("beside it: text, erased data and no data of an attempt give the error with its code", () => {
    const dataOf = (errorData: ReadAttemptsAnsAttemptsItem["errorData"]): unknown => {
      const end = decodeAttemptEnd(failedAttempt(errorData));

      return end.ok && end.value.kind === "ATTEMPT_FAILED" ? [end.value.error.code, end.value.error.data] : end;
    };

    const text = new TextEncoder().encode('{"cents":5}');
    const erased = { role: "ERROR_DATA", root: { kind: "task_run", id: RUN_UUID } } as const;

    assert.deepEqual(dataOf({ kind: "decoded", value: text }), ["DECLINED", { text: '{"cents":5}', sizeBytes: 11 }]);
    assert.deepEqual(dataOf({ kind: "erased", erased }), ["DECLINED", { kind: "ERROR_DATA_ERASED" }]);
    assert.deepEqual(dataOf(null), ["DECLINED", undefined]);
  });

  const members: readonly { readonly name: string; readonly member: Member; readonly kind: "task_ended" | "workflow_ended" }[] = [
    { name: "a task run", member: ChangeOf.end(TaskRunRef.ofId(makeTaskRunIdFromUuid(RUN_UUID))), kind: "task_ended" },
    { name: "a durable function run", member: ChangeOf.end(DurableRunRef.ofId(makeWorkflowRunIdFromUuid(RUN_UUID))), kind: "workflow_ended" },
  ];

  for (const { name, member, kind } of members) {
    test(`of ${name} that a durable function waits for by its id: the wake-up ends as an unreadable record`, async () => {
      const { ctx } = scriptedContextWith({ workflowName: "watcher", valueCodec: codecWithAnotherKey }, failedRun(kind));

      await assert.rejects(ctx.waitFirst([member], { until: Duration.hours(1) }), (thrown: unknown) => {
        assert.ok(thrown instanceof UnreadableRecordSignal, String(thrown));
        assert.equal(thrown.record, "WAIT_ANSWER");
        assert.match(thrown.cause, /DECLINED.*not UTF-8 at byte offset 0/u);

        return true;
      });
    });
  }
});
