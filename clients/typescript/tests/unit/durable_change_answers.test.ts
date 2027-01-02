// What a wait of a durable function on another run answers (`ChangeOf`): the end of a run by a typed ref and by an id
// alone, and the token and the count of skipped changes of a state or a published value. A scripted core gives the wire
// answers. The text form of a token needs the addon: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { WireJson, WireJsonObject, WireSlot } from "../../perennial/src/_catalog/wire_common.ts";
import { ChangeOf } from "../../perennial/src/engine/context.ts";
import { defineDurableFunction, defineError, definePublishedValue, defineTask, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { ChangeToken, DurableRunRef, makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid, TaskRunRef } from "../../perennial/src/engine/ids.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { scriptedContext, storedPlain } from "../support/fake_durable_core.ts";
import type { ScriptedAnswer, WireFields } from "../support/fake_durable_core.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const OTHER_RUN_UUID = "01990000-0000-7000-8000-000000000002";
const ENDED_AT = 1_765_800_000_000_001;
const VALUE_NAME_ID = 7;
const BOUND = { until: Duration.hours(1) } as const;

const DECLINED = defineError("DECLINED", h.object({ note: h.string() }));
const STAGE = definePublishedValue({ name: "stage", value: h.int() });

const charge = defineTask({
  name: "charge",
  input: h.object({ amount: h.int() }),
  output: h.int(),
  errors: [DECLINED],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
  published: [STAGE],
});

const settle = defineDurableFunction({
  name: "settle",
  version: 1,
  input: h.object({ amount: h.int() }),
  output: h.int(),
  errors: [DECLINED],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
  published: [STAGE],
});

const RETURNED_OUTCOME = {
  v: 1,
  kind: "FAILED_OUTCOME",
  outcome: "NOT_SENT",
  code: "INPUT_REFUSED",
  message: "$: expected safe integer",
  data_text: null,
  ended_at_micros: null,
  cause: null,
};

/** The wait answer in which member 0 observed `fact`. */
function observed(fact: (slot: (text: string) => WireSlot) => WireJsonObject): ScriptedAnswer {
  return (slot) => ({ kind: "changed", member: 0, answer: { kind: "observed", fact: fact(slot) } });
}

function taskFailed(code: string, data: WireJson | undefined): ScriptedAnswer {
  return observed((slot) => ({
    kind: "task_ended",
    outcome: "FAILED",
    ended_at: ENDED_AT,
    cancel_cause: null,
    deadline_cause: null,
    failure: {
      error_code: code,
      message: { kind: "given", text: `the text of ${code}` },
      stored_error_data: data === undefined ? null : slot(storedPlain(data)),
    },
    stored_result: null,
    codec_root: { kind: "task_run", id: RUN_UUID },
  }));
}

function workflowFailed(code: string, data: WireJson | undefined): ScriptedAnswer {
  return observed((slot) => ({
    kind: "workflow_ended",
    state: "FAILED",
    ended_at: ENDED_AT,
    cancel_cause: null,
    deadline_cause: null,
    failure: { error_code: code, message: { kind: "given", text: `the text of ${code}` } },
    stored_result: data === undefined ? null : slot(storedPlain(data)),
    codec_root: RUN_UUID,
  }));
}

type Member = Parameters<ReturnType<typeof scriptedContext>["ctx"]["wait"]>[0];

/** The answer of the member of a wait, as plain fields. `TIME_REACHED` fails the test. */
function answerFields(answer: unknown): WireFields {
  // SAFETY: an answer is an object of named fields; a test reads them one by one.
  const fields = answer as WireFields;

  assert.notEqual(fields["kind"], "TIME_REACHED", "the wait got no answer of its member");

  return fields;
}

/** The answer of the member of a `wait` whose core gives `answer`, as plain fields. */
async function answerOf(member: Member, answer: ScriptedAnswer): Promise<WireFields> {
  return answerFields(await scriptedContext("watcher", answer).ctx.wait(member, BOUND));
}

function reasonOf(answer: WireFields): WireFields {
  assert.equal(answer["kind"], "NOT_COMPLETED", JSON.stringify(answer));

  // SAFETY: `NOT_COMPLETED` carries its reason as an object.
  return answer["reason"] as WireFields;
}

const taskRun = charge.ref(makeTaskRunIdFromUuid(RUN_UUID));
const taskById = TaskRunRef.ofId(taskRun.id);
const flowRun = settle.ref(makeWorkflowRunIdFromUuid(RUN_UUID));
const flowById = DurableRunRef.ofId(flowRun.id);

describe("the end of a failed run that a durable function waits for", () => {
  for (const [name, member, failed] of [
    ["a task run by its typed ref", ChangeOf.end(taskRun), taskFailed],
    ["a task run by its id alone", ChangeOf.end(taskById), taskFailed],
    ["a durable function run by its typed ref", ChangeOf.end(flowRun), workflowFailed],
    ["a durable function run by its id alone", ChangeOf.end(flowById), workflowFailed],
  ] as const) {
    test(`${name} that returned a failed outcome answers FAILED_OUTCOME_RETURNED with its cause`, async () => {
      const reason = reasonOf(await answerOf(member, failed("FAILED_OUTCOME_RETURNED", RETURNED_OUTCOME)));

      assert.equal(reason["kind"], "FAILED_OUTCOME_RETURNED");
      assert.deepEqual(reason["cause"], { kind: "FAILED_OUTCOME", code: "INPUT_REFUSED", detail: "$: expected safe integer" });
    });

    test(`${name} that failed with a cause of Perennial answers BUILT_IN_FAILURE`, async () => {
      const reason = reasonOf(await answerOf(member, failed("UNHANDLED_EXCEPTION", undefined)));

      assert.deepEqual([reason["kind"], reason["code"], reason["detail"]], ["BUILT_IN_FAILURE", "UNHANDLED_EXCEPTION", "the text of UNHANDLED_EXCEPTION"]);
    });
  }

  for (const [name, member, failed] of [
    ["a task run", ChangeOf.end(taskById), taskFailed],
    ["a durable function run", ChangeOf.end(flowById), workflowFailed],
  ] as const) {
    test(`${name} by its id alone that ended with a declared error answers ENCODED_ERROR with its code and data`, async () => {
      const answer = await answerOf(member, failed("DECLINED", { note: "no" }));

      assert.equal(answer["kind"], "ENCODED_ERROR", JSON.stringify(answer));
      assert.equal(answer["code"], "DECLINED");
      assert.equal((answer["data"] as { readonly text?: string } | undefined)?.text, '{"note":"no"}');
    });
  }

  for (const [name, member, failed] of [
    ["a task run", ChangeOf.end(taskRun), taskFailed],
    ["a durable function run", ChangeOf.end(flowRun), workflowFailed],
  ] as const) {
    test(`${name} by its typed ref that ended with a declared error answers the error with its fields`, async () => {
      const answer = await answerOf(member, failed("DECLINED", { note: "no" }));

      assert.deepEqual([answer["kind"], answer["note"]], ["DECLINED", "no"]);
    });
  }
});

function publishedFact(kind: "workflow_published" | "task_published", publishCount: number): ScriptedAnswer {
  return observed((slot) => ({
    kind,
    publish_count: publishCount,
    value_name_id: VALUE_NAME_ID,
    stored_value: slot(storedPlain(41)),
    ...(kind === "workflow_published" ? { step_seq: 3, codec_role: "PUBLISHED_VALUE", codec_root: RUN_UUID } : { codec_root: { kind: "task_run", id: RUN_UUID } }),
  }));
}

/** The `after` member of the change member that the first call of `calls` holds. */
function afterOnWire(calls: readonly WireFields[]): unknown {
  const call = calls[0] as { readonly members: readonly { readonly member: { readonly after: unknown } }[] } | undefined;

  return call?.members[0]?.member.after;
}

describe("the token of a published value that a wait of a durable function saw", () => {
  for (const [name, ref, kind] of [
    ["a durable function run", flowRun, "workflow_published"],
    ["a task run", taskRun, "task_published"],
  ] as const) {
    test(`${name}: the token has the text form of a change token, and the next wait takes it back`, async () => {
      const seen = await answerOf(ChangeOf.published(ref, STAGE), publishedFact(kind, 3));

      assert.deepEqual([seen["kind"], seen["value"], seen["skipped"]], ["SEEN", 41, 0]);

      const text = (seen["token"] as ChangeToken).toText();
      const parsed = ChangeToken.parse(text);

      assert.equal(parsed.kind, "OK", text);

      if (parsed.kind !== "OK") {
        return;
      }

      const next = scriptedContext("watcher", publishedFact(kind, 6));
      const again = answerFields(await next.ctx.wait(ChangeOf.published(ref, STAGE, parsed.value), BOUND));

      assert.deepEqual(afterOnWire(next.calls), { kind: "token", token: text });
      assert.equal(again["skipped"], 2);
    });
  }

  test("a token of another run goes to the core as it is, and its refusal answers TOKEN_OF_ANOTHER_RUN with the cause", async () => {
    const other = settle.ref(makeWorkflowRunIdFromUuid(OTHER_RUN_UUID));
    const seen = await answerOf(ChangeOf.published(other, STAGE), publishedFact("workflow_published", 3));
    const token = seen["token"] as ChangeToken;
    const refused: ScriptedAnswer = () => ({ kind: "changed", member: 0, answer: { kind: "refused", refusal: { kind: "token_of_another_run", cause: "ANOTHER_RUN" } } });
    const crossed = scriptedContext("watcher", refused);
    const answer = answerFields(await crossed.ctx.wait(ChangeOf.published(flowRun, STAGE, token), BOUND));

    assert.deepEqual(afterOnWire(crossed.calls), { kind: "token", token: token.toText() });
    assert.equal(answer["kind"], "NOT_READ", JSON.stringify(answer));

    // SAFETY: `NOT_READ` carries its reason as an object.
    const reason = answer["reason"] as WireFields;

    assert.deepEqual([reason["kind"], reason["detail"]], ["TOKEN_OF_ANOTHER_RUN", "the change token belongs to another run"]);
  });
});
