// A value that a durable function reads back and that does not fit the declared type of the code that runs now: the wake-up
// ends as an unreadable record that names the record, the type and the cause. It is never an answer that the types of the
// call do not list, and never the code raise of the body. A body that catches the signal of the record does not change this
// end. A scripted core gives the wire answers. Needs the addon for the ids: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { WireJsonObject, WireSlot } from "../../perennial/src/_catalog/wire_common.ts";
import { durableBodyAnswer, encodeDurableResultToNativeAnswer } from "../../perennial/src/engine/app.ts";
import type { NativeDurableAnswer } from "../../perennial/src/engine/bridge.ts";
import { ChangeOf, decodeStepOutcome, DurableLedger, PerennialSuspendSignal, UnreadableRecordSignal } from "../../perennial/src/engine/context.ts";
import type { WorkflowContextWithLedger } from "../../perennial/src/engine/context.ts";
import { defineDurableFunction, defineError, definePublishedValue, defineTask, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import type { CodecContext, ValueCodec } from "../../perennial/src/engine/types.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { scriptedContext, scriptedContextWith, storedPlain } from "../support/fake_durable_core.ts";
import type { ScriptedAnswer } from "../support/fake_durable_core.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const ENDED_AT = 1_765_800_000_000_001;
const BOUND = { until: Duration.hours(1) } as const;

const DECLINED = defineError("DECLINED", h.object({ note: h.string() }));
const STAGE = definePublishedValue({ name: "stage", value: h.int() });

const charge = defineTask({
  name: "charge",
  input: h.none(),
  output: h.int(),
  errors: [DECLINED],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
  published: [STAGE],
});

const settle = defineDurableFunction({
  name: "settle",
  version: 1,
  input: h.none(),
  output: h.int(),
  errors: [DECLINED],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
  published: [STAGE],
});

const taskRun = charge.ref(makeTaskRunIdFromUuid(RUN_UUID));
const flowRun = settle.ref(makeWorkflowRunIdFromUuid(RUN_UUID));

type Slot = (text: string) => WireSlot;

/** The wait answer in which the one member observed `fact`. */
function observed(fact: (slot: Slot) => WireJsonObject): ScriptedAnswer {
  return (slot) => ({ kind: "changed", member: 0, answer: { kind: "observed", fact: fact(slot) } });
}

/** The codec root of a task run that is the root of its own tree. */
const TASK_ROOT = { kind: "task_run", id: RUN_UUID } as const;

const NO_CAUSE = { cancel_cause: null, deadline_cause: null, ended_at: ENDED_AT } as const;

const taskPublished = (stored: string): ScriptedAnswer =>
  observed((slot) => ({ kind: "task_published", publish_count: 1, value_name_id: 7, stored_value: slot(stored), codec_root: TASK_ROOT }));

const flowPublished = (stored: string): ScriptedAnswer =>
  observed((slot) => ({
    kind: "workflow_published",
    publish_count: 1,
    value_name_id: 7,
    step_seq: 1,
    codec_role: "PUBLISHED_VALUE",
    codec_root: RUN_UUID,
    stored_value: slot(stored),
  }));

const taskCompleted = (stored: string): ScriptedAnswer =>
  observed((slot) => ({ kind: "task_ended", outcome: "COMPLETED", ...NO_CAUSE, failure: null, stored_result: slot(stored), codec_root: TASK_ROOT }));

const flowCompleted = (stored: string): ScriptedAnswer =>
  observed((slot) => ({
    kind: "workflow_ended",
    state: "COMPLETED",
    ...NO_CAUSE,
    failure: null,
    stored_result: slot(stored),
    codec_root: RUN_UUID,
  }));

const taskFailed = (code: string, stored: string): ScriptedAnswer =>
  observed((slot) => ({
    kind: "task_ended",
    outcome: "FAILED",
    ...NO_CAUSE,
    failure: { error_code: code, message: { kind: "not_given" }, stored_error_data: slot(stored) },
    stored_result: null,
    codec_root: TASK_ROOT,
  }));

const flowFailed = (code: string, stored: string): ScriptedAnswer =>
  observed((slot) => ({
    kind: "workflow_ended",
    state: "FAILED",
    ...NO_CAUSE,
    failure: { error_code: code, message: { kind: "not_given" } },
    stored_result: slot(stored),
    codec_root: RUN_UUID,
  }));

/** The unreadable record that `call` ends the wake-up with, as the three texts that the core gets. `ledger`, the ledger of
 * the body, keeps the same record. */
async function unreadableRecordOf(ledger: DurableLedger, call: Promise<unknown>): Promise<readonly [string, string, string]> {
  try {
    await call;
  } catch (thrown) {
    assert.ok(thrown instanceof UnreadableRecordSignal, String(thrown));
    assert.equal(ledger.endedBy, thrown);

    return [thrown.record, thrown.declaredType, thrown.cause];
  }

  assert.fail("the call gave an answer");
}

const TEXT = storedPlain("three");

describe("a wait of a durable function whose answer does not fit the declared type", () => {
  const cases: readonly (readonly [string, Parameters<WorkflowContextWithLedger["wait"]>[0], ScriptedAnswer, readonly [string, string]])[] = [
    [
      "a published value of a task run",
      ChangeOf.published(taskRun, STAGE),
      taskPublished(TEXT),
      ["int", "the published value of a run does not decode into its declared type: $: expected safe integer"],
    ],
    [
      "a published value of a durable function run",
      ChangeOf.published(flowRun, STAGE),
      flowPublished(TEXT),
      ["int", "the published value of a run does not decode into its declared type: $: expected safe integer"],
    ],
    [
      "the output of a task run",
      ChangeOf.end(taskRun),
      taskCompleted(TEXT),
      ["int", "the stored output of a run does not decode into its declared type: $: expected safe integer"],
    ],
    [
      "the output of a durable function run",
      ChangeOf.end(flowRun),
      flowCompleted(TEXT),
      ["int", "the stored output of a run does not decode into its declared type: $: expected safe integer"],
    ],
    [
      "the data of a declared error of a task run",
      ChangeOf.end(taskRun),
      taskFailed("DECLINED", storedPlain({ note: 3 })),
      ["object {note: string}", "the stored error of a run (DECLINED) does not decode into its declared type: $.note: expected string"],
    ],
    [
      "the data of a declared error of a durable function run",
      ChangeOf.end(flowRun),
      flowFailed("DECLINED", storedPlain({ note: 3 })),
      ["object {note: string}", "the stored error of a run (DECLINED) does not decode into its declared type: $.note: expected string"],
    ],
    [
      "an error of a task run that the task declares no more",
      ChangeOf.end(taskRun),
      taskFailed("RENAMED_ERROR", storedPlain({})),
      [
        "declared error RENAMED_ERROR",
        "the stored error of a run (RENAMED_ERROR) does not decode into its declared type: the stored error code 'RENAMED_ERROR' is not declared by the definition of this reader",
      ],
    ],
    [
      "an error of a durable function run that it declares no more",
      ChangeOf.end(flowRun),
      flowFailed("RENAMED_ERROR", storedPlain({})),
      [
        "declared error RENAMED_ERROR",
        "the stored error of a run (RENAMED_ERROR) does not decode into its declared type: the stored error code 'RENAMED_ERROR' is not declared by the definition of this reader",
      ],
    ],
  ];

  for (const [name, member, answer, expected] of cases) {
    test(`${name} ends the wake-up as an unreadable WAIT_ANSWER`, async () => {
      const { ctx } = scriptedContext("watcher", answer);

      assert.deepEqual(await unreadableRecordOf(ctx.ledger, ctx.wait(member, BOUND)), ["WAIT_ANSWER", ...expected]);
    });
  }
});

describe("ctx.published of a value that does not fit the declared type", () => {
  for (const [name, run, answer] of [
    ["a task run", taskRun, (slot: Slot) => ({ kind: "task_published", publish_count: 1, stored_value: slot(TEXT), codec_root: TASK_ROOT })],
    [
      "a durable function run",
      flowRun,
      (slot: Slot) => ({ kind: "workflow_published", step_seq: 1, codec_role: "PUBLISHED_VALUE", codec_root: RUN_UUID, stored_value: slot(TEXT) }),
    ],
  ] as const) {
    test(`${name}: the wake-up ends as an unreadable RECORDED_CALL`, async () => {
      const { ctx } = scriptedContext("reader", answer);

      assert.deepEqual(await unreadableRecordOf(ctx.ledger, ctx.published(run, STAGE)), [
        "RECORDED_CALL",
        "int",
        "the published value of a run does not decode into its declared type: $: expected safe integer",
      ]);
    });
  }
});

describe("the codec context of a value of another run", () => {
  const CHAIN_UUID = "01990000-0000-7000-8000-0000000000c1";
  const TREE_UUID = "01990000-0000-7000-8000-0000000000c2";
  const SEALED = "\u0001sealed";

  /** The role and the root that the codec gets when it reads the value of `answer`. */
  const contextOf = async (
    answer: ScriptedAnswer,
    call: (ctx: WorkflowContextWithLedger) => Promise<unknown>,
  ): Promise<readonly [string, string]> => {
    const contexts: CodecContext[] = [];

    const codec: ValueCodec = {
      encode: (data) => data,
      decode(_data, context) {
        contexts.push(context);

        return new TextEncoder().encode("7");
      },
    };

    await call(scriptedContextWith({ workflowName: "watcher", valueCodec: codec }, answer).ctx);
    assert.equal(contexts.length, 1);

    const context = contexts[0];

    assert.ok(context !== undefined);

    return [context.role, context.root.toText()];
  };

  const chainRoot = makeTaskRunIdFromUuid(CHAIN_UUID).toText();
  const treeRoot = makeWorkflowRunIdFromUuid(TREE_UUID).toText();

  test("a wait on a published signal payload names the role of the payload", async () => {
    const fact = observed((slot) => ({
      kind: "workflow_published",
      publish_count: 1,
      value_name_id: 7,
      step_seq: 1,
      codec_role: "SIGNAL_PAYLOAD",
      codec_root: TREE_UUID,
      stored_value: slot(SEALED),
    }));

    assert.deepEqual(await contextOf(fact, (ctx) => ctx.wait(ChangeOf.published(flowRun, STAGE), BOUND)), ["SIGNAL_PAYLOAD", treeRoot]);
  });

  test("a wait on the published value of a step names the root workflow run", async () => {
    const fact = observed((slot) => ({
      kind: "task_published",
      publish_count: 1,
      value_name_id: 7,
      stored_value: slot(SEALED),
      codec_root: { kind: "workflow_run", id: TREE_UUID },
    }));

    assert.deepEqual(await contextOf(fact, (ctx) => ctx.wait(ChangeOf.published(taskRun, STAGE), BOUND)), ["PUBLISHED_VALUE", treeRoot]);
  });

  test("a wait on the end of a rerun names the first run of its chain", async () => {
    const fact = observed((slot) => ({
      kind: "task_ended",
      outcome: "COMPLETED",
      ...NO_CAUSE,
      failure: null,
      stored_result: slot(SEALED),
      codec_root: { kind: "task_run", id: CHAIN_UUID },
    }));

    assert.deepEqual(await contextOf(fact, (ctx) => ctx.wait(ChangeOf.end(taskRun), BOUND)), ["OUTPUT", chainRoot]);
  });

  test("ctx.published names the role of the step that published and the root of the task run", async () => {
    const ofFlow: ScriptedAnswer = (slot) => ({
      kind: "workflow_published",
      step_seq: 1,
      codec_role: "OUTPUT",
      codec_root: TREE_UUID,
      stored_value: slot(SEALED),
    });

    const ofTask: ScriptedAnswer = (slot) => ({
      kind: "task_published",
      publish_count: 1,
      stored_value: slot(SEALED),
      codec_root: { kind: "task_run", id: CHAIN_UUID },
    });

    assert.deepEqual(await contextOf(ofFlow, (ctx) => ctx.published(flowRun, STAGE)), ["OUTPUT", treeRoot]);
    assert.deepEqual(await contextOf(ofTask, (ctx) => ctx.published(taskRun, STAGE)), ["PUBLISHED_VALUE", chainRoot]);
  });
});

describe("a value of another run that the value codec refuses", () => {
  const codec: ValueCodec = {
    encode: (data) => data,
    decode() {
      throw new RangeError("the key of this value is gone");
    },
  };

  /** A stored value that a value codec encoded: its first byte is 1. */
  const ENCODED = "\u0001sealed";
  const CAUSE = "the value codec threw RangeError: the key of this value is gone";

  test("a wait on it ends the wake-up as an unreadable WAIT_ANSWER", async () => {
    const { ctx } = scriptedContextWith({ workflowName: "watcher", valueCodec: codec }, flowPublished(ENCODED));

    assert.deepEqual(await unreadableRecordOf(ctx.ledger, ctx.wait(ChangeOf.published(flowRun, STAGE), BOUND)), [
      "WAIT_ANSWER",
      "PUBLISHED_VALUE",
      `the published value of a run does not decode into its declared type: ${CAUSE}`,
    ]);
  });

  test("ctx.published of it ends the wake-up as an unreadable RECORDED_CALL", async () => {
    const { ctx } = scriptedContextWith({ workflowName: "reader", valueCodec: codec }, (slot) => ({
      kind: "task_published",
      publish_count: 1,
      stored_value: slot(ENCODED),
      codec_root: TASK_ROOT,
    }));

    assert.deepEqual(await unreadableRecordOf(ctx.ledger, ctx.published(taskRun, STAGE)), [
      "RECORDED_CALL",
      "PUBLISHED_VALUE",
      `the published value of a run does not decode into its declared type: ${CAUSE}`,
    ]);
  });
});

describe("a failed step whose error the task declares no more", () => {
  const failedWith = (code: string) => ({
    kind: "failed" as const,
    errorCode: code,
    errorMessage: null,
    errorData: new TextEncoder().encode("{}"),
    endedAt: ENDED_AT,
    deadlineCause: null,
  });

  test("ends the wake-up as an unreadable STEP_OUTCOME", async () => {
    const ledger = new DurableLedger();
    const read = async () => decodeStepOutcome<number, never>(failedWith("RENAMED_ERROR"), h.int(), [DECLINED], undefined, undefined, ledger);

    assert.deepEqual(await unreadableRecordOf(ledger, read()), [
      "STEP_OUTCOME",
      "declared error RENAMED_ERROR",
      "the stored error of a step (RENAMED_ERROR) does not decode into its declared type: the stored error code 'RENAMED_ERROR' is not declared by the definition of this reader",
    ]);
  });

  test("a failure of Perennial stays the NOT_COMPLETED of the step", () => {
    const outcome = decodeStepOutcome<number, never>(failedWith("UNHANDLED_EXCEPTION"), h.int(), [DECLINED], undefined, undefined);

    assert.equal(outcome.kind, "NOT_COMPLETED");
  });
});

describe("a body that catches the signal of an unreadable record", () => {
  const RECORD = {
    kind: "RECORD_UNREADABLE",
    record: "RECORDED_CALL",
    declaredType: "int",
    cause: "the published value of a run does not decode into its declared type: $: expected safe integer",
  } as const;

  /** What a body can do after it caught the signal. */
  const WAYS: Readonly<Record<string, (ctx: WorkflowContextWithLedger) => Promise<unknown>>> = {
    "returns a fallback value": async () => ok(0),
    "returns a value that is no result": async () => 0,
    "throws another error": async () => {
      throw new TypeError("no price");
    },
    "makes another call": async (ctx) => {
      await ctx.sleep(Duration.hours(1));

      return ok(0);
    },
    "catches what another call throws": async (ctx) => {
      await ctx.sleep(Duration.hours(1)).catch(() => undefined);

      return ok(0);
    },
    "starts a new segment": async (ctx) => ctx.newSegment(settle, null),
    "asks for the steps that are left": async (ctx) => ok(ctx.segmentStepsLeft()),
  };

  for (const [way, after] of Object.entries(WAYS)) {
    test(`ends the wake-up with that record, and the core gets no later call: it ${way}`, async () => {
      const { ctx, calls } = scriptedContext("settle", (slot) => ({ kind: "task_published", publish_count: 1, stored_value: slot(TEXT), codec_root: TASK_ROOT }));
      let read: string | undefined;

      const answer = await durableBodyAnswer(ctx.ledger, () => "the body of a test", async () => {
        read = await ctx.published(taskRun, STAGE).then(
          (outcome) => outcome.kind,
          (error: unknown) => (error instanceof UnreadableRecordSignal ? "caught" : String(error)),
        );

        return encodeDurableResultToNativeAnswer(await after(ctx), h.int(), [], ctx.ledger);
      });

      assert.equal(read, "caught");
      assert.deepEqual(answer, RECORD);
      assert.equal(calls.length, 1);
    });
  }
});

describe("the answer of a wake-up whose body read every record", () => {
  const COMPLETED: NativeDurableAnswer = { kind: "COMPLETED", output: new Uint8Array([49]) };

  test("is the answer of the body", async () => {
    assert.equal(await durableBodyAnswer(new DurableLedger(), () => "the body of a test", async () => COMPLETED), COMPLETED);
  });

  test("is SUSPENDED for the suspend of the core", async () => {
    const suspended = await durableBodyAnswer(new DurableLedger(), () => "the body of a test", async () => {
      throw new PerennialSuspendSignal();
    });

    assert.deepEqual(suspended, { kind: "SUSPENDED" });
  });

  test("is RAISED with the facts of what the body threw", async () => {
    const raised = await durableBodyAnswer(new DurableLedger(), () => "the body of a test", async () => {
      throw new TypeError("no price");
    });

    assert.deepEqual(raised, { kind: "RAISED", errorType: "TypeError", message: "no price" });
  });
});
