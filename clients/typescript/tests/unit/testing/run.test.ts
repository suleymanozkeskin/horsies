// The test helpers: `TaskRuntime.forTest` (with and without a workflow context) and `implementation.run` with no
// worker, no database and no addon; the app members `provide` and `onChildStart` of the hub.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { z } from "zod";

import { servedMembers } from "../../../horsies/src/child/app-members.ts";
import { AttemptNumber } from "../../../horsies/src/child/attempt.ts";
import { MaxRetries } from "../../../horsies/src/child/retry-budget.ts";
import { TaskRuntime, type WorkflowTaskRuntime } from "../../../horsies/src/child/runtime.ts";
import { taskIdFromCore } from "../../../horsies/src/contract/ids.ts";
import {
  MAX_RESULT_VALUE_BYTES,
  REFUSED_OUTCOME_KEY,
  REFUSED_OUTCOME_VALUE,
  RESULT_OVER_BOUND_BYTES_KEY,
  RESULT_OVER_BOUND_MESSAGE,
  RESULT_OVER_BOUND_TASK_NAME_KEY,
} from "../../../horsies/src/_catalog/codec_bounds.ts";
import { addonEndPathPort } from "../../../horsies/src/child/end-path.ts";
import { END_SLICE_BYTES } from "../../../horsies/src/codec/end-path-bounds.ts";
import { encodeWithReadBack } from "../../../horsies/src/codec/read-back.ts";
import { implementationOf, implementationParts } from "../../../horsies/src/contract/implementation.ts";
import { runImplementation, TestRunBlocks } from "../../../horsies/src/testing/run.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import type { StoredWorkflowContext } from "../../../horsies/src/testing/task-runtime.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import { kindOf } from "../../../horsies/src/wire/wire-type.ts";
import { FakeChildNative } from "../child/child-native.ts";
import { adapterRun } from "../child/support.ts";
import { contextOf, testApp } from "../worker/support.ts";

const TASK_ID = taskIdFromCore("0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a5b", "test");

const add = defineTask({ name: "ping", input: { n: h.int() }, output: h.int() });

const charge = defineTask({
  name: "charge",
  input: { amount: h.int() },
  output: h.null(),
  errorCodes: ["CARD_DECLINED", "BANK_DOWN"],
  execution: "SHARED_ASYNC",
  timeoutMs: 5_000,
  cancelGraceMs: 1_000,
});

/** The task of a context node. */
const produce = defineTask({ name: "produce", input: {}, output: h.int() });

/** A task that takes the workflow context. */
const audit = defineTask({ name: "audit", input: {}, output: h.int(), workflowContext: true });

/** The stored form of the context of a node whose `workflowContextFrom` names the node `produce`, which returned 10. */
const STORED_CONTEXT: StoredWorkflowContext = {
  workflow_id: "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a5d",
  task_index: 1,
  task_name: "audit",
  results_by_id: { produce: { __h_task_result__: true, ok: 10, err: null } },
};

class CardDeclined extends Error {
  override readonly name = "CardDeclined";
}

function attempt(value: number): AttemptNumber {
  const parsed = AttemptNumber.parse(value);

  return parsed.ok ? parsed.value : assert.fail(parsed.error.reason);
}

function budget(value: number): MaxRetries {
  const parsed = MaxRetries.parse(value);

  return parsed.ok ? parsed.value : assert.fail(parsed.error.reason);
}

function runtime(): WorkflowTaskRuntime {
  return TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(3) });
}

describe("TaskRuntime.forTest", () => {
  test("the task id, the fencing token, a signal that never fires, and spawn that runs its work", async () => {
    const forTest = runtime();
    const spawned = forTest.spawn("work", async () => "done");

    assert.equal(forTest.taskId, TASK_ID);
    assert.deepEqual(forTest.fencingToken, { taskId: TASK_ID, value: 3 });
    assert.equal(forTest.signal.aborted, false);
    assert.deepEqual(forTest.cancelState(), { kind: "notRequested" });
    assert.equal(await (spawned.ok ? spawned.value : Promise.reject(new Error("refused"))), "done");
  });

  test("with no maxRetries, the budget is 0: the attempt and no retries left", () => {
    const forTest = runtime();

    assert.deepEqual([forTest.attempt, forTest.maxRetries, forTest.retriesLeft], [3, 0, 0]);
  });

  test("a first attempt with a budget of 3 has 3 retries left", () => {
    const forTest = TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), maxRetries: budget(3) });

    assert.deepEqual([forTest.attempt, forTest.maxRetries, forTest.retriesLeft], [1, 3, 3]);
  });

  test("a retry uses one: attempt 2 with a budget of 3 has 2 left; attempt 4 has none; past the budget stays 0", () => {
    const left = [2, 4, 6].map((value) => TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(value), maxRetries: budget(3) }).retriesLeft);

    assert.deepEqual(left, [2, 0, 0]);
  });

  test("a notRequested cancel state: the state reads notRequested, and neither signal fires", async () => {
    const forTest = TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), cancelState: { kind: "notRequested" } });
    const spawned = forTest.spawn("work", async (signal) => signal.aborted);

    assert.deepEqual(forTest.cancelState(), { kind: "notRequested" });
    assert.equal(forTest.signal.aborted, false);
    assert.equal(await (spawned.ok ? spawned.value : Promise.reject(new Error("refused"))), false);
  });

  for (const cause of ["OPERATOR", "DEADLINE", "CLAIM_LOST"] as const) {
    test(`a requested cancel state with the cause ${cause}: the state, and both signals fired with that cause`, async () => {
      const forTest = TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), cancelState: { kind: "requested", cause } });
      const spawned = forTest.spawn("work", async (signal) => [signal.aborted, signal.reason]);

      assert.deepEqual(forTest.cancelState(), { kind: "requested", cause });
      assert.equal(forTest.signal.aborted, true);
      assert.deepEqual(forTest.signal.reason, { cause });
      assert.deepEqual(await (spawned.ok ? spawned.value : Promise.reject(new Error("refused"))), [true, { cause }]);
    });
  }

  test("state gives the value of each entry; a key with no entry is a defect", () => {
    const app = testApp();
    const pool = app.provide(() => ({ size: 4 }));
    const region = app.provide(async () => "eu-1");
    const other = app.provide(() => 1);
    const forTest = TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), state: [[pool, { size: 4 }], [region, "eu-1"]] });

    assert.deepEqual(forTest.state(pool), { size: 4 });
    assert.equal(forTest.state(region), "eu-1");
    assert.throws(() => forTest.state(other), /belongs to another app/u);
  });

  test("a stored workflow context is the runtime's context", () => {
    const forTest = TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), workflowContext: STORED_CONTEXT });
    const context = forTest.workflowContext.kind === "context" ? forTest.workflowContext.context : assert.fail("no context");

    assert.deepEqual([context.nodeIndex, context.taskName], [1, "audit"]);
    assert.deepEqual(context.resultFor("produce", produce), { ok: true, value: { kind: "succeeded", value: 10 } });
  });

  test("no workflow context is noContext, as a run outside a workflow", () => {
    assert.deepEqual(runtime().workflowContext, { kind: "noContext" });
  });

  test("a stored form that the context reader refuses throws TypeError with the member and the rule", () => {
    assert.throws(
      () => TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), workflowContext: { ...STORED_CONTEXT, task_index: -1 } }),
      { name: "TypeError", message: "horsies: TaskRuntime.forTest: workflowContext.task_index: not an integer of 0 or more" },
    );
  });

  test("the stored workflow context of a test runtime is written by the codec writer, which makes strict JSON only", () => {
    // Each value would break the strict read rule in a text: a float that is not finite, a lone surrogate, a value
    // that is not JSON. The writer refuses each, so the reader never gets such a text.
    const values: readonly unknown[] = [Number.NaN, Number.POSITIVE_INFINITY, "\ud800", undefined];

    for (const value of values) {
      // SAFETY: the test gives a stored result outside `JsonValue` on purpose: the writer refuses it.
      const workflowContext = { ...STORED_CONTEXT, results_by_id: { produce: value as never } };

      assert.throws(() => TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), workflowContext }), {
        name: "TypeError",
        message: /^horsies: TaskRuntime\.forTest: the workflowContext is not storable: /u,
      });
    }
  });
});

describe("implementation.run", () => {
  test("a value is checked with the output type and given as a task read gives it", async () => {
    const app = testApp();
    const implementation = app.implement(add, ({ n }, { ok }) => ok(n + 1));

    assert.deepEqual(await implementation.run({ n: 41 }, runtime()), { kind: "succeeded", value: 42 });
  });

  test("a task error keeps its code, message and data", async () => {
    const app = testApp();
    const implementation = app.implement(charge, async (_input, { err }) => err({ code: "BANK_DOWN", message: "retry later", data: { wait: 30 } }));

    assert.deepEqual(await implementation.run({ amount: 5 }, runtime()), {
      kind: "failed",
      error: {
        kind: "custom",
        code: "BANK_DOWN",
        message: "retry later",
        data: { wait: 30 },
        exception: null,
        subWorkflow: null,
      },
    });
  });

  test("a thrown error of a mapped class is stored with the mapped code and its record", async () => {
    const app = testApp();

    const implementation = app.implement(
      charge,
      async () => {
        throw new CardDeclined("declined by the bank");
      },
      { exceptionMapper: [[CardDeclined, "CARD_DECLINED"]] },
    );

    const outcome = await implementation.run({ amount: 5 }, runtime());

    assert.equal(outcome.kind, "failed");

    const error = outcome.kind === "failed" ? outcome.error : assert.fail("the run failed");

    assert.deepEqual([error.kind, error.code], ["custom", "CARD_DECLINED"]);
    assert.equal(error.message, "Unhandled exception in task charge: CardDeclined: declined by the bank");
    assert.deepEqual(error.data, { exception_type: "CardDeclined" });
    assert.equal(error.exception?.type, "CardDeclined");
  });

  test("an input that does not encode is WORKER_SERIALIZATION_ERROR, and the body does not run", async () => {
    let calls = 0;
    const app = testApp();

    const implementation = app.implement(add, ({ n }, { ok }) => {
      calls += 1;

      return ok(n);
    });
    // SAFETY: the test gives an input outside the parameter type on purpose: the encode refuses it.

    const outcome = await implementation.run({ n: "secret-text" } as never, runtime());

    assert.equal(calls, 0);
    assert.deepEqual(outcome.kind === "failed" ? [outcome.error.kind, outcome.error.code] : undefined, ["builtIn", "WORKER_SERIALIZATION_ERROR"]);
    assert.doesNotMatch(JSON.stringify(outcome), /secret-text/u);
  });

  test("the body of a task that takes the context reads the workflow context of the test runtime", async () => {
    const implementation = implementationOf(
      audit,
      (_input, runtime) => {
        const context = runtime.workflowContext;
        const produced = context.kind === "context" ? context.context.resultFor("produce", produce) : undefined;

        return runtime.ok(produced?.ok === true && produced.value.kind === "succeeded" ? produced.value.value + 1 : 0);
      },
      [],
    );

    const withContext = TaskRuntime.forTest({ taskId: TASK_ID, attempt: attempt(1), workflowContext: STORED_CONTEXT });

    assert.deepEqual(await implementation.run({}, withContext), { kind: "succeeded", value: 11 });
    assert.deepEqual(await implementation.run({}, runtime()), { kind: "succeeded", value: 0 });
  });

  test("an output that does not read back is WORKER_SERIALIZATION_ERROR", async () => {
    const app = testApp();
    // SAFETY: the body returns a value outside the output type on purpose: the read-back refuses it.
    const implementation = app.implement(add, (_input, { ok }) => ok("not an int" as never));
    const outcome = await implementation.run({ n: 1 }, runtime());

    assert.deepEqual(outcome.kind === "failed" ? [outcome.error.kind, outcome.error.code] : undefined, ["builtIn", "WORKER_SERIALIZATION_ERROR"]);
    assert.match(outcome.kind === "failed" ? (outcome.error.message ?? "") : "", /^task returned a value of type ping\.output/u);
  });
});

describe("the result blocks of a test run", () => {
  const text = defineTask({ name: "text_out", input: {}, output: h.string() });

  test("a result above the bound of the blocks ends with the core's over-bound error, and the body's value is dropped", async () => {
    // The blocks take 16 bytes: the text of 40 characters (42 bytes with its quotes) passes them at its first piece.
    const parts = implementationParts(implementationOf(text, (_input, { ok }) => ok("x".repeat(40)), []));
    const outcome = await runImplementation(parts, {}, runtime(), new TestRunBlocks(16));

    assert.deepEqual(outcome, {
      kind: "failed",
      error: {
        kind: "builtIn",
        code: "WORKER_SERIALIZATION_ERROR",
        message: RESULT_OVER_BOUND_MESSAGE,
        data: {
          [RESULT_OVER_BOUND_TASK_NAME_KEY]: "text_out",
          [RESULT_OVER_BOUND_BYTES_KEY]: MAX_RESULT_VALUE_BYTES,
          [REFUSED_OUTCOME_KEY]: REFUSED_OUTCOME_VALUE,
        },
        exception: null,
        subWorkflow: null,
      },
    });
    assert.equal(RESULT_OVER_BOUND_MESSAGE, `the result is above the ${String(MAX_RESULT_VALUE_BYTES)} byte bound`);
    assert.deepEqual(
      [RESULT_OVER_BOUND_TASK_NAME_KEY, RESULT_OVER_BOUND_BYTES_KEY, REFUSED_OUTCOME_KEY, REFUSED_OUTCOME_VALUE],
      ["task_name", "result_bytes_above", "refused_outcome", "value"],
    );
  });

  test("a result at the bound of the blocks is kept", async () => {
    const parts = implementationParts(implementationOf(text, (_input, { ok }) => ok("x".repeat(40)), []));

    assert.deepEqual(await runImplementation(parts, {}, runtime(), new TestRunBlocks(42)), { kind: "succeeded", value: "x".repeat(40) });
  });

  test("the stored bytes of one value are the same on the whole path, the sliced path of a child and a test run", async () => {
    const wire = h.object({
      text: h.string(),
      count: h.bigint(),
      ratio: h.float(),
      tags: h.array(h.string()),
      meta: h.json(),
    });

    const mixed = defineTask({ name: "mixed_out", input: {}, output: wire });

    const value = {
      text: 'a"\\\n\u00e9\u{1F600}',
      count: 12_345_678_901_234_567_890n,
      ratio: 0.1,
      tags: ["x", "y\u0001"],
      meta: { k: [1, 2.5, "z"], empty: {} },
    };

    const parts = implementationParts(implementationOf(mixed, (_input, { ok }) => ok(value), []));
    const whole = encodeWithReadBack(kindOf(wire), value);
    const wholeText = whole.ok ? whole.value : assert.fail("the value does not encode");

    // The `whole` host of a seat isolate: one stored text.
    const seat = await adapterRun(parts, "{}");

    // The sliced path of a child: the pieces that go to the addon.
    const native = new FakeChildNative();

    await adapterRun(parts, "{}", undefined, undefined, { kind: "sliced", port: addonEndPathPort(native, 1n, () => Promise.resolve()) });

    // A test run: the pieces in its blocks.
    const blocks = new TestRunBlocks();
    const outcome = await runImplementation(parts, {}, runtime(), blocks);
    const written = blocks.written();

    assert.deepEqual(seat.outcome, { kind: "value", json: wholeText });
    assert.equal(native.appended.map(([, piece]) => piece).join(""), wholeText);
    assert.equal(written.kind === "written" ? written.text.pieces.join("") : "overBound", wholeText);
    assert.deepEqual(outcome, { kind: "succeeded", value });
  });

  test("a checked unit of 3 MiB is written and read back in pieces of at most END_SLICE_BYTES bytes", async () => {
    const big = "y".repeat(3 * END_SLICE_BYTES);
    const checked = defineTask({ name: "checked_out", input: {}, output: z.string().refine(() => true) });
    const parts = implementationParts(implementationOf(checked, (_input, { ok }) => ok(big), []));
    const blocks = new TestRunBlocks();
    const outcome = await runImplementation(parts, {}, runtime(), blocks);
    const written = blocks.written();
    const pieces = written.kind === "written" ? written.text.pieces : assert.fail("the blocks ended over the bound");

    assert.deepEqual(outcome, { kind: "succeeded", value: big });
    assert(pieces.length >= 3, `pieces ${String(pieces.length)}`);
    assert(pieces.every((piece) => Buffer.byteLength(piece, "utf8") <= END_SLICE_BYTES));
    assert.equal(pieces.join(""), JSON.stringify(big));
  });
});

describe("the child members of the app hub", () => {
  test("provide returns a key and calls nothing; onChildStart keeps its hook; both keep their order", () => {
    const app = testApp();
    let calls = 0;

    const key = app.provide(function openPool() {
      calls += 1;

      return 1;
    });

    app.onChildStart(function warmCache() {
      calls += 1;
    });

    const members = servedMembers(contextOf(app));

    assert.equal(calls, 0);
    assert.equal(key.name, "provide #1 openPool");
    assert.deepEqual(
      members.hooks.map((hook) => hook.name),
      ["onChildStart #1 warmCache"],
    );
    assert.throws(() => app.provide(() => 2), /before cli\.run serves the child/u);
  });
});
