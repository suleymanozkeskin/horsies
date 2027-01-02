// The commands of a durable function on another run: a reason or a version that the wire cannot carry is refused as an
// argument of the call, before the core gets it, and each good answer of the core is an outcome that the call declares. The
// scripted core throws at a call past its last answer, so a refused call that reaches it fails the test. Needs the addon
// for the ids: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { defineDurableFunction, defineTask, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import type { WorkflowContext } from "../../perennial/src/engine/types.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { scriptedContext } from "../support/fake_durable_core.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const AT = 1_765_800_000_000_000;

/** Half of a surrogate pair: no UTF-8 bytes stand for it. */
const NOT_UTF8 = "broken \ud800 text";

const task = defineTask({ name: "commanded_task", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });

const flow = defineDurableFunction({
  name: "commanded_flow",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(1)),
});

const taskRun = task.ref(makeTaskRunIdFromUuid(RUN_UUID));
const flowRun = flow.ref(makeWorkflowRunIdFromUuid(RUN_UUID));

type Command = (ctx: WorkflowContext) => Promise<unknown>;

const REFUSED: readonly (readonly [string, Command, readonly [string, string]])[] = [
  ["pause with a reason that UTF-8 cannot encode", (ctx) => ctx.pause(flowRun, { reason: NOT_UTF8 }), ["TEXT_NOT_UTF8", "reason"]],
  ["resume with a reason that UTF-8 cannot encode", (ctx) => ctx.resume(flowRun, { reason: NOT_UTF8 }), ["TEXT_NOT_UTF8", "reason"]],
  [
    "fail with a reason that UTF-8 cannot encode",
    (ctx) => ctx.fail(flowRun, { reason: NOT_UTF8, runningSteps: "STOP_RUNNING_STEPS" }),
    ["TEXT_NOT_UTF8", "reason"],
  ],
  [
    "moveToVersion with a reason that UTF-8 cannot encode",
    (ctx) => ctx.moveToVersion(flowRun, { reason: NOT_UTF8, version: 2 }),
    ["TEXT_NOT_UTF8", "reason"],
  ],
  [
    "moveToVersion to a version that is no whole number",
    (ctx) => ctx.moveToVersion(flowRun, { reason: "deploy", version: 1.5 }),
    ["COUNT_OUT_OF_RANGE", "version"],
  ],
  [
    "cancel of a workflow run with a reason that UTF-8 cannot encode",
    (ctx) => ctx.cancel(flowRun, { reason: NOT_UTF8, runningSteps: "STOP_RUNNING_STEPS" }),
    ["TEXT_NOT_UTF8", "reason"],
  ],
  [
    "cancel of a task run with a reason that UTF-8 cannot encode",
    (ctx) => ctx.cancel(taskRun, { reason: NOT_UTF8, scope: "STOP_IF_RUNNING" }),
    ["TEXT_NOT_UTF8", "reason"],
  ],
  [
    "requestEnd with a reason that UTF-8 cannot encode",
    (ctx) => ctx.requestEnd(flowRun, { reason: NOT_UTF8, window: Duration.minutes(1) }),
    ["TEXT_NOT_UTF8", "reason"],
  ],
];

describe("a command of a durable function with an argument that the wire cannot carry", () => {
  for (const [name, command, expected] of REFUSED) {
    test(`${name} answers NOT_APPLIED with ${expected[0]} for the argument ${expected[1]}`, async () => {
      const { ctx, calls } = scriptedContext("commander");
      // SAFETY: every command answers an outcome with a `kind`; the test compares the fields of a refusal.
      const answer = (await command(ctx)) as { readonly kind: string; readonly reason?: { readonly kind: string; readonly code: string; readonly field?: string } };

      assert.deepEqual([answer.kind, answer.reason?.kind, answer.reason?.code, answer.reason?.field], ["NOT_APPLIED", "INVALID_CALL", ...expected]);
      assert.equal(calls.length, 0);
    });
  }
});

describe("a cancel of a durable function that names no scope or no running steps", () => {
  // The options of a program with no type check: `JSON.parse` gives them with no type.
  const noOption = JSON.parse('{"reason": "a reason"}');

  for (const [name, command, text] of [
    ["a task run", (ctx: WorkflowContext) => ctx.cancel(taskRun, noOption), /must name its scope/u],
    ["a workflow run", (ctx: WorkflowContext) => ctx.cancel(flowRun, noOption), /must name its runningSteps/u],
  ] as const) {
    test(`${name}: the call is a defect that names the option, and nothing is stopped`, async () => {
      const { ctx, calls } = scriptedContext("commander");

      await assert.rejects(command(ctx), { name: "PerennialDefect", message: text });
      assert.equal(calls.length, 0);
    });
  }
});

describe("the good answers of a command of a durable function", () => {
  for (const [answer, kind] of [
    ["recorded", "END_REQUEST_RECORDED"],
    ["already_applied", "END_REQUEST_RECORDED"],
    ["already_requested", "EARLIER_END_REQUEST_KEPT"],
  ] as const) {
    test(`requestEnd whose core answers ${answer} is ${kind}`, async () => {
      const { ctx } = scriptedContext("commander", () => ({ kind: "answered", answer: { kind: answer, window_ends_at: AT } }));
      const outcome = await ctx.requestEnd(flowRun, { reason: "release", window: Duration.minutes(1) });

      assert.equal(outcome.kind, kind);
      assert.ok("windowEndsAt" in outcome && outcome.windowEndsAt.toDate().getTime() === AT / 1_000);
    });
  }

  for (const [name, answer] of [
    ["records the move", { kind: "version_move_recorded", version: 2, applied_at: AT }],
    ["finds the run on that version already", { kind: "already_in_target_state", state: "ACTIVE" }],
  ] as const) {
    test(`moveToVersion whose core ${name} is VERSION_MOVE_RECORDED with the version`, async () => {
      const { ctx } = scriptedContext("commander", () => ({ kind: "answered", answer }));

      assert.deepEqual({ ...(await ctx.moveToVersion(flowRun, { reason: "deploy", version: 2 })) }, { kind: "VERSION_MOVE_RECORDED", version: 2 });
    });
  }

  test("pause whose core finds the run paused already is ALREADY_IN_TARGET_STATE", async () => {
    const { ctx } = scriptedContext("commander", () => ({ kind: "answered", answer: { kind: "already_in_target_state", state: "PAUSED" } }));

    assert.equal((await ctx.pause(flowRun, { reason: "a pause" })).kind, "ALREADY_IN_TARGET_STATE");
  });
});
