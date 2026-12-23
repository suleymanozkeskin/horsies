// What the calls of a durable function send to the core: the place of another run, the time of a wait, the value limit of a
// step, and the priority of a send. A scripted core keeps each call. Needs the addon for the ids: set HORSIES_NATIVE_ADDON_PATH.
//
// A ref does not say where its run lives: a start or a send can name another retention than the definition, and a child run
// lives in the retention of its root run. So a call names no retention, and the core finds the run by its id.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { ChangeOf } from "../../horsies/src/engine/context.ts";
import { STORED_VALUE_MAXIMUM } from "../../horsies/src/_catalog/defaults.ts";
import {
  defineDatabaseStepTask,
  defineDurableFunction,
  definePublishedValue,
  defineSignal,
  defineTask,
  Once,
  Queue,
  Retention,
} from "../../horsies/src/engine/definitions.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../horsies/src/engine/ids.ts";
import { h } from "../../horsies/src/engine/schema.ts";
import type { SendOptions, WorkflowContext } from "../../horsies/src/engine/types.ts";
import { Duration } from "../../horsies/src/engine/units.ts";
import { scriptedContext } from "../support/fake_durable_core.ts";
import type { WireFields } from "../support/fake_durable_core.ts";

const RUN_UUID = "01990000-0000-7000-8000-000000000001";
const BOUND = { until: Duration.hours(1) } as const;
const REASON = { reason: "a reason" } as const;

const STAGE = definePublishedValue({ name: "stage", value: h.int() });
const GO = defineSignal({ name: "go", payload: h.none(), bufferLimit: 4 });

const task = defineTask({
  name: "other_task",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
  retention: Retention.days(7),
  published: [STAGE],
});

const flow = defineDurableFunction({
  name: "other_flow",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(1),
  retention: Retention.days(7),
  signals: [GO],
  published: [STAGE],
});

const taskRun = task.ref(makeTaskRunIdFromUuid(RUN_UUID));
const flowRun = flow.ref(makeWorkflowRunIdFromUuid(RUN_UUID));

type Call = (ctx: WorkflowContext) => Promise<unknown>;

const CALLS_ON_ANOTHER_RUN: readonly (readonly [string, Call])[] = [
  ["state of a task run", (ctx) => ctx.state(taskRun)],
  ["state of a workflow run", (ctx) => ctx.state(flowRun)],
  ["published of a task run", (ctx) => ctx.published(taskRun, STAGE)],
  ["published of a workflow run", (ctx) => ctx.published(flowRun, STAGE)],
  ["signal", (ctx) => ctx.signal(flowRun, GO, null)],
  ["pause", (ctx) => ctx.pause(flowRun, REASON)],
  ["moveToVersion", (ctx) => ctx.moveToVersion(flowRun, { ...REASON, version: 2 })],
  ["cancel of a task run", (ctx) => ctx.cancel(taskRun, { ...REASON, scope: "STOP_IF_RUNNING" })],
  ["requestEnd", (ctx) => ctx.requestEnd(flowRun, { ...REASON, window: Duration.minutes(1) })],
  ["ChangeOf.end of a task run", (ctx) => ctx.waitFirst([ChangeOf.end(taskRun)], BOUND)],
  ["ChangeOf.end of a workflow run", (ctx) => ctx.waitAll([ChangeOf.end(flowRun)], BOUND)],
  ["ChangeOf.state", (ctx) => ctx.waitFirst([ChangeOf.state(flowRun)], BOUND)],
  ["ChangeOf.published of a task run", (ctx) => ctx.waitFirst([ChangeOf.published(taskRun, STAGE)], BOUND)],
  ["ChangeOf.published of a workflow run", (ctx) => ctx.waitFirst([ChangeOf.published(flowRun, STAGE)], BOUND)],
];

/** Every member `retention` of the metadata of a call, at any depth. */
function retentionsOf(meta: unknown): unknown[] {
  if (Array.isArray(meta)) {
    return meta.flatMap(retentionsOf);
  }

  return meta instanceof Object
    ? Object.entries(meta).flatMap(([key, member]) => (key === "retention" ? [member] : retentionsOf(member)))
    : [];
}

/** The metadata of the last call that `call` made; the scripted core has an id for `ctx.signal` and no other answer. */
async function lastCallOf(call: Call): Promise<WireFields> {
  const { ctx, calls } = scriptedContext("caller", () => RUN_UUID);

  await call(ctx).catch(() => undefined);
  const last = calls.at(-1);

  assert.ok(last !== undefined, "the call reached no core");

  return last;
}

describe("the place of a run that a ref of its definition names", () => {
  for (const [name, call] of CALLS_ON_ANOTHER_RUN) {
    test(`${name}: the call names no retention, so the core finds the run by its id`, async () => {
      assert.deepEqual(retentionsOf(await lastCallOf(call)), [{ kind: "not_known" }]);
    });
  }
});

const INVALID_DATE = new Date(Number.NaN);

const databaseStep = defineDatabaseStepTask({ name: "other_database_step", input: h.none(), output: h.none(), timeout: Duration.seconds(5) });

describe("the value limit of a step that runs in the wake-up", () => {
  for (const [name, call] of [
    ["runInlineStep", (ctx: WorkflowContext) => ctx.runInlineStep(task, null)],
    ["runDatabaseStep", (ctx: WorkflowContext) => ctx.runDatabaseStep(databaseStep, null)],
  ] as const) {
    test(`${name} names the largest value of the storage, so the limit that the cluster registered holds`, async () => {
      const { config } = await lastCallOf(call);
      // SAFETY: the call of such a step has a `config` object with its value limit.
      const { stored_value_limit: limit } = config as { readonly stored_value_limit: number };

      assert.equal(limit, STORED_VALUE_MAXIMUM);
    });
  }
});

const BULK = Queue("bulk", { priority: 90 });

const letter = defineTask({
  name: "letter",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(5),
  queue: Queue("mail", { priority: 10 }),
});

type PlacedSend = (ctx: WorkflowContext, options: Pick<SendOptions, "queue" | "priority">) => Promise<unknown>;

const SENDS: Readonly<Record<string, PlacedSend>> = {
  send: (ctx, options) => ctx.send(letter, null, options),
  sendKeyed: (ctx, options) => ctx.sendKeyed(letter, null, { ...options, key: Once.forever("letter-1") }),
};

describe("the priority of a send", () => {
  for (const [form, send] of Object.entries(SENDS)) {
    test(`${form}: the given one apart from the one of the queue that the call names, else of the queue of the task`, async () => {
      const priorityWith = async (options: Parameters<PlacedSend>[1]) => {
        const call = await lastCallOf((ctx) => send(ctx, options));

        return [call["priority_override"], call["queue_priority"]];
      };

      assert.deepEqual(
        [await priorityWith({ queue: BULK, priority: 5 }), await priorityWith({ queue: BULK }), await priorityWith({})],
        [[5, 90], [undefined, 90], [undefined, 10]],
      );
    });
  }
});

describe("the time of a wait and of a sleep", () => {
  for (const [name, wait] of [
    ["sleep", (ctx: WorkflowContext, until: Date) => ctx.sleep(until)],
    ["waitFirst", (ctx: WorkflowContext, until: Date) => ctx.waitFirst([GO.arrival()], { until })],
  ] as const) {
    test(`${name} until a time after the year 2255 waits until the last time that the wire carries`, async () => {
      const last = JSON.stringify(await lastCallOf((ctx) => wait(ctx, new Date("9999-12-31T00:00:00Z"))));

      assert.match(last, /"kind":"until","instant":9007199254740991/u);
    });

    test(`${name} until an invalid Date is a defect that names it`, async () => {
      await assert.rejects(wait(scriptedContext("caller").ctx, INVALID_DATE), /`until` is an invalid Date/u);
    });
  }
});
