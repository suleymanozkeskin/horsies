// Scenario QUE-01 (queues): workflow steps claimed by queue priority and step priority on one seat, a paused queue that
// lets a step's deadline pass, a queue cap over wake-ups and steps, a cluster cap, and the queue of a child graph's tasks.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as helpers_g from "./helpers_g.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import type { Mode } from "./programs/common.ts";
import {
  BLOCKER_GATE,
  BULK_CAP,
  CAPPED_FAN_STEPS,
  CLUSTER_CAP,
  CLUSTER_FAN_BULK,
  CLUSTER_FAN_URGENT,
  CLUSTER_GATE,
  FAN_GATE,
  SINGLE_HOLD_GATE,
  SWEEP_PRIORITIES,
  URGENT_STEPS,
  program,
  type Program,
  type StepIn,
  type Stepped,
} from "./programs/queues.ts";

const MODES: readonly Mode[] = ["isolated", "shared_async"];

// The specification of QUE-01: the queues, by name and priority, and the claim order that follows.
const URGENT_QUEUE = "que01_urgent";
const REPORTS_QUEUE = "que01_reports";
const BULK_QUEUE = "que01_bulk";

const EXPECTED_CLAIM_GROUPS: readonly (readonly [string, ReadonlySet<string>])[] = [
  ["urgent", new Set(Array.from({ length: URGENT_STEPS }, (_, index) => `u${String(index + 1)}`))],
  ["report", new Set(["rush-1", "rush-2"])],
];

/** The first claims, by group: one seat claims by queue priority (urgent 1, reports 5, bulk 9). Steps of one queue with
 * one priority were made together, so the order inside such a group is not specified. */
const EXPECTED_BULK_ORDER = [...SWEEP_PRIORITIES]
  .sort((left, right) => left - right)
  .map((priority) => ["bulk", `p${String(priority)}`] as const);

/** Inside the bulk queue the step priority decides: priority 1 first. */
const STEP_BOUND = harness.STEP_BOUND;
const TWO_STEPS = H.Duration.milliseconds(2 * harness.durationMs(STEP_BOUND));
const THREE_STEPS = H.Duration.milliseconds(3 * harness.durationMs(STEP_BOUND));

async function queuedTaskSteps(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  count: number,
): Promise<boolean | undefined> {
  const tasks = (await invariants.steps(app, run)).filter((step) => step.kind === "TASK");

  return tasks.length >= count ? true : undefined;
}

async function queueOf(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  number: number,
  definition: H.TaskDefinition<StepIn, Stepped, never>,
): Promise<string> {
  const made = await invariants.stepRunId(app, run, number, definition);

  // guarantee: C2
  assert.notEqual(made, undefined, `${run.id.toText()} step ${String(number)} made no run`);
  const state = await app.state(definition.ref(made as H.TaskRunId));

  // guarantee: C4
  assert.equal(state.kind, "FOUND", JSON.stringify(state));
  // guarantee: D62p
  assert.notEqual(state.value, undefined, JSON.stringify(state));

  if (state.kind !== "FOUND" || state.value === undefined) {
    throw new Error(JSON.stringify(state));
  }

  const queue = state.value.queue;

  // guarantee: C11
  assert.equal(queue.kind, "ON_QUEUE", JSON.stringify(queue));

  if (queue.kind !== "ON_QUEUE") {
    throw new Error(JSON.stringify(queue));
  }

  return queue.name;
}

async function assertCompleted(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  outcome: unknown,
  subject: string,
): Promise<{ readonly detail?: string }> {
  const value = outcome as
    | { readonly kind?: string; readonly value?: { readonly detail?: string } }
    | undefined;

  if (value?.kind !== "COMPLETED" || value.value === undefined) {
    // guarantee: D12p
    assert.fail(`${subject}: ${JSON.stringify(outcome)}: ${await helpers.describeRun(app, run)}`);
  }

  return value.value;
}

async function graphsDescription(app: H.Horsies, prog: Program): Promise<string> {
  const graphs = await app.ops.listRuns(H.RunFilter.workflowRuns({ workflow: prog.reportGraph }), {
    pageSize: invariants.PAGE_SIZE,
  });

  assert.equal(graphs.kind, "FOUND", JSON.stringify(graphs));

  if (graphs.kind !== "FOUND") {
    return "";
  }

  const descriptions: string[] = [];

  for (const item of graphs.value.items) {
    descriptions.push(await helpers.describeRun(app, prog.reportGraph.ref(item.run as H.WorkflowRunId)));
  }

  return descriptions.join("; ").slice(0, 1500);
}

async function runQueues(app: H.Horsies, prog: Program, url: string, managed: harness.Workers, mode: Mode): Promise<void> {
  const oneSeat = managed.start(`queues_one_seat:${mode}`, { name: "w-one-seat" });

  await harness.liveWorkerId(app, oneSeat.pid);

  // queue_priority, step_priority, child_queue_binding: the one task seat is held; every step is queued; then the
  // seat is freed and claims in order.
  const blocker = await harness.whenRangeOpen(() =>
    app.send(prog.tasks.blocker, { key: "blocker", gate: BLOCKER_GATE })
  );

  assert.equal(blocker.kind, "SENT", JSON.stringify(blocker));

  if (blocker.kind !== "SENT") {
    return;
  }

  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, "blocker")).length > 0 ? true : undefined),
    { bound: STEP_BOUND, what: "the blocker holding the only task seat" },
  );
  const sweep = await app.start(prog.sweep, { label: "sweep" });
  const rush = await app.start(prog.rush, { label: "rush" });

  assert.equal(sweep.kind, "STARTED", JSON.stringify(sweep));
  assert.equal(rush.kind, "STARTED", JSON.stringify(rush));

  if (sweep.kind !== "STARTED" || rush.kind !== "STARTED") {
    return;
  }

  const everythingQueued = async (): Promise<boolean | undefined> => {
    if (!(await queuedTaskSteps(app, sweep.run, SWEEP_PRIORITIES.length))) {
      return undefined;
    }

    if (!(await queuedTaskSteps(app, rush.run, URGENT_STEPS))) {
      return undefined;
    }

    const graphs = await app.ops.listRuns(H.RunFilter.workflowRuns({ workflow: prog.reportGraph }), {
      pageSize: invariants.PAGE_SIZE,
    });

    assert.equal(graphs.kind, "FOUND", JSON.stringify(graphs));

    if (graphs.kind !== "FOUND" || graphs.value.items.length !== 1) {
      return undefined;
    }

    const graphItem = graphs.value.items[0];

    assert.ok(graphItem !== undefined, JSON.stringify(graphs.value.items));

    const nodes = (await invariants.steps(app, prog.reportGraph.ref(graphItem.run as H.WorkflowRunId))).filter(
      (step) => step.kind === "TASK",
    );

    return nodes.length >= 2 ? true : undefined;
  };

  try {
    await harness.waitUntil(everythingQueued, {
      bound: STEP_BOUND,
      what: "every step and node queued behind the blocker",
    });
  } catch (failure) {
    throw new Error(
      `${failure instanceof Error ? failure.message : String(failure)}: graphs ${await graphsDescription(app, prog)}`,
      { cause: failure },
    );
  }

  assert.deepEqual(
    (await ledger.bodyStarts(url)).filter((start) => start.body !== "blocker").map((start) => start.key),
    [],
    "a step began on the held seat",
  );
  await ledger.openGate(url, BLOCKER_GATE);
  const sweepEnd = await helpers.waitForEnd(app, sweep.run, { bound: TWO_STEPS });
  const rushEnd = await helpers.waitForEnd(app, rush.run, { bound: TWO_STEPS });

  await assertCompleted(app, sweep.run, sweepEnd, "sweep");
  await assertCompleted(app, rush.run, rushEnd, "rush");

  const order = (await ledger.bodyStarts(url))
    .filter((start) => start.body !== "blocker")
    .map((start) => [start.body, start.key] as const);

  let position = 0;

  for (const [body, keys] of EXPECTED_CLAIM_GROUPS) {
    const group = order.slice(position, position + keys.size);
    const groupKeys = new Set(group.map(([, key]) => key));
    const sameKeys = groupKeys.size === keys.size && [...keys].every((key) => groupKeys.has(key));
    const sameBody = group.every(([name]) => name === body);

    assert.ok(sameKeys && sameBody, `claim order ${JSON.stringify(order)}`);
    position += keys.size;
  }

  assert.deepEqual(order.slice(position), EXPECTED_BULK_ORDER, `claim order ${JSON.stringify(order)}`);
  const sweepValue = await assertCompleted(app, sweep.run, sweepEnd, "sweep");
  const rushValue = await assertCompleted(app, rush.run, rushEnd, "rush");

  assert.equal(
    sweepValue.detail,
    Array.from({ length: SWEEP_PRIORITIES.length }, () => "COMPLETED").join(","),
    JSON.stringify(sweepEnd),
  );
  assert.equal(
    rushValue.detail,
    Array.from({ length: URGENT_STEPS + 1 }, () => "COMPLETED").join(","),
    JSON.stringify(rushEnd),
  );

  // TaskRunState.queue names each step's queue, the child graph's tasks on their own queue.
  const sweepNumbers = (await invariants.steps(app, sweep.run))
    .filter((step) => step.kind === "TASK")
    .map((step) => step.number);

  for (const number of sweepNumbers) {
    assert.equal(await queueOf(app, sweep.run, number, prog.tasks.bulk_step), BULK_QUEUE);
  }

  const urgentNumbers = (await invariants.steps(app, rush.run))
    .filter((step) => step.kind === "TASK")
    .map((step) => step.number);

  for (const number of urgentNumbers) {
    assert.equal(await queueOf(app, rush.run, number, prog.tasks.urgent_step), URGENT_QUEUE);
  }

  const graphs = await app.ops.listRuns(H.RunFilter.workflowRuns({ workflow: prog.reportGraph }), {
    pageSize: invariants.PAGE_SIZE,
  });

  assert.equal(graphs.kind, "FOUND", JSON.stringify(graphs));
  assert.equal(graphs.kind === "FOUND" ? graphs.value.items.length : -1, 1, JSON.stringify(graphs));

  if (graphs.kind !== "FOUND") {
    return;
  }

  const graphItem = graphs.value.items[0];

  assert.ok(graphItem !== undefined, JSON.stringify(graphs.value.items));
  const child = prog.reportGraph.ref(graphItem.run as H.WorkflowRunId);

  for (const nodeId of ["first", "second"]) {
    const made = await invariants.stepRunId(app, child, nodeId, prog.tasks.report_task);

    assert.notEqual(made, undefined, `${child.id.toText()} node ${nodeId} made no run`);
    const state = await app.state(prog.tasks.report_task.ref(made as H.TaskRunId));

    assert.equal(state.kind, "FOUND", JSON.stringify(state));

    if (state.kind === "FOUND") {
      assert.equal(state.value.queue.kind, "ON_QUEUE", JSON.stringify(state.value.queue));
      assert.equal(
        state.value.queue.kind === "ON_QUEUE" ? state.value.queue.name : undefined,
        REPORTS_QUEUE,
        JSON.stringify(state.value.queue),
      );
    }
  }

  // queue_pause, compose_end durable>task|deadline_passed: a paused queue lets the deadline of a waiting step pass;
  // the bulk work that was running goes on and finishes.
  const single = await app.send(prog.tasks.hold_bulk, { key: "single", gate: SINGLE_HOLD_GATE });

  assert.equal(single.kind, "SENT", JSON.stringify(single));

  if (single.kind !== "SENT") {
    return;
  }

  await harness.waitUntil(
    async () =>
      ((await ledger.bodyStarts(url, "hold_bulk")).some((start) => start.key === "single") ? true : undefined),
    { bound: STEP_BOUND, what: "the running bulk task at its gate" },
  );
  const paused = await app.queues.pause(BULK_QUEUE, { reason: "scenario" });

  assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
  const watch = await app.start(prog.pauseWatch, { label: "watch" });

  assert.equal(watch.kind, "STARTED", JSON.stringify(watch));

  if (watch.kind !== "STARTED") {
    return;
  }

  const watchEnd = await helpers.waitForEnd(app, watch.run, { bound: STEP_BOUND });
  const watchValue = await assertCompleted(app, watch.run, watchEnd, "watch");

  assert.equal(watchValue.detail, "DEADLINE_PASSED_WHILE_QUEUE_PAUSED", JSON.stringify(watchEnd));
  assert.equal(
    (await ledger.bodyStarts(url, "bulk")).some((start) => start.key === "paused"),
    false,
    "a paused queue began a step",
  );
  assert.equal(
    (await ledger.effects(url)).some((effect) => effect.key === "single"),
    false,
    "the running task ended before its gate",
  );
  await ledger.openGate(url, SINGLE_HOLD_GATE);
  const singleEnd = await app.wait(single.run, { maxWait: STEP_BOUND });

  assert.deepEqual(singleEnd, { kind: "COMPLETED", value: { key: "single" } }, JSON.stringify(singleEnd));
  const resumed = await app.queues.resume(BULK_QUEUE, { reason: "scenario" });

  assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
  void (await oneSeat.terminate());

  // queue_cap_wake_ups: the wake-ups and the steps of a bulk durable together never exceed the bulk cap.
  const many = managed.start(`queues:${mode}`, { name: "w-many" });

  await harness.liveWorkerId(app, many.pid);
  const capped = await app.start(prog.cappedFan, { label: "capped" });

  assert.equal(capped.kind, "STARTED", JSON.stringify(capped));

  if (capped.kind !== "STARTED") {
    return;
  }

  const standing = async (body: string, keys: ReadonlySet<string>): Promise<number> =>
    (await ledger.bodyStarts(url, body)).filter((start) => keys.has(start.key)).length;

  const cKeys = new Set(Array.from({ length: CAPPED_FAN_STEPS }, (_, index) => `c${String(index + 1)}`));

  await harness.waitUntil(
    async () => ((await standing("hold_bulk", cKeys)) >= BULK_CAP ? true : undefined),
    { bound: STEP_BOUND, what: "the bulk cap reached" },
  );
  await helpers_g.passDatabaseTime(app, H.Duration.seconds(2), "the bulk cap held");
  assert.equal(await standing("hold_bulk", cKeys), BULK_CAP, "more bulk steps than the bulk cap run at once");
  await ledger.openGate(url, FAN_GATE);
  const cappedEnd = await helpers.waitForEnd(app, capped.run, { bound: TWO_STEPS });

  await assertCompleted(app, capped.run, cappedEnd, "capped");

  // The bulk cap bounds wake-ups and steps together: overlay the wake-up intervals of the root with the spans of its
  // four gated steps.
  const cappedWakeUps = invariants
    .eventsOf(await invariants.history(app, capped.run), "WAKE_UP_ENDED_EVENT")
    .map((event) => [event.beganAt, event.endedAt] as const);

  const cappedEffects = await ledger.effectTimes(url, "hold_bulk");
  const cappedSpans: (readonly [number, number])[] = [];

  for (const start of await ledger.bodyStarts(url, "hold_bulk")) {
    if (cKeys.has(start.key) && cappedEffects.has(start.key)) {
      const appliedAt = cappedEffects.get(start.key);

      assert.ok(appliedAt !== undefined, start.key);
      cappedSpans.push([start.startedAt, appliedAt]);
    }
  }

  assert.equal(cappedSpans.length, CAPPED_FAN_STEPS, JSON.stringify(cappedSpans));
  const cappedOverlap = helpers_g.maxOverlap([...cappedWakeUps, ...cappedSpans]);

  assert.ok(
    cappedOverlap <= BULK_CAP,
    `${String(cappedOverlap)} bulk wake-ups and steps ran at once: wake-ups ${JSON.stringify(cappedWakeUps)}, steps ${JSON.stringify(cappedSpans)}`,
  );

  // cluster_cap_steps: with the gate closed, three steps run in the whole cluster, two of them bulk at most.
  const fan = await app.start(prog.clusterFan, { label: "cluster" });

  assert.equal(fan.kind, "STARTED", JSON.stringify(fan));

  if (fan.kind !== "STARTED") {
    return;
  }

  const fanKeys = new Set([
    ...Array.from({ length: CLUSTER_FAN_URGENT }, (_, index) => `h${String(index + 1)}`),
    ...Array.from({ length: CLUSTER_FAN_BULK }, (_, index) => `b${String(index + 1)}`),
  ]);

  const standingFan = async (): Promise<number> => {
    let count = 0;

    for (const body of ["hold_urgent", "hold_bulk"]) {
      count += (await ledger.bodyStarts(url, body)).filter((start) => fanKeys.has(start.key)).length;
    }

    return count;
  };

  await harness.waitUntil(
    async () => ((await standingFan()) >= CLUSTER_CAP ? true : undefined),
    { bound: STEP_BOUND, what: "the cluster cap reached" },
  );
  await helpers_g.passDatabaseTime(app, H.Duration.seconds(2), "the cluster cap held");
  assert.equal(await standingFan(), CLUSTER_CAP, "more steps than the cluster cap run at once");
  assert.ok(
    (await ledger.bodyStarts(url, "hold_bulk")).filter((start) => start.key.startsWith("b")).length <= BULK_CAP,
  );
  await ledger.openGate(url, CLUSTER_GATE);
  const fanEnd = await helpers.waitForEnd(app, fan.run, { bound: THREE_STEPS });

  await assertCompleted(app, fan.run, fanEnd, "cluster fan");

  const fanWakeUps = invariants
    .eventsOf(await invariants.history(app, fan.run), "WAKE_UP_ENDED_EVENT")
    .map((event) => [event.beganAt, event.endedAt] as const);

  const fanSpans: (readonly [number, number])[] = [];

  for (const body of ["hold_urgent", "hold_bulk"]) {
    const endedBody = await ledger.effectTimes(url, body);
    const startsBody = await ledger.bodyStarts(url, body);

    for (const start of startsBody) {
      const appliedAt = endedBody.get(start.key);

      if (fanKeys.has(start.key) && appliedAt !== undefined) {
        fanSpans.push([start.startedAt, appliedAt]);
      }
    }
  }

  assert.equal(fanSpans.length, CLUSTER_FAN_URGENT + CLUSTER_FAN_BULK, JSON.stringify(fanSpans));
  const fanOverlap = helpers_g.maxOverlap([...fanWakeUps, ...fanSpans]);

  assert.ok(
    fanOverlap <= CLUSTER_CAP,
    `${String(fanOverlap)} cluster wake-ups and steps ran at once: wake-ups ${JSON.stringify(fanWakeUps)}, steps ${JSON.stringify(fanSpans)}`,
  );

  // No moment had more steps running than a cap allows (from the ledger's start and end times).
  const startTimes: Record<string, Map<string, number[]>> = {
    hold_bulk: await ledger.startTimes(url, "hold_bulk"),
    hold_urgent: await ledger.startTimes(url, "hold_urgent"),
  };

  const endTimes: Record<string, Map<string, number>> = {
    hold_bulk: await ledger.effectTimes(url, "hold_bulk"),
    hold_urgent: await ledger.effectTimes(url, "hold_urgent"),
  };

  const bulkSpans: (readonly [number, number])[] = [];

  for (const key of cKeys) {
    const begin = startTimes["hold_bulk"]?.get(key)?.[0];
    const end = endTimes["hold_bulk"]?.get(key);

    assert.ok(begin !== undefined && end !== undefined, `no bulk span of ${key}`);
    bulkSpans.push([begin, end]);
  }

  assert.equal(
    helpers_g.maxOverlap(bulkSpans),
    BULK_CAP,
    `${String(helpers_g.maxOverlap(bulkSpans))} bulk steps ran at once`,
  );
  const clusterSpans: (readonly [number, number])[] = [];

  for (const body of Object.keys(startTimes)) {
    for (const [key, end] of endTimes[body] ?? new Map<string, number>()) {
      if (!fanKeys.has(key)) {
        continue;
      }

      const begin = startTimes[body]?.get(key)?.[0];

      assert.ok(begin !== undefined, `no start of ${body} ${key}`);
      clusterSpans.push([begin, end]);
    }
  }

  assert.equal(
    helpers_g.maxOverlap(clusterSpans),
    CLUSTER_CAP,
    `${String(helpers_g.maxOverlap(clusterSpans))} steps ran at once in the cluster`,
  );

  // effects_once and bodies_bounded.
  const expectedEffects: Record<string, Set<string>> = {
    blocker: new Set(["blocker"]),
    urgent: new Set(Array.from({ length: URGENT_STEPS }, (_, index) => `u${String(index + 1)}`)),
    report: new Set(["rush-1", "rush-2"]),
    bulk: new Set(SWEEP_PRIORITIES.map((priority) => `p${String(priority)}`)),
    hold_urgent: new Set(Array.from({ length: CLUSTER_FAN_URGENT }, (_, index) => `h${String(index + 1)}`)),
    hold_bulk: new Set([
      "single",
      ...cKeys,
      ...Array.from({ length: CLUSTER_FAN_BULK }, (_, index) => `b${String(index + 1)}`),
    ]),
  };

  await invariants.checkEffectsOnce(url, expectedEffects);
  const startsExpected: Record<string, number> = {};

  for (const [body, keys] of Object.entries(expectedEffects)) {
    for (const key of keys) {
      startsExpected[invariants.pairKey(body, key)] = 1;
    }
  }

  await invariants.checkBodyStarts(url, startsExpected);
  const childEnd = await app.wait(child, { maxWait: STEP_BOUND });

  assert.deepEqual(childEnd, { kind: "COMPLETED", value: { key: "rush-2" } }, JSON.stringify(childEnd));

  const completed: [invariants.AnyWorkflowRunRef, unknown][] = [
    [sweep.run, sweepEnd],
    [rush.run, rushEnd],
    [watch.run, watchEnd],
    [capped.run, cappedEnd],
    [fan.run, fanEnd],
    [child, childEnd],
  ];

  for (const [run, outcome] of completed) {
    await invariants.checkWorkflowEnd(app, run, "COMPLETED", outcome);
  }

  await helpers.checkFreshAppReads(prog.definitions, url, completed);
  await invariants.checkNoStuckRun(app);
}

describe("QUE-01 queues claim by priority pause past a deadline and cap wake-ups steps and the cluster", () => {
  for (const mode of MODES) {
    test(`que_01_queues_claim_by_priority_pause_past_a_deadline_and_cap_wake_ups_steps_and_the_cluster [${mode}]`, { timeout: 420_000 }, async () => {
      await harness.withScenario("que01_queues", async ({ url, workers }) => {
        const prog = program(mode);

        await harness.openApp(prog.definitions, url, async (app) => {
          await runQueues(app, prog, url, workers, mode);
        });
      });
    });
  }
});
