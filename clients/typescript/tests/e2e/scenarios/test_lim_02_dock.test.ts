// Scenario LIM-02 (limits): WAIT limits in arrival order, deadlines while waiting, a live bound change, a reuse delay,
// per-key limits and a quarantined holder.
//
// The limit lists hold durable and graph runs (regression test of the limits read of a workflow run summary:
// `test_ts_bug_limits_list_runs_workflow_summary.test.ts`).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { microsOf } from "./time.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import type { Mode } from "./programs/common.ts";
import {
  COOL_NAME,
  COOL_REUSE_DELAY,
  DOCK_NAME,
  DOCK_RAISED_MAX_OPEN,
  DOOR_NAME,
  dockGate,
  doorGate,
  program,
  type DoorIn,
  type DoorOut,
  type Program,
  type Unloaded,
} from "./programs/dock.ts";

const MODES: readonly Mode[] = ["isolated", "shared_async"];
const START_BY = H.Duration.seconds(1);

/** The start-by time of the unload and the deadline of the session that wait for a place. */
const STEP_BOUND = harness.STEP_BOUND;

/** How long the paused run must keep its place. The body of the waiting run begins 0.07 to 0.11 s after a place
 * comes free (Python client, 16 cores, three test processes at once). */
const PAUSED_FOR = H.Duration.seconds(2);

type RunId = H.TaskRunId | H.WorkflowRunId;

type Id = { toText(): string };

function idOf(run: { readonly id?: Id } | Id): Id {
  if ("id" in run && run.id !== undefined) {
    return run.id;
  }

  return run as Id;
}

function sortedIds(ids: readonly Id[]): Id[] {
  return [...ids].sort((left, right) => left.toText().localeCompare(right.toText()));
}

function sameIdSet(left: readonly Id[], right: readonly Id[]): boolean {
  if (left.length !== right.length) {
    return false;
  }

  const sortedLeft = sortedIds(left);
  const sortedRight = sortedIds(right);

  return sortedLeft.every((id, index) => {
    const other = sortedRight[index];

    return other !== undefined && invariants.isSameId(id, other);
  });
}

async function holders(
  app: H.Horsies,
  name: string,
  role: "HOLDS_PLACE" | "WAITS_FOR_PLACE",
  key?: string,
): Promise<RunId[]> {
  const found = await app.limits.listRuns(name, {
    role,
    pageSize: invariants.PAGE_SIZE,
    ...(key === undefined ? {} : { key }),
  });

  // guarantee: R08p
  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind !== "FOUND") {
    throw new Error(JSON.stringify(found));
  }

  return found.value.items.map((item) => item.runId);
}

async function waitPlaces(
  app: H.Horsies,
  name: string,
  options: {
    readonly holding: readonly ({ readonly id?: Id } | Id)[];
    readonly waiting: readonly ({ readonly id?: Id } | Id)[];
    readonly key?: string | undefined;
    readonly what: string;
  },
): Promise<void> {
  // Wait until the holders and the waiting runs of a limit are exactly the given runs, in the given order.
  const holdingIds = options.holding.map(idOf);
  const waitingIds = options.waiting.map(idOf);

  await harness.waitUntil(
    async () => {
      const held = await holders(app, name, "HOLDS_PLACE", options.key);
      const waits = await holders(app, name, "WAITS_FOR_PLACE", options.key);

      const sameWaiting =
        waits.length === waitingIds.length
        && waits.every((id, index) => {
          const wanted = waitingIds[index];

          return wanted !== undefined && invariants.isSameId(id, wanted);
        });

      return sameIdSet(held, holdingIds) && sameWaiting ? true : undefined;
    },
    { bound: STEP_BOUND, what: options.what },
  );
}

async function waitStarts(url: string, body: string, count: number, what: string): Promise<void> {
  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, body)).length >= count ? true : undefined),
    { bound: STEP_BOUND, what },
  );
}

function deadlineCode(outcome: unknown): string {
  const value = outcome as
    | {
        readonly kind?: string;
        readonly reason?: { readonly kind?: string; readonly code?: string };
      }
    | undefined;

  // guarantee: R09p
  assert.equal(value?.kind, "NOT_COMPLETED", JSON.stringify(outcome));

  return String(value?.reason?.code);
}

async function placeOf(app: H.Horsies, run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef): Promise<H.LimitPlace> {
  const readState = app.state as unknown as (
    run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
  ) => Promise<{ readonly kind: string; readonly value?: { readonly limitPlace: H.LimitPlace } }>;

  const state = await readState.call(app, run);

  // guarantee: R10p
  assert.equal(state.kind, "FOUND", JSON.stringify(state));
  // guarantee: R12p
  assert.notEqual(state.value, undefined, JSON.stringify(state));

  if (state.value === undefined) {
    throw new Error(JSON.stringify(state));
  }

  return state.value.limitPlace;
}

async function runDock(app: H.Horsies, prog: Program, url: string): Promise<void> {
  // limit_where wait|caller_send: five unloads, a limit of two: the first two hold, the other three wait in order.
  const unloads: H.TaskRunRef<{ readonly ref: string }, Unloaded, never>[] = [];

  for (let number = 1; number <= 5; number += 1) {
    const sent = await harness.whenRangeOpen(() =>
      app.send(prog.unload, { ref: `u${String(number)}` })
    );

    // guarantee: C11
    assert.equal(sent.kind, "SENT", JSON.stringify(sent));

    if (sent.kind !== "SENT") {
      return;
    }

    unloads.push(sent.run);
  }

  const [u1, u2, u3, u4, u5] = unloads;

  // guarantee: R33p
  assert.ok(u1 !== undefined && u2 !== undefined && u3 !== undefined && u4 !== undefined && u5 !== undefined, "missing unloads");
  await waitPlaces(app, DOCK_NAME, {
    holding: [u1, u2],
    waiting: [u3, u4, u5],
    what: "two holders and three waiting unloads",
  });
  await waitStarts(url, "unload", 2, "two unload bodies at the gate");
  assert.deepEqual(
    (await ledger.bodyStarts(url, "unload")).map((start) => start.key).sort(),
    ["u1", "u2"],
  );
  assert.equal(await placeOf(app, u1), "HOLDS_PLACE");
  assert.equal(await placeOf(app, u3), "WAITS_FOR_PLACE");

  for (const run of unloads.slice(0, 2)) {
    assert.equal(await placeOf(app, run), "HOLDS_PLACE");
  }

  for (const run of unloads.slice(2)) {
    assert.equal(await placeOf(app, run), "WAITS_FOR_PLACE");
  }

  // limit_where set_max_open|caller_send: a live bound of three lets the next waiting unload begin at once.
  const raised = await app.limits.setMaxOpen(DOCK_NAME, {
    maxOpen: DOCK_RAISED_MAX_OPEN,
    reason: "scenario",
  });

  assert.equal(raised.kind, "MAX_OPEN_CHANGED", JSON.stringify(raised));

  if (raised.kind === "MAX_OPEN_CHANGED") {
    assert.equal(raised.maxOpen, DOCK_RAISED_MAX_OPEN);
    assert.equal(raised.holdersAbove, 0);
  }

  await waitPlaces(app, DOCK_NAME, {
    holding: [u1, u2, u3],
    waiting: [u4, u5],
    what: "three holders after the bound change",
  });
  await waitStarts(url, "unload", 3, "the third unload at the gate");
  assert.deepEqual(
    (await ledger.bodyStarts(url, "unload")).map((start) => start.key).sort(),
    ["u1", "u2", "u3"],
  );

  for (const run of unloads.slice(0, 3)) {
    assert.equal(await placeOf(app, run), "HOLDS_PLACE");
  }

  for (const run of unloads.slice(3)) {
    assert.equal(await placeOf(app, run), "WAITS_FOR_PLACE");
  }

  const state = await app.limits.state(DOCK_NAME);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));
  assert.equal(state.kind === "FOUND" ? state.value.maxOpen : undefined, DOCK_RAISED_MAX_OPEN, JSON.stringify(state));

  // limit_where deadline_waiting|caller_send and |caller_start: a run whose deadline passes while it waits.
  const lateUnload = await app.send(
    prog.unload,
    { ref: "late" },
    { deadline: H.Deadline.firstAttempt({ startBy: START_BY }) },
  );

  assert.equal(lateUnload.kind, "SENT", JSON.stringify(lateUnload));

  if (lateUnload.kind !== "SENT") {
    return;
  }

  const lateSession = await app.start(prog.dockSession, { ref: "late", raises: false }, { deadline: START_BY });

  assert.equal(lateSession.kind, "STARTED", JSON.stringify(lateSession));

  if (lateSession.kind !== "STARTED") {
    return;
  }

  const lateUnloadEnd = await app.wait(lateUnload.run, { maxWait: STEP_BOUND });

  assert.equal(deadlineCode(lateUnloadEnd), "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE", JSON.stringify(lateUnloadEnd));
  const lateUnloadState = await app.state(lateUnload.run);

  assert.equal(lateUnloadState.kind, "FOUND", JSON.stringify(lateUnloadState));

  if (lateUnloadState.kind === "FOUND") {
    assert.ok(
      lateUnloadState.value.state.kind === "ENDED" && lateUnloadState.value.state.end === "DEADLINE_PASSED",
      JSON.stringify(lateUnloadState),
    );
  }

  const lateSessionEnd = await helpers.waitForEnd(app, lateSession.run, { bound: STEP_BOUND });

  assert.equal(
    deadlineCode(lateSessionEnd),
    "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE",
    JSON.stringify(lateSessionEnd),
  );
  await invariants.checkEndReads(
    app,
    lateSession.run,
    "DEADLINE_PASSED",
    (outcome) => {
      const value = outcome as {
        readonly kind?: string;
        readonly reason?: { readonly kind?: string; readonly code?: string };
      };

      return value.kind === "NOT_COMPLETED"
        && value.reason?.code === "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE";
    },
    { subject: "late session" },
  );
  assert.equal(await placeOf(app, lateUnload.run), "PLACE_RELEASED");

  // limit_where wait|child_start and wait|graph_child_node: a durable and a graph start a dock_session each.
  const parent = await app.start(prog.dockParent, { ref: "pd" });

  assert.equal(parent.kind, "STARTED", JSON.stringify(parent));

  if (parent.kind !== "STARTED") {
    return;
  }

  await harness.waitUntil(
    async () => ((await holders(app, DOCK_NAME, "WAITS_FOR_PLACE")).length === 3 ? true : undefined),
    { bound: STEP_BOUND, what: "the durable parent's child waiting for a place" },
  );
  const graph = await app.start(prog.dockGraph, { ref: "pg" });

  assert.equal(graph.kind, "STARTED", JSON.stringify(graph));

  if (graph.kind !== "STARTED") {
    return;
  }

  await harness.waitUntil(
    async () => ((await holders(app, DOCK_NAME, "WAITS_FOR_PLACE")).length === 4 ? true : undefined),
    { bound: STEP_BOUND, what: "the graph's child node waiting for a place" },
  );
  const waiting = await holders(app, DOCK_NAME, "WAITS_FOR_PLACE");

  assert.equal(waiting.length >= 2, true, JSON.stringify(waiting));

  for (const index of [0, 1]) {
    const run = waiting[index];
    const wanted: H.TaskRunId = index === 0 ? u4.id : u5.id;

    // guarantee: G08p
    assert.ok(run !== undefined && invariants.isSameId(run, wanted), `the waiting unloads are first, in arrival order: ${JSON.stringify(waiting)}`);
  }

  // The gates open one at a time: each place that frees goes to the next waiting run in arrival order.
  const began = async (body: string, key: string): Promise<boolean> =>
    (await ledger.bodyStarts(url, body)).some((start) => start.key === key);

  await ledger.openGate(url, dockGate("u1"));
  await harness.waitUntil(async () => ((await began("unload", "u4")) ? true : undefined), {
    bound: STEP_BOUND,
    what: "u4 begins when u1 ends",
  });
  assert.equal(await began("unload", "u5"), false);
  assert.equal(await began("session", "pd"), false);
  await waitStarts(url, "unload", 4, "u1 released and u4 holds");
  assert.equal(await placeOf(app, u1), "PLACE_RELEASED");
  assert.equal(await placeOf(app, u4), "HOLDS_PLACE");
  assert.equal(await placeOf(app, u5), "WAITS_FOR_PLACE");
  await ledger.openGate(url, dockGate("u2"));
  await harness.waitUntil(async () => ((await began("unload", "u5")) ? true : undefined), {
    bound: STEP_BOUND,
    what: "u5 begins when u2 ends",
  });
  // guarantee: G08p
  assert.equal(await began("session", "pd"), false);
  assert.equal(await began("session", "pg"), false);
  await waitStarts(url, "unload", 5, "u2 released and u5 holds");
  assert.equal(await placeOf(app, u2), "PLACE_RELEASED");
  assert.equal(await placeOf(app, u5), "HOLDS_PLACE");
  await ledger.openGate(url, dockGate("u3"));
  await harness.waitUntil(async () => ((await began("session", "pd")) ? true : undefined), {
    bound: STEP_BOUND,
    what: "the parent child session begins when u3 ends",
  });
  await harness.waitUntil(async () => ((await began("session", "pg")) ? true : undefined), {
    bound: STEP_BOUND,
    what: "the graph child session begins after it",
  });
  await ledger.openGate(url, dockGate("u4"));
  await ledger.openGate(url, dockGate("u5"));
  const parentEnd = await helpers.waitForEnd(app, parent.run, { bound: STEP_BOUND });
  const graphEnd = await helpers.waitForEnd(app, graph.run, { bound: STEP_BOUND });
  const expectedSession = (ref: string): unknown => ({ kind: "COMPLETED", value: { ref } });

  assert.deepEqual(parentEnd, expectedSession("pd"), `${JSON.stringify(parentEnd)}: ${await helpers.describeRun(app, parent.run)}`);
  assert.deepEqual(graphEnd, expectedSession("pg"), `${JSON.stringify(graphEnd)}: ${await helpers.describeRun(app, graph.run)}`);
  const unloadEnds: unknown[] = [];

  for (const [index, run] of unloads.entries()) {
    const number = index + 1;
    const unloadEnd = await app.wait(run, { maxWait: STEP_BOUND });

    assert.deepEqual(
      unloadEnd,
      { kind: "COMPLETED", value: { ref: `u${String(number)}` } },
      `${String(number)}: ${JSON.stringify(unloadEnd)}`,
    );
    unloadEnds.push(unloadEnd);
  }

  const sessionStarts = await ledger.startTimes(url, "session");
  const pdStart = sessionStarts.get("pd")?.[0];
  const pgStart = sessionStarts.get("pg")?.[0];

  assert.ok(pdStart !== undefined && pgStart !== undefined, JSON.stringify(sessionStarts));
  assert.ok(pdStart < pgStart, JSON.stringify(sessionStarts));
  assert.deepEqual(await holders(app, DOCK_NAME, "HOLDS_PLACE"), []);

  // limit_where per_key|caller_start: door A twice and door B: B and the first A run, the second A waits.
  const doors = new Map<string, H.DurableRunRef<DoorIn, DoorOut, never>>();

  for (const [door, number] of [["A", 1], ["A", 2], ["B", 1]] as const) {
    const started = await app.start(prog.doorSession, { door, number });

    assert.equal(started.kind, "STARTED", JSON.stringify(started));

    if (started.kind !== "STARTED") {
      return;
    }

    doors.set(`${door}:${String(number)}`, started.run);
  }

  const doorA1 = doors.get("A:1");
  const doorA2 = doors.get("A:2");
  const doorB1 = doors.get("B:1");

  assert.ok(doorA1 !== undefined && doorA2 !== undefined && doorB1 !== undefined, "missing doors");
  await waitPlaces(app, DOOR_NAME, {
    holding: [doorA1],
    waiting: [doorA2],
    key: "A",
    what: "door A: one holder, one waiting",
  });
  await waitPlaces(app, DOOR_NAME, {
    holding: [doorB1],
    waiting: [],
    key: "B",
    what: "door B holds its own place",
  });
  await waitStarts(url, "door", 2, "the first run of each door at its gate");
  assert.deepEqual(
    (await ledger.bodyStarts(url, "door")).map((start) => start.key).sort(),
    ["A:1", "B:1"],
  );
  assert.equal(await placeOf(app, doorA1), "HOLDS_PLACE");
  assert.equal(await placeOf(app, doorA2), "WAITS_FOR_PLACE");
  assert.equal(await placeOf(app, doorB1), "HOLDS_PLACE");
  await ledger.openGate(url, doorGate("A", 1));
  await waitStarts(url, "door", 3, "the second run of door A begins after the first ended");
  assert.equal(await placeOf(app, doorA1), "PLACE_RELEASED");
  assert.equal(await placeOf(app, doorA2), "HOLDS_PLACE");
  await ledger.openGate(url, doorGate("A", 2));
  await ledger.openGate(url, doorGate("B", 1));
  const doorEnds: Record<string, unknown> = {};

  for (const [label, run] of doors) {
    const [door, number] = label.split(":");

    assert.ok(door !== undefined && number !== undefined, label);
    const doorEnd = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });
    const expected = { kind: "COMPLETED", value: { door, number: Number(number) } };

    assert.deepEqual(doorEnd, expected, `${label}: ${JSON.stringify(doorEnd)}`);
    await invariants.checkWorkflowEnd(app, run, "COMPLETED", expected);
    doorEnds[label] = doorEnd;
  }

  // limit_where held_by_quarantined|caller_start: a session that raises is quarantined and keeps its place.
  const bad = await app.start(prog.dockSession, { ref: "bad", raises: true });

  assert.equal(bad.kind, "STARTED", JSON.stringify(bad));

  if (bad.kind !== "STARTED") {
    return;
  }

  await harness.waitUntil(
    async () => {
      const read = await app.state(bad.run);

      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      return read.kind === "FOUND" && read.value.state.kind === "QUARANTINED" ? true : undefined;
    },
    { bound: STEP_BOUND, what: "the raising session quarantined" },
  );
  invariants.assertSameIds(
    (await holders(app, DOCK_NAME, "HOLDS_PLACE")) as readonly Id[],
    [bad.run.id],
    "the quarantined session holds its place",
  );
  const cancelled = await app.cancel(bad.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

  assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
  const badEnd = await helpers.waitForEnd(app, bad.run, { bound: STEP_BOUND });

  const badOutcome = badEnd as {
    readonly kind?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  assert.equal(badOutcome.kind, "NOT_COMPLETED", JSON.stringify(badEnd));
  assert.equal(badOutcome.reason?.kind, "CANCELLED", JSON.stringify(badEnd));
  assert.equal(badOutcome.reason?.code, "CANCELLED_BY_OPERATOR", JSON.stringify(badEnd));
  await invariants.checkEndReads(
    app,
    bad.run,
    "CANCELLED",
    (outcome) => {
      const value = outcome as {
        readonly kind?: string;
        readonly reason?: { readonly kind?: string; readonly code?: string };
      };

      return value.kind === "NOT_COMPLETED"
        && value.reason?.kind === "CANCELLED"
        && value.reason?.code === "CANCELLED_BY_OPERATOR";
    },
    { subject: "bad session" },
  );
  assert.deepEqual(await holders(app, DOCK_NAME, "HOLDS_PLACE"), []);
  assert.equal(await placeOf(app, bad.run), "PLACE_RELEASED");

  // limit_where reuse_delay|caller_send: the second cool_down begins no earlier than the reuse delay after the first
  // run took its place.
  const firstCool = await app.send(prog.coolDown, { ref: "c1" });
  const secondCool = await app.send(prog.coolDown, { ref: "c2" });

  assert.equal(firstCool.kind, "SENT", JSON.stringify(firstCool));
  assert.equal(secondCool.kind, "SENT", JSON.stringify(secondCool));

  if (firstCool.kind !== "SENT" || secondCool.kind !== "SENT") {
    return;
  }

  const firstCoolEnd = await app.wait(firstCool.run, { maxWait: STEP_BOUND });

  assert.deepEqual(firstCoolEnd, { kind: "COMPLETED", value: { ref: "c1" } }, JSON.stringify(firstCoolEnd));
  const secondCoolEnd = await app.wait(secondCool.run, { maxWait: STEP_BOUND });

  assert.deepEqual(secondCoolEnd, { kind: "COMPLETED", value: { ref: "c2" } }, JSON.stringify(secondCoolEnd));
  const firstState = await app.state(firstCool.run);

  assert.equal(firstState.kind, "FOUND", JSON.stringify(firstState));
  const coolStarts = await ledger.startTimes(url, "cool");
  const c2Start = coolStarts.get("c2")?.[0];

  assert.ok(c2Start !== undefined, JSON.stringify(coolStarts));
  const gapMicros = c2Start - (firstState.kind === "FOUND" ? microsOf(firstState.value.sentAt) : 0);
  const gapMs = gapMicros / 1000;

  assert.ok(
    gapMs >= harness.durationMs(COOL_REUSE_DELAY),
    `the second cool_down began ${String(gapMs)} ms after the first run took its place`,
  );
  assert.deepEqual(await holders(app, COOL_NAME, "HOLDS_PLACE"), []);

  // Place progression: every limited run that ended released its place.
  const limitedRuns: (invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef)[] = [
    ...unloads,
    ...doors.values(),
    firstCool.run,
    secondCool.run,
    lateUnload.run,
    lateSession.run,
    bad.run,
  ];

  for (const run of limitedRuns) {
    assert.equal(await placeOf(app, run), "PLACE_RELEASED", run.id.toText());
  }

  const pdId = await invariants.stepRunId(app, parent.run, 1, prog.dockSession);
  const pgId = await invariants.stepRunId(app, graph.run, "session", prog.dockSession);

  assert.ok(pdId !== undefined && pgId !== undefined, `${String(pdId)} ${String(pgId)}`);

  for (const id of [pdId, pgId]) {
    const run = prog.dockSession.ref(id as H.WorkflowRunId);

    assert.equal(await placeOf(app, run), "PLACE_RELEASED", run.id.toText());
  }

  // outcome_everywhere and lineage.
  await invariants.checkWorkflowEnd(app, parent.run, "COMPLETED", parentEnd);
  await invariants.checkWorkflowEnd(app, graph.run, "COMPLETED", graphEnd);
  const pdRef = prog.dockSession.ref(pdId as H.WorkflowRunId);
  const pgRef = prog.dockSession.ref(pgId as H.WorkflowRunId);
  const pdEnd = await app.wait(pdRef, { maxWait: H.Duration.microseconds(0) });
  const pgEnd = await app.wait(pgRef, { maxWait: H.Duration.microseconds(0) });

  assert.deepEqual(pdEnd, { kind: "COMPLETED", value: { ref: "pd" } }, JSON.stringify(pdEnd));
  assert.deepEqual(pgEnd, { kind: "COMPLETED", value: { ref: "pg" } }, JSON.stringify(pgEnd));
  await invariants.checkWorkflowEnd(app, pdRef, "COMPLETED", pdEnd);
  await invariants.checkWorkflowEnd(app, pgRef, "COMPLETED", pgEnd);

  const callerOrigins: readonly (readonly [invariants.AnyWorkflowRunRef, H.Origin])[] = [
    [parent.run, { kind: "SENT_BY_CALLER" }],
    [graph.run, { kind: "SENT_BY_CALLER" }],
    [lateSession.run, { kind: "SENT_BY_CALLER" }],
    [bad.run, { kind: "SENT_BY_CALLER" }],
  ];

  for (const [run, origin] of callerOrigins) {
    await invariants.checkOrigin(app, run, origin);
  }

  const readStep = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    step: number | string,
    definition: unknown,
  ) => Promise<{ readonly kind: string; readonly value?: { readonly facts: H.StepFacts } }>;

  for (const [childRun, parentRun, parentStepNumber] of [
    [pdRef, parent.run, 1],
    [pgRef, graph.run, "session"],
  ] as const) {
    const parentStep = await readStep.call(app, parentRun, parentStepNumber, prog.dockSession);

    assert.equal(parentStep.kind, "FOUND", JSON.stringify(parentStep));
    const parentFacts = parentStep.value?.facts;

    assert.ok(parentFacts !== undefined && parentFacts.state === "ENDED", JSON.stringify(parentStep));

    if (parentFacts === undefined || parentFacts.state !== "ENDED") {
      throw new Error(`no ended step facts: ${JSON.stringify(parentStep)}`);
    }

    await invariants.checkOrigin(app, childRun, {
      kind: "SENT_BY_RUN",
      runId: parentRun.id,
      step: parentFacts.number,
    });
  }

  // history_matches_effects: the task run of every unload, session, door and cool body has one completed attempt,
  // its origin, and its effect; the late unload and sessions have no attempt.
  const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
  const taskOrigins = new Map<string, H.Origin>();
  const taskReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [];
  const zeroWait = H.Duration.microseconds(0);

  for (const [index, run] of unloads.entries()) {
    const number = index + 1;
    const label = `u${String(number)}`;
    const unloadAttempts = await invariants.attempts(app, run);

    assert.equal(unloadAttempts.length, 1, `${String(number)}: ${JSON.stringify(unloadAttempts)}`);
    const onlyAttempt = unloadAttempts[0];

    assert.ok(
      onlyAttempt !== undefined && onlyAttempt.kind === "ENDED" && onlyAttempt.end.kind === "ATTEMPT_COMPLETED",
      `${String(number)}: ${JSON.stringify(unloadAttempts)}`,
    );
    await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
    taskRuns.set(invariants.pairKey("unload", label), run);
    taskOrigins.set(invariants.pairKey("unload", label), { kind: "SENT_BY_CALLER" });
    const unloadEnd = unloadEnds[index];

    assert.ok(unloadEnd !== undefined, `no end of ${label}`);
    taskReads.push([run, unloadEnd]);
  }

  for (const [label, run] of doors) {
    const step = await readStep.call(app, run, 1, prog.doorHold);

    assert.equal(step.kind, "FOUND", `${label}: ${JSON.stringify(step)}`);
    const facts = step.value?.facts;

    assert.ok(
      facts !== undefined && "run" in facts && facts.run.kind === "RUN",
      `${label}: ${JSON.stringify(facts)}`,
    );

    if (facts === undefined || !("run" in facts) || facts.run.kind !== "RUN") {
      throw new Error(`door step has no task run: ${JSON.stringify(step)}`);
    }

    const taskRun = prog.doorHold.ref(facts.run.runId as never);
    const doorAttempts = await invariants.attempts(app, taskRun);

    assert.equal(doorAttempts.length, 1, `${label}: ${JSON.stringify(doorAttempts)}`);
    const onlyDoorAttempt = doorAttempts[0];

    assert.ok(
      onlyDoorAttempt !== undefined
        && onlyDoorAttempt.kind === "ENDED"
        && onlyDoorAttempt.end.kind === "ATTEMPT_COMPLETED",
      `${label}: ${JSON.stringify(doorAttempts)}`,
    );
    taskRuns.set(invariants.pairKey("door", label), taskRun);
    taskOrigins.set(invariants.pairKey("door", label), {
      kind: "SENT_BY_RUN",
      runId: run.id,
      step: facts.number,
    });
    const doorEnd = doorEnds[label];

    assert.ok(doorEnd !== undefined, `no end of door ${label}`);
    taskReads.push([taskRun, doorEnd]);
  }

  for (const [ref, key] of [[pdRef, "pd"], [pgRef, "pg"]] as const) {
    const step = await readStep.call(app, ref, 1, prog.logSession);

    assert.equal(step.kind, "FOUND", `${key}: ${JSON.stringify(step)}`);
    const facts = step.value?.facts;

    assert.ok(
      facts !== undefined && "run" in facts && facts.run.kind === "RUN",
      `${key}: ${JSON.stringify(facts)}`,
    );

    if (facts === undefined || !("run" in facts) || facts.run.kind !== "RUN") {
      throw new Error(`session step has no task run: ${JSON.stringify(step)}`);
    }

    const taskRun = prog.logSession.ref(facts.run.runId as never);
    const sessionAttempts = await invariants.attempts(app, taskRun);

    assert.equal(sessionAttempts.length, 1, `${key}: ${JSON.stringify(sessionAttempts)}`);
    const onlySessionAttempt = sessionAttempts[0];

    assert.ok(
      onlySessionAttempt !== undefined
        && onlySessionAttempt.kind === "ENDED"
        && onlySessionAttempt.end.kind === "ATTEMPT_COMPLETED",
      `${key}: ${JSON.stringify(sessionAttempts)}`,
    );
    const sessionEnd = await app.wait(taskRun, { maxWait: zeroWait });

    assert.deepEqual(sessionEnd, { kind: "COMPLETED", value: { ref: key } }, JSON.stringify(sessionEnd));
    taskRuns.set(invariants.pairKey("session", key), taskRun);
    taskOrigins.set(invariants.pairKey("session", key), {
      kind: "SENT_BY_RUN",
      runId: ref.id,
      step: facts.number,
    });
    taskReads.push([taskRun, { kind: "COMPLETED", value: { ref: key } }]);
  }

  for (const [run, check, outcome] of [
    [firstCool.run, "c1", firstCoolEnd],
    [secondCool.run, "c2", secondCoolEnd],
  ] as const) {
    const coolAttempts = await invariants.attempts(app, run);

    assert.equal(coolAttempts.length, 1, `${check}: ${JSON.stringify(coolAttempts)}`);
    const onlyCoolAttempt = coolAttempts[0];

    assert.ok(
      onlyCoolAttempt !== undefined
        && onlyCoolAttempt.kind === "ENDED"
        && onlyCoolAttempt.end.kind === "ATTEMPT_COMPLETED",
      `${check}: ${JSON.stringify(coolAttempts)}`,
    );
    await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
    taskRuns.set(invariants.pairKey("cool", check), run);
    taskOrigins.set(invariants.pairKey("cool", check), { kind: "SENT_BY_CALLER" });
    taskReads.push([run, outcome]);
  }

  assert.deepEqual(await invariants.attempts(app, lateUnload.run), []);
  await helpers.checkAttemptsMatchLedger(app, url, taskRuns);

  for (const [key, taskRun] of taskRuns) {
    const origin = taskOrigins.get(key);

    assert.ok(origin !== undefined, `no origin of ${key}`);
    await invariants.checkOrigin(app, taskRun, origin);
  }

  await helpers.checkFreshAppReads(prog.definitions, url, [
    [parent.run, parentEnd],
    [graph.run, graphEnd],
    [pdRef, pdEnd],
    [pgRef, pgEnd],
    [lateUnload.run, lateUnloadEnd],
    [lateSession.run, lateSessionEnd],
    [bad.run, badEnd],
    ...taskReads,
  ]);

  // effects_once and bodies_bounded: every begun run ran once; the late runs never began.
  await invariants.checkEffectsOnce(url, {
    unload: new Set(["u1", "u2", "u3", "u4", "u5"]),
    session: new Set(["pd", "pg"]),
    door: new Set(["A:1", "A:2", "B:1"]),
    cool: new Set(["c1", "c2"]),
  });
  const starts: Record<string, number> = {};

  for (let number = 1; number <= 5; number += 1) {
    starts[invariants.pairKey("unload", `u${String(number)}`)] = 1;
  }

  starts[invariants.pairKey("session", "pd")] = 1;
  starts[invariants.pairKey("session", "pg")] = 1;
  starts[invariants.pairKey("cool", "c1")] = 1;
  starts[invariants.pairKey("cool", "c2")] = 1;

  for (const key of ["A:1", "A:2", "B:1"]) {
    starts[invariants.pairKey("door", key)] = 1;
  }

  await invariants.checkBodyStarts(url, starts);
  await invariants.checkNoStuckRun(app);
}

async function runPausedHolder(app: H.Horsies, prog: Program, url: string): Promise<void> {
  const holder = await helpersH.startWorkflow(app, prog.doorSession, { door: "A", number: 1 });

  await mix.waitBodyStarts(url, "door", "A:1", 1);
  const waiter = await helpersH.startWorkflow(app, prog.doorSession, { door: "A", number: 2 });

  await waitPlaces(app, DOOR_NAME, {
    holding: [holder],
    waiting: [waiter],
    key: "A",
    what: "one holder, one waiting run",
  });
  const paused = await app.pause(holder, { reason: "scenario" });

  assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));

  // The step of the paused run ends, so the run has no open work left: it stays open by its pause alone.
  await ledger.openGate(url, doorGate("A", 1));
  const step = await mix.taskStepRun(app, holder, 1, prog.doorHold);
  const stepEnd = await app.wait(step, { maxWait: STEP_BOUND });

  assert.deepEqual(stepEnd, { kind: "COMPLETED", value: { door: "A", number: 1 } }, JSON.stringify(stepEnd));
  await helpersG.passDatabaseTime(app, PAUSED_FOR, "the pause");
  const state = await app.state(holder);

  assert.ok(state.kind === "FOUND" && state.value.state.kind === "PAUSED", JSON.stringify(state));
  const held = await holders(app, DOOR_NAME, "HOLDS_PLACE", "A");
  const waiting = await holders(app, DOOR_NAME, "WAITS_FOR_PLACE", "A");

  // guarantee: R09p
  assert.deepEqual(
    [held.map((id) => id.toText()), waiting.map((id) => id.toText())],
    [[holder.id.toText()], [waiter.id.toText()]],
    "the paused run lost its place",
  );
  const begun = (await ledger.bodyStarts(url, "door")).map((start) => start.key);

  // guarantee: R09p
  assert.deepEqual(begun, ["A:1"], "the waiting run began");

  const resumed = await app.resume(holder, { reason: "scenario" });

  assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
  const holderEnd = await helpers.waitForEnd(app, holder, { bound: STEP_BOUND });

  assert.deepEqual(holderEnd, { kind: "COMPLETED", value: { door: "A", number: 1 } }, JSON.stringify(holderEnd));
  await waitPlaces(app, DOOR_NAME, {
    holding: [waiter],
    waiting: [],
    key: "A",
    what: "the place goes to the waiting run",
  });
  await ledger.openGate(url, doorGate("A", 2));
  const waiterEnd = await helpers.waitForEnd(app, waiter, { bound: STEP_BOUND });

  assert.deepEqual(waiterEnd, { kind: "COMPLETED", value: { door: "A", number: 2 } }, JSON.stringify(waiterEnd));
  await invariants.checkEffectsOnce(url, { door: new Set(["A:1", "A:2"]) });
  await invariants.checkNoStuckRun(app);
}

describe("LIM-02 wait limits keep arrival order and honour deadlines bounds delays keys and quarantine", () => {
  for (const mode of MODES) {
    test(`lim_02_wait_limits_keep_arrival_order_and_honour_deadlines_bounds_delays_keys_and_quarantine [${mode}]`, async () => {
      await harness.withScenario("lim02_dock", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`dock:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          await runDock(app, prog, url);
        });
      });
    }, 360_000);

    test(`lim_02_a_paused_run_keeps_its_place_and_the_run_that_waits_for_it_does_not_begin [${mode}]`, async () => {
      await harness.withScenario("lim02_paused_holder", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`dock:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          await runPausedHolder(app, prog, url);
        });
      });
    }, 240_000);
  }
});
