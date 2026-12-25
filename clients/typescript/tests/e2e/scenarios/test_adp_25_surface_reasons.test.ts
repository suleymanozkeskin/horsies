// Feature-surface tests: quarantines, refusal reasons, outcomes, records and the definition options of the durable
// and operator surfaces, on real workers and a real PostgreSQL server.

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import * as otel from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";
import { getAddon, unwrapSync } from "../../../horsies/src/engine/bridge.ts";

import { CLOSED_PORT_GIVE_UP } from "../../support/give_up_bounds.ts";
import { neutral } from "../../support/neutral_outcomes.ts";
import { withTempDatabase } from "../../support/pg.ts";
import * as helpers from "./helpers.ts";
import { comparable } from "./helpers_feed.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  DRAIN_DEADLINE_SECONDS,
  Declined,
  END_WINDOW,
  Extra,
  Go,
  OUTBOX_NAME,
  OUTBOX_URL_VARIABLE,
  POSITION_NAMES,
  gateName,
  program,
} from "./programs/surface_reasons.ts";
import { isInstant } from "../../../horsies/src/engine/value_kinds.ts";
import { microsOf } from "./time.ts";

const LOCATOR = "surface_reasons:shared_async";
const CRASH_ONE_LOCATOR = "surface_reasons_crash_one:shared_async";
const DRAIN_CLOCK_LOCATOR = "surface_reasons_drain_clock:shared_async";
const SUBSET_LOCATOR = "surface_reasons_subset:shared_async";
const OUTBOX_LOCATOR = "surface_reasons_outbox:shared_async";

/** The bound of one run or one answer of the Python tests of this file. */
const BOUND = H.Duration.seconds(90);
const READER_LAG = H.Duration.minutes(10);
const FEED_WAIT = H.Duration.milliseconds(500);

/** Asserts the kind of an outcome and narrows to it. */
function mustBe<T extends { readonly kind: string }, K extends T["kind"]>(
  value: T,
  kind: K,
  note = "",
): asserts value is Extract<T, { readonly kind: K }> {
  assert.equal(value.kind, kind, `${note}${JSON.stringify(value)}`);
}

/** The kind and the code of a reason, for one assertion that names both. */
async function bodyStarted(url: string, body: string, key: string, what: string): Promise<ledger.BodyStart> {
  return await harness.waitUntil(
    async () => (await ledger.bodyStarts(url, body)).find((start) => start.key === key),
    { bound: harness.STEP_BOUND, what },
  );
}

async function completedValue<T>(
  waited: Promise<{ readonly kind: string; readonly value?: T }>,
): Promise<T> {
  const end = await waited;

  assert.equal(end.kind, "COMPLETED", JSON.stringify(end));

  if (end.value === undefined) {
    assert.fail(`a completed run with no value: ${JSON.stringify(end)}`);
  }

  return end.value;
}

function uuid7BornAt(born: Date): string {
  const raw = Buffer.alloc(16);

  raw.writeUIntBE(born.getTime(), 0, 6);
  randomBytes(10).copy(raw, 6);
  raw[6] = ((raw[6] ?? 0) & 0x0f) | 0x70;
  raw[8] = ((raw[8] ?? 0) & 0x3f) | 0x80;
  const hex = raw.toString("hex");

  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/** The id of a task run that no database holds, made at `born`. */
function unknownTaskRunId(born: Date): H.TaskRunId {
  const made = unwrapSync("formatTaskRunId", () => getAddon().formatTaskRunId(uuid7BornAt(born)));
  const parsed = H.TaskRunId.parse(helpersH.must(made.value, JSON.stringify(made)));

  mustBe(parsed, "OK");

  return parsed.value;
}

/** The id of a workflow run that no database holds, made at `born`. */
function unknownWorkflowRunId(born: Date): H.WorkflowRunId {
  const made = unwrapSync("formatWorkflowRunId", () => getAddon().formatWorkflowRunId(uuid7BornAt(born)));
  const parsed = H.WorkflowRunId.parse(helpersH.must(made.value, JSON.stringify(made)));

  mustBe(parsed, "OK");

  return parsed.value;
}

test("surface_02_durable_body_quarantine_reasons", async () => {
  await harness.withScenario("surface02_quarantine", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const quarantinedBy = async (
        workflow: H.DurableFunctionDefinition<{ readonly label: string }, { readonly label: string }, never>,
        label: string,
        reason: H.QuarantineReason,
        detailPart: string,
      ): Promise<void> => {
        const started = await harness.whenRangeOpen(() => app.start(workflow, { label }));

        mustBe(started, "STARTED");
        const run = started.run;
        const held = await helpersH.waitQuarantined(app, run, { what: `${label} quarantined with ${reason}` });

        // guarantee: D65p
        assert.equal(held.reason, reason, `quarantine reason of ${label}: ${JSON.stringify(held)}`);
        assert.ok(held.detail.includes(detailPart), `${label}: ${held.detail}`);
        assert.deepEqual(await invariants.steps(app, run), [], label);
        const cancelled = await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason: "surface: end" });

        mustBe(cancelled, "APPLIED", `${label}: `);
        const end = await app.wait(run, { maxWait: harness.STEP_BOUND });

        mustBe(end, "NOT_COMPLETED", `${label}: `);
        mustBe(end.reason, "CANCELLED", `${label}: `);
        // guarantee: R33p
        assert.equal(end.reason.code, "CANCELLED_BY_OPERATOR", `cancel cause of the quarantined run: ${label}: ${JSON.stringify(end)}`);
      };

      await quarantinedBy(prog.sendMissing, "send-missing", "SENT_RUN_NOT_IN_DEFINITIONS", "sr_ghost_task");
      await quarantinedBy(prog.endHookMissing, "hook-missing", "END_HOOK_TARGET_NOT_IN_DEFINITIONS", "sr_ghost_hook");
      await quarantinedBy(prog.stepDeploy, "step-deploy", "STEP_START_DEPLOYMENT_PROBLEM", "RETENTION_CLASS_NOT_REGISTERED");
      await quarantinedBy(prog.segmenter, "segment-version", "NEW_SEGMENT_VERSION_NOT_REGISTERED", "version 2");
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_ending_run_refuses_signal_fail_and_keyed_calls", async () => {
  await harness.withScenario("surface02_ending", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const key = H.Once.forever("sr-keyed-key");
      const keyed = (dedupKey: string) => ({ key, matchKey: "keyed", dedupKey });

      const first = await harness.whenRangeOpen(() =>
        app.signalOrStart(prog.keyed, { label: "keyed" }, Go, { note: "start" }, keyed("keyed-start"))
      );

      assert.equal(first.kind, "STARTED_WITH_SIGNAL", JSON.stringify(first));

      if (first.kind !== "STARTED_WITH_SIGNAL") {
        return;
      }

      const run = first.run;

      await harness.waitUntil(
        async () => {
          const starts = await ledger.bodyStarts(url, "sr_gated");

          return starts.some((start) => start.key === "keyed:step") ? true : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the keyed run step at its gate" },
      );
      const cancelled = await app.cancel(run, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason: "surface: end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      await harness.waitUntil(
        async () => {
          const state = await app.state(run);

          return state.kind === "FOUND" && state.value.state.kind === "OPEN" && state.value.state.code === "ENDING"
            ? true
            : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the keyed run ENDING" },
      );

      const lateSignal = await app.signal(run, Go, { note: "late" }, { matchKey: "keyed" });

      // guarantee: R14p
      assert.ok(
        lateSignal.kind === "NOT_SIGNALED"
          && lateSignal.reason.kind === "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING"
          && lateSignal.reason.code === "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        `reason of the signal to an ending run: ${JSON.stringify(lateSignal)}`,
      );

      const lateFail = await app.fail(run, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason: "surface: fail" });

      assert.ok(
        lateFail.kind === "NOT_APPLIED"
          && lateFail.reason.kind === "COMMAND_NOT_ALLOWED_IN_STATE"
          && lateFail.reason.code === "COMMAND_NOT_ALLOWED_IN_STATE"
          && lateFail.reason.state === "ENDING",
        JSON.stringify(lateFail),
      );

      const lateKeyed = await app.signalOrStart(prog.keyed, { label: "keyed" }, Go, { note: "again" }, keyed("keyed-again"));

      assert.ok(
        lateKeyed.kind === "NOT_SIGNALED_OR_STARTED"
          && lateKeyed.reason.kind === "KEY_RUN_ENDING"
          && lateKeyed.reason.code === "KEY_RUN_ENDING"
          && invariants.isSameId(lateKeyed.reason.run, run.id),
        JSON.stringify(lateKeyed),
      );

      await ledger.openGate(url, gateName("keyed:step"));
      const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

      assert.ok(
        end.kind === "NOT_COMPLETED" && (end.reason as { readonly code?: unknown }).code === "CANCELLED_BY_OPERATOR",
        JSON.stringify(end),
      );

      const afterEnd = await app.signalOrStart(prog.keyed, { label: "keyed" }, Go, { note: "after end" }, keyed("keyed-after end"));

      assert.ok(
        afterEnd.kind === "NOT_SIGNALED_OR_STARTED"
          && afterEnd.reason.kind === "KEY_RUN_ENDED_KEY_KEPT_FOREVER"
          && afterEnd.reason.code === "KEY_RUN_ENDED_KEY_KEPT_FOREVER"
          && invariants.isSameId(afterEnd.reason.endedRun, run.id),
        JSON.stringify(afterEnd),
      );
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_a_paused_run_quarantines_on_a_wake_up_crash_and_unblock_returns_it_to_paused", async () => {
  await harness.withScenario("surface02_paused_crash", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(CRASH_ONE_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const started = await harness.whenRangeOpen(() => app.start(prog.pausePoison, { label: "paused" }));

      mustBe(started, "STARTED");
      const run = started.run;
      const wakeUp = await bodyStarted(url, "sr_pause_kill", "paused", "the inline step of the wake-up at its gate");
      const paused = await app.pause(run, { reason: "surface: pause the running wake-up" });

      mustBe(paused, "APPLIED");
      const beforeKill = await app.state(run);

      mustBe(beforeKill, "FOUND");
      mustBe(beforeKill.value.state, "PAUSED");
      assert.equal(beforeKill.value.state.pauseReason, "OPERATOR", JSON.stringify(beforeKill.value));
      process.kill(wakeUp.pid, "SIGKILL");

      const held = await harness.waitUntil(
        async () => {
          const state = await app.state(run);

          mustBe(state, "FOUND");

          return state.value.state.kind === "QUARANTINED_WHILE_PAUSED" ? state.value.state : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the paused run quarantined at the wake-up crash limit" },
      );

      // guarantee: G19
      assert.equal(held.quarantine.reason, "WAKE_UP_CRASH_LIMIT_REACHED", `quarantine reason of the paused run: ${JSON.stringify(held)}`);
      assert.equal(held.pauseReason, "OPERATOR", JSON.stringify(held));
      assert.equal(typeof held.quarantine.detail, "string", JSON.stringify(held));
      const state = await app.state(run);

      mustBe(state, "FOUND");
      // The neutral form has the text of the quarantine id; two ids of one quarantine are two objects.
      assert.deepEqual(neutral(state.value.state), neutral(held));
      assert.deepEqual(
        [...state.value.allowedCommands].sort(),
        ["CANCEL", "FAIL", "MOVE_TO_VERSION", "RESUME", "UNBLOCK"],
      );

      const unblocked = await app.unblock(run, {
        quarantine: held.quarantine.id,
        reason: "surface: unblock the paused run",
      });

      mustBe(unblocked, "APPLIED");
      const pausedState = await app.state(run);

      mustBe(pausedState, "FOUND");
      mustBe(pausedState.value.state, "PAUSED", `state after the unblock of a paused run: `);
      // guarantee: R41p
      assert.equal(pausedState.value.state.pauseReason, "OPERATOR", `state after the unblock of a paused run: ${JSON.stringify(pausedState.value)}`);
      assert.deepEqual([...pausedState.value.allowedCommands].sort(), ["CANCEL", "FAIL", "MOVE_TO_VERSION", "RESUME"]);

      const cancelled = await app.cancel(run, {
        runningSteps: "STOP_RUNNING_STEPS",
        reason: "surface: cancel the paused run",
      });

      mustBe(cancelled, "APPLIED");
      const end = await app.wait(run, { maxWait: harness.STEP_BOUND });

      mustBe(end, "NOT_COMPLETED");
      mustBe(end.reason, "CANCELLED");
      assert.equal(end.reason.code, "CANCELLED_BY_OPERATOR", JSON.stringify(end));
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_single_run_reason_refusals", async () => {
  await harness.withScenario("surface02_single_run", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // COMMAND_ON_OWN_RUN: a task body cancels its own run.
      const own = await harness.whenRangeOpen(() => app.send(prog.ownCommand, { label: "own" }));

      mustBe(own, "SENT");
      const report = await completedValue(app.wait(own.run, { maxWait: BOUND }));

      assert.equal(report.outcome_kind, "NOT_APPLIED", JSON.stringify(report));
      assert.equal(report.reason_kind, "COMMAND_ON_OWN_RUN", `reason of the cancel of the own run: ${JSON.stringify(report)}`);
      assert.equal(report.subject_call, "CANCEL_RUN", JSON.stringify(report));

      // RUN_OF_ANOTHER_DEFINITION: a task ref names a run of another task.
      const echo = await harness.whenRangeOpen(() => app.send(prog.echo, { label: "echo" }));

      mustBe(echo, "SENT");
      const decline = await harness.whenRangeOpen(() => app.send(prog.decline, { label: "decline" }));

      mustBe(decline, "SENT");
      const declined = await app.wait(decline.run, { maxWait: BOUND });

      assert.equal(declined.kind, Declined.code, JSON.stringify(declined));
      const wrong = await app.state(prog.echo.ref(decline.run.id));

      mustBe(wrong, "NOT_READ");
      mustBe(wrong.reason, "RUN_OF_ANOTHER_DEFINITION");
      assert.equal(wrong.reason.code, "RUN_OF_ANOTHER_DEFINITION", JSON.stringify(wrong));
      assert.deepEqual(wrong.reason.found, { kind: "TASK", name: "sr_decline" }, JSON.stringify(wrong));

      // RERUN_SOURCE_IS_CHILD: a child workflow run is rerun through its root.
      const parentStart = await harness.whenRangeOpen(() => app.start(prog.parent, { label: "parent" }));

      mustBe(parentStart, "STARTED");
      const parentRun = parentStart.run;

      assert.deepEqual(await completedValue(app.wait(parentRun, { maxWait: BOUND })), { label: "parent:child" });
      const childId = await invariants.stepRunId(app, parentRun, 1, prog.child);

      assert.equal(childId?.kind, "WORKFLOW_RUN_ID", JSON.stringify(childId));
      const rerun = await app.rerun(prog.child.ref(childId as H.WorkflowRunId), { reason: "surface: rerun child" });

      mustBe(rerun, "NOT_RERUN");
      mustBe(rerun.reason, "RERUN_SOURCE_IS_CHILD");
      assert.equal(rerun.reason.code, "RERUN_SOURCE_IS_CHILD", JSON.stringify(rerun));
      assert.ok(invariants.isSameId(rerun.reason.root, parentRun.id), JSON.stringify(rerun));

      // QUARANTINE_NOT_CURRENT: unblock with a stale quarantine id.
      const raised = await harness.whenRangeOpen(() => app.start(prog.alwaysRaise, { label: "raise" }));

      mustBe(raised, "STARTED");
      const run = raised.run;
      const first = await helpersH.waitQuarantined(app, run, { what: "the first quarantine of the raising run" });

      assert.equal(first.reason, "WORKFLOW_CODE_RAISED", JSON.stringify(first));
      const unblocked = await app.unblock(run, { quarantine: first.id, reason: "surface: first unblock" });

      mustBe(unblocked, "APPLIED");

      const second = await harness.waitUntil(
        async () => {
          const held = await helpersH.quarantineOf(app, run);

          return held !== undefined && !invariants.isSameId(held.id, first.id) ? held : undefined;
        },
        { bound: harness.STEP_BOUND, what: "a second quarantine of the raising run" },
      );

      const stale = await app.unblock(run, { quarantine: first.id, reason: "surface: stale unblock" });

      mustBe(stale, "NOT_APPLIED");
      mustBe(stale.reason, "QUARANTINE_NOT_CURRENT");
      assert.equal(stale.reason.code, "QUARANTINE_NOT_CURRENT", JSON.stringify(stale));
      assert.equal(stale.reason.current?.toText(), second.id.toText(), JSON.stringify(stale));
      assert.equal(stale.reason.subject.call, "UNBLOCK_WORKFLOW_RUN", JSON.stringify(stale));
      const cancelled = await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason: "surface: end" });

      mustBe(cancelled, "APPLIED");
      const end = await app.wait(run, { maxWait: harness.STEP_BOUND });

      mustBe(end, "NOT_COMPLETED");
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_feed_and_step_reason_refusals", async () => {
  await harness.withScenario("surface02_feed_step", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // FEED_POSITION_AHEAD_OF_READER: read after a position above the feed.
      const registered = await app.feed.register("ahead", { start: "NOW", maxLag: READER_LAG });

      mustBe(registered, "READER_REGISTERED");

      const aheadText = unwrapSync("formatFeedPosition", () =>
        getAddon().formatFeedPosition("END_OF_GROUP", 10_000_000n, 0));

      const aheadPosition = H.FeedPosition.parse(helpersH.must(aheadText.value, JSON.stringify(aheadText)));

      mustBe(aheadPosition, "OK");
      const ahead = await app.feed.acknowledgeAndRead("ahead", { acknowledgeTo: aheadPosition.value, maxWait: FEED_WAIT });

      mustBe(ahead, "NOT_READ");
      mustBe(ahead.reason, "FEED_POSITION_AHEAD_OF_READER", `reason of the read ahead of the feed: `);
      assert.equal(ahead.reason.code, "FEED_POSITION_AHEAD_OF_READER", JSON.stringify(ahead));
      assert.equal(ahead.reason.subject.call, "READ_FEED", JSON.stringify(ahead));

      // WORKER_NOT_FOUND: a drain of a worker id that no worker has.
      const workerText = unwrapSync("formatWorkerId", () => getAddon().formatWorkerId(2_000_000_000));
      const unknownWorker = H.WorkerId.parse(helpersH.must(workerText.value, JSON.stringify(workerText)));

      mustBe(unknownWorker, "OK");
      const notFound = await app.ops.drainWorker(unknownWorker.value, { reason: "surface: unknown worker" });

      mustBe(notFound, "NOT_APPLIED");
      mustBe(notFound.reason, "WORKER_NOT_FOUND");
      assert.equal(notFound.reason.code, "WORKER_NOT_FOUND", JSON.stringify(notFound));
      assert.equal(notFound.reason.subject.call, "DRAIN_WORKER", JSON.stringify(notFound));

      // STEP_NOT_IN_GRAPH: a node id that the built graph has not.
      const graphStart = await harness.whenRangeOpen(() => app.start(prog.graph, { label: "graph-step" }));

      mustBe(graphStart, "STARTED");
      const graphRun = graphStart.run;

      assert.deepEqual(await completedValue(app.wait(graphRun, { maxWait: BOUND })), { label: "graph-step" });
      const absentNode = await app.step(graphRun, "no-such-node", prog.echo);

      mustBe(absentNode, "NOT_READ");
      mustBe(absentNode.reason, "STEP_NOT_IN_GRAPH");
      assert.equal(absentNode.reason.code, "STEP_NOT_IN_GRAPH", JSON.stringify(absentNode));
      assert.equal(absentNode.reason.subject.call, "STEP", JSON.stringify(absentNode));
      const presentNode = await app.step(graphRun, "echo", prog.echo);

      mustBe(presentNode, "FOUND");
      const outcome = presentNode.value.outcome;

      assert.equal(outcome?.kind, "COMPLETED", JSON.stringify(presentNode.value));
      assert.deepEqual((outcome as H.Completed<unknown>).value, { label: "graph-step" });

      // STEP_NOT_RECORDED_YET: a durable step number that the journal has not.
      const flowStart = await harness.whenRangeOpen(() => app.start(prog.waitGo, { label: "step-not-yet" }));

      mustBe(flowStart, "STARTED");
      const flowRun = flowStart.run;

      await helpersH.waitSuspendedIn(app, flowRun, "WAIT_FOR_FIRST", { what: "the wait step of sr_wait_go" });
      const earlyStep = await app.step(flowRun, 99, prog.echo);

      mustBe(earlyStep, "NOT_READ");
      mustBe(earlyStep.reason, "STEP_NOT_RECORDED_YET");
      assert.equal(earlyStep.reason.code, "STEP_NOT_RECORDED_YET", JSON.stringify(earlyStep));
      assert.equal(earlyStep.reason.subject.call, "STEP", JSON.stringify(earlyStep));
      const sent = await app.signal(flowRun, Go, { note: "step-recorded" }, { matchKey: "step-not-yet" });

      mustBe(sent, "SIGNALED");
      assert.deepEqual(await completedValue(app.wait(flowRun, { maxWait: BOUND })), { label: "step-not-yet" });

      // GRAPH_NOT_BUILT_YET: a graph run started while no worker runs, then built by the next worker.
      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, worker.logTail());
      assert.deepEqual(await worker.leakedChildren(), []);
      const unbuiltStart = await harness.whenRangeOpen(() => app.start(prog.graph, { label: "unbuilt" }));

      mustBe(unbuiltStart, "STARTED");
      const unbuiltRun = unbuiltStart.run;
      const unbuiltStep = await app.step(unbuiltRun, "echo", prog.echo);

      mustBe(unbuiltStep, "NOT_READ");
      mustBe(unbuiltStep.reason, "GRAPH_NOT_BUILT_YET");
      assert.equal(unbuiltStep.reason.code, "GRAPH_NOT_BUILT_YET", JSON.stringify(unbuiltStep));
      assert.equal(unbuiltStep.reason.subject.call, "STEP", JSON.stringify(unbuiltStep));
      const worker2 = workers.start(LOCATOR, { name: "w2" });

      await harness.liveWorkerId(app, worker2.pid);
      assert.deepEqual(await completedValue(app.wait(unbuiltRun, { maxWait: BOUND })), { label: "unbuilt" });
      const builtStep = await app.step(unbuiltRun, "echo", prog.echo);

      mustBe(builtStep, "FOUND");
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_a_drain_of_a_declared_dead_worker_is_refused", async () => {
  await harness.withScenario("surface02_dead_drain", async ({ url, workers }) => {
    const prog = program();
    const first = workers.start(LOCATOR, { name: "w1" });
    const second = workers.start(LOCATOR, { name: "w2" });

    await harness.openApp(prog.definitions, url, async (app) => {
      const firstId = await harness.liveWorkerId(app, first.pid);

      await harness.liveWorkerId(app, second.pid);
      await first.killTree();
      await harness.waitUntil(
        async () => {
          const health = await app.ops.health();

          assert.equal(health.kind, "FOUND", JSON.stringify(health));

          if (health.kind !== "FOUND") {
            return undefined;
          }

          return health.value.workers.some((facts) => invariants.isSameId(facts.id, firstId) && facts.state === "DECLARED_DEAD")
            ? true
            : undefined;
        },
        { bound: H.Duration.seconds(90), what: "the killed worker declared dead" },
      );
      const refused = await app.ops.drainWorker(firstId, { reason: "surface: drain a declared-dead worker" });

      assert.ok(
        refused.kind === "NOT_APPLIED"
          && refused.reason.kind === "WORKER_ALREADY_DECLARED_DEAD"
          && refused.reason.code === "WORKER_ALREADY_DECLARED_DEAD"
          && isInstant(refused.reason.deadAt)
          && refused.reason.subject.call === "DRAIN_WORKER",
        `reason of the drain of a dead worker: ${JSON.stringify(refused)}`,
      );
      assert.ok(second.alive(), "the serving worker stopped");
    });
  });
}, 360_000);

test("surface_02_schedule_ownership_and_fire_time_reasons", async () => {
  await harness.withScenario("surface02_schedule", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // SCHEDULE_OWNED_BY_CODE: change and remove a schedule declared in Definitions.
      const pattern = H.SchedulePattern.interval(H.Duration.hours(1));
      const declared = { target: prog.echo, pattern, timezone: "UTC", catchUp: 1 } as const;

      const changed = await app.schedules.change({
        ...declared,
        name: "sr_code_sched",
        input: { label: "changed" },
        reason: "surface: change code schedule",
      });

      mustBe(changed, "NOT_APPLIED");
      mustBe(changed.reason, "SCHEDULE_OWNED_BY_CODE", `reason of the change of a code schedule: `);
      assert.equal(changed.reason.code, "SCHEDULE_OWNED_BY_CODE", JSON.stringify(changed));
      assert.equal(changed.reason.subject.call, "CHANGE_SCHEDULE", JSON.stringify(changed));
      const removed = await app.schedules.remove("sr_code_sched", { reason: "surface: remove code schedule" });

      mustBe(removed, "NOT_APPLIED");
      mustBe(removed.reason, "SCHEDULE_OWNED_BY_CODE");
      assert.equal(removed.reason.subject.call, "REMOVE_SCHEDULE", JSON.stringify(removed));
      const paused = await app.schedules.pause("sr_code_sched", { reason: "surface: pause code schedule" });

      mustBe(paused, "APPLIED");
      const resumed = await app.schedules.resume("sr_code_sched", { reason: "surface: resume code schedule" });

      mustBe(resumed, "APPLIED");

      // FIRE_TIME_TAKEN_BY_ANOTHER_RUN: a manual fire of a fire time that another run holds.
      const created = await app.schedules.create({
        ...declared,
        name: "sr_data_sched",
        input: { label: "sched-a" },
        reason: "surface: create data schedule",
      });

      mustBe(created, "SCHEDULE_CREATED");
      const state = await app.schedules.state("sr_data_sched");

      mustBe(state, "FOUND");
      const fireAt = helpersH.must(state.value.nextFireAt, JSON.stringify(state.value));
      const fired = await app.schedules.fire("sr_data_sched", { fireTime: fireAt, reason: "surface: fire the slot" });

      mustBe(fired, "FIRED");
      assert.equal(fired.fireTime.toDate().getTime(), fireAt.toDate().getTime(), JSON.stringify(fired));
      assert.equal(fired.run.id.kind, "TASK_RUN_ID", JSON.stringify(fired));

      const changedData = await app.schedules.change({
        ...declared,
        name: "sr_data_sched",
        input: { label: "sched-b" },
        reason: "surface: change the input",
      });

      mustBe(changedData, "APPLIED");

      const again = await app.schedules.fire("sr_data_sched", {
        fireTime: fireAt,
        reason: "surface: fire the held slot",
      });

      mustBe(again, "NOT_FIRED");
      mustBe(again.reason, "FIRE_TIME_TAKEN_BY_ANOTHER_RUN");
      assert.equal(again.reason.code, "FIRE_TIME_TAKEN_BY_ANOTHER_RUN", JSON.stringify(again));
      assert.equal(again.reason.run.toText(), fired.run.id.toText(), JSON.stringify(again));
      assert.equal(again.reason.subject.call, "FIRE_SCHEDULE", JSON.stringify(again));
      const firedEnd = await completedValue(app.wait(prog.echo.ref(fired.run.id as H.TaskRunId), { maxWait: BOUND }));

      assert.deepEqual(firedEnd, { label: "sched-a" });
      const removedData = await app.schedules.remove("sr_data_sched", { reason: "surface: remove the data schedule" });

      mustBe(removedData, "APPLIED");
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_an_attempt_released_at_drain_is_read_and_the_retry_completes", async () => {
  await harness.withScenario("surface02_drain_release", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      const firstId = await harness.liveWorkerId(app, worker.pid);
      const sent = await harness.whenRangeOpen(() => app.send(prog.cooperate, { label: "cooperate" }));

      mustBe(sent, "SENT");
      const run = sent.run;

      await bodyStarted(url, "sr_cooperate", "cooperate", "the cooperative task body started");
      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, worker.logTail());
      assert.deepEqual(await worker.leakedChildren(), []);
      const found = await invariants.attempts(app, run);
      const released = found.filter((attempt) => attempt.kind === "RELEASED_AT_DRAIN");

      assert.equal(released.length, 1, `expected one released attempt, got ${JSON.stringify(found)}`);
      const attempt = helpersH.must(released[0], "one released attempt");

      // guarantee: E16p
      assert.ok(invariants.isSameId(attempt.worker, firstId), `worker of the released attempt: ${JSON.stringify(attempt)}`);
      assert.ok(isInstant(attempt.beganAt) && isInstant(attempt.releasedAt), JSON.stringify(attempt));
      assert.ok(microsOf(attempt.claimedAt) <= microsOf(attempt.beganAt) && microsOf(attempt.beganAt) <= microsOf(attempt.releasedAt), JSON.stringify(attempt));
      assert.ok(attempt.claims >= 1, JSON.stringify(attempt));

      const worker2 = workers.start(LOCATOR, { name: "w2" });
      const secondId = await harness.liveWorkerId(app, worker2.pid);

      assert.deepEqual(await completedValue(app.wait(run, { maxWait: BOUND })), { label: "cooperate" });
      const after = await invariants.attempts(app, run);
      const ended = after.filter((entry) => entry.kind === "ENDED");

      // guarantee: R3
      assert.equal(ended.length, 1, `ended attempts after the drain: ${JSON.stringify(after)}`);
      const last = helpersH.must(ended[0], "one ended attempt");

      assert.ok(invariants.isSameId(last.worker, secondId), JSON.stringify(last));
      assert.equal(last.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(last));
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_child_drain_clock_reads_running_while_a_thread_occupant_is_stuck", async () => {
  await harness.withScenario("surface02_drain_clock", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(DRAIN_CLOCK_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const workerFacts = async (): Promise<H.WorkerFacts | undefined> => {
        const health = await app.ops.health();

        mustBe(health, "FOUND");

        return health.value.workers.find(
          (entry): entry is H.WorkerFacts =>
            entry.kind === "WORKER_FACTS" && entry.pid === worker.pid && entry.childProcesses.length > 0,
        );
      };

      const before = await harness.waitUntil(workerFacts, {
        bound: harness.STEP_BOUND,
        what: "the worker snapshot with its children",
      });

      const serving = before.childProcesses.filter((child) => child.state === "SERVING");

      assert.ok(serving.length > 0, JSON.stringify(before.childProcesses));

      for (const child of serving) {
        assert.equal(child.drain.kind, "NO_DRAIN_CLOCK", JSON.stringify(child));
      }

      const neighbour = await harness.whenRangeOpen(() => app.send(prog.threadNeighbour, { label: "healthy" }));

      mustBe(neighbour, "SENT");
      await bodyStarted(url, "sr_thread_neighbour", "healthy", "the healthy thread neighbour started");
      const sent = await harness.whenRangeOpen(() => app.send(prog.threadStuck, { label: "stuck-thread" }));

      mustBe(sent, "SENT");
      const run = sent.run;

      await bodyStarted(url, "sr_thread_stuck", "stuck-thread", "the stuck thread body started");

      const draining = await harness.waitUntil(
        async () => {
          const found = await workerFacts();

          for (const child of found?.childProcesses ?? []) {
            if (child.state === "DRAINING" && child.drain.kind === "RUNNING") {
              return { child, clock: child.drain };
            }
          }

          return undefined;
        },
        { bound: harness.STEP_BOUND, what: "a draining child with a running drain clock in ops.health()" },
      );

      const { child, clock } = draining;

      // guarantee: O6
      assert.ok(child.occupants >= 1 && child.stuck >= 1, `occupants of the draining child: ${JSON.stringify(child)}`);
      assert.ok(["ISOLATED", "SHARED_ASYNC", "SHARED_THREAD"].includes(child.mode), JSON.stringify(child));
      assert.ok(microsOf(clock.startedAt) <= microsOf(clock.deadline), JSON.stringify(clock));
      assert.equal(
        clock.deadline.toDate().getTime() - clock.startedAt.toDate().getTime(),
        DRAIN_DEADLINE_SECONDS * 1000,
        JSON.stringify(clock),
      );
      assert.ok(child.pid > 0, JSON.stringify(child));
      process.kill(child.pid, "SIGKILL");
      H.ignore(await app.cancel(run, { scope: "STOP_IF_RUNNING", reason: "surface: end the stuck task" }));
      H.ignore(await app.cancel(neighbour.run, { scope: "STOP_IF_RUNNING", reason: "surface: end the neighbour" }));
      const end = await app.wait(run, { maxWait: BOUND });

      mustBe(end, "NOT_COMPLETED");
      const neighbourEnd = await app.wait(neighbour.run, { maxWait: BOUND });

      mustBe(neighbourEnd, "NOT_COMPLETED");
    });
  });
}, 360_000);

test("surface_02_durable_wait_and_returned_outcomes", async () => {
  await harness.withScenario("surface02_waits", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // First to Eighth: each member of an eight-member waitFirst comes first once.
      for (const [index, name] of POSITION_NAMES.entries()) {
        const position = index + 1;
        const label = `rank-${String(position)}`;
        const started = await harness.whenRangeOpen(() => app.start(prog.waitRank, { label }));

        mustBe(started, "STARTED");
        const run = started.run;

        await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: `${label} waiting` });
        const matchKey = `${label}:${String(position - 1)}`;
        const note = `note-${String(position)}`;
        const signaled = await app.signal(run, Go, { note }, { matchKey });

        mustBe(signaled, "SIGNALED");
        const seen = await completedValue(app.wait(run, { maxWait: BOUND }));

        // guarantee: D25p
        assert.deepEqual(seen, { position, outcome: name, note, match_key: matchKey, window_ok: false }, `end of the ranked wait: `);
      }

      // TimeReached: the until bound comes before the signal.
      const timedStart = await app.start(prog.waitTimeout, { label: "timeout" });

      mustBe(timedStart, "STARTED");
      assert.deepEqual(await completedValue(app.wait(timedStart.run, { maxWait: BOUND })), {
        position: 0,
        outcome: "TimeReached",
        note: "",
        match_key: "",
        window_ok: false,
      });

      // EndRequested: the end request arrives inside the wait; its window is the requested window.
      const endStart = await app.start(prog.waitEnd, { label: "end-request" });

      mustBe(endStart, "STARTED");
      await helpersH.waitSuspendedIn(app, endStart.run, "WAIT_FOR_FIRST", { what: "end request wait" });
      const requested = await app.requestEnd(endStart.run, { window: END_WINDOW, reason: "surface: graceful end" });

      mustBe(requested, "END_REQUEST_RECORDED");
      assert.ok(isInstant(requested.windowEndsAt), JSON.stringify(requested));
      assert.deepEqual(await completedValue(app.wait(endStart.run, { maxWait: BOUND })), {
        position: 1,
        outcome: "EndRequested",
        note: "surface: graceful end",
        match_key: "",
        window_ok: true,
      });

      // ReturnedOutcome: a failed call outcome, and a nested returned failed outcome. The Python test also returns a
      // declared error that the body built; a TypeScript durable body has no such return type.
      const failedStart = await app.start(prog.returnFailed, { label: "returned-failed" });

      mustBe(failedStart, "STARTED");
      const failedEnd = await app.wait(failedStart.run, { maxWait: BOUND });

      mustBe(failedEnd, "NOT_COMPLETED");
      mustBe(failedEnd.reason, "FAILED_OUTCOME_RETURNED");
      assert.equal(failedEnd.reason.code, "FAILED_OUTCOME_RETURNED", JSON.stringify(failedEnd));
      const failedCause = failedEnd.reason.cause;

      mustBe(failedCause, "FAILED_OUTCOME");
      assert.equal(failedCause.code, "UNHANDLED_EXCEPTION", JSON.stringify(failedCause));

      const nestedStart = await app.start(prog.returnNested, { label: "returned-nested" });

      mustBe(nestedStart, "STARTED");
      const nestedEnd = await app.wait(nestedStart.run, { maxWait: BOUND });

      mustBe(nestedEnd, "NOT_COMPLETED");
      mustBe(nestedEnd.reason, "FAILED_OUTCOME_RETURNED");
      const nestedCause = nestedEnd.reason.cause;

      mustBe(nestedCause, "FAILED_OUTCOME_RETURNED");
      const inner = nestedCause.cause;

      mustBe(inner, "FAILED_OUTCOME");
      assert.equal(inner.code, "UNHANDLED_EXCEPTION", JSON.stringify(nestedCause));
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_02_version_move_refusals_for_changed_limit_and_buffered_signal", async () => {
  await harness.withScenario("surface02_version_move", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // VERSION_MOVE_CHANGES_RUN_LIMIT: the target version declares another run limit.
      const limited = await harness.whenRangeOpen(() => app.start(prog.limited, { label: "changed-limit" }));

      mustBe(limited, "STARTED");
      await helpersH.waitSuspendedIn(app, limited.run, "WAIT_FOR_FIRST", { what: "the limited run waiting for Go" });
      const movedLimit = await app.moveToVersion(limited.run, { version: 2, reason: "surface: move to changed limit" });

      mustBe(movedLimit, "NOT_APPLIED");
      // guarantee: P8-10
      assert.equal(movedLimit.reason.kind, "VERSION_MOVE_CHANGES_RUN_LIMIT", `reason of the move that changes the run limit: ${JSON.stringify(movedLimit)}`);
      assert.equal(movedLimit.reason.code, "VERSION_MOVE_CHANGES_RUN_LIMIT", JSON.stringify(movedLimit));
      assert.equal(movedLimit.reason.subject.call, "MOVE_WORKFLOW_TO_VERSION", JSON.stringify(movedLimit));
      const sentGo = await app.signal(limited.run, Go, { note: "after refusal" }, { matchKey: "changed-limit" });

      mustBe(sentGo, "SIGNALED");
      assert.deepEqual(await completedValue(app.wait(limited.run, { maxWait: BOUND })), {
        label: "changed-limit",
        version: 1,
      });

      // VERSION_MOVE_DROPS_BUFFERED_SIGNAL: the target version drops a signal that the run buffers.
      const moved = await app.start(prog.moveSignal, { label: "buffered-signal" });

      mustBe(moved, "STARTED");
      await helpersH.waitSuspendedIn(app, moved.run, "WAIT_FOR_FIRST", { what: "the signal run waiting for Go" });
      const extra = await app.signal(moved.run, Extra, { note: "stays buffered" }, { matchKey: "buffered-extra" });

      mustBe(extra, "SIGNALED");
      assert.equal(extra.sent.delivery, "BUFFERED", JSON.stringify(extra));
      const dropped = await app.moveToVersion(moved.run, { version: 2, reason: "surface: move drops the signal" });

      mustBe(dropped, "NOT_APPLIED");
      mustBe(dropped.reason, "VERSION_MOVE_DROPS_BUFFERED_SIGNAL", `reason of the move that drops a signal: `);
      assert.equal(dropped.reason.signal, "sr_extra", JSON.stringify(dropped));
      // guarantee: P8-10
      assert.equal(dropped.reason.code, "VERSION_MOVE_DROPS_BUFFERED_SIGNAL", `reason of the move that drops a signal: ${JSON.stringify(dropped)}`);
      assert.equal(dropped.reason.subject.call, "MOVE_WORKFLOW_TO_VERSION", JSON.stringify(dropped));
      const sent = await app.signal(moved.run, Go, { note: "version one" }, { matchKey: "buffered-signal" });

      mustBe(sent, "SIGNALED");
      assert.deepEqual(await completedValue(app.wait(moved.run, { maxWait: BOUND })), {
        label: "buffered-signal",
        version: 1,
      });
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

/** Polls `app.callAnswer` until it leaves the pending states, within `BOUND`. */
async function waitCallAnswer<A extends { readonly kind: string }>(
  read: () => Promise<A>,
): Promise<Exclude<A, { readonly kind: "CALL_NOT_COMMITTED_YET" | "CALL_NOT_YET_APPLIED" }>> {
  return await harness.waitUntil(
    async () => {
      const answer = await read();

      return answer.kind === "CALL_NOT_COMMITTED_YET" || answer.kind === "CALL_NOT_YET_APPLIED"
        ? undefined
        : (answer as Exclude<A, { readonly kind: "CALL_NOT_COMMITTED_YET" | "CALL_NOT_YET_APPLIED" }>);
    },
    { bound: BOUND, what: "the answer of the held call" },
  );
}

class RollBack extends Error {}

async function withConnection<T>(databaseUrl: string, body: (connection: Client) => Promise<T>): Promise<T> {
  const connection = new Client({ connectionString: databaseUrl });

  await connection.connect();

  try {
    return await body(connection);
  } finally {
    await connection.end();
  }
}

async function runExists(app: H.Horsies, run: H.TaskRunRef<unknown, unknown, unknown>): Promise<boolean> {
  return (await app.state(run)).kind === "FOUND";
}

test("surface_02_call_answer_reports_pending_rollback_apply_and_refusal", async () => {
  await harness.withScenario("surface02_call_answer", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const warm = await harness.whenRangeOpen(() => app.send(prog.echo, { label: "call-answer-warm" }));

      mustBe(warm, "SENT");
      assert.deepEqual(await completedValue(app.wait(warm.run, { maxWait: BOUND })), { label: "call-answer-warm" });

      // CALL_NOT_COMMITTED_YET: the caller transaction is still open; then CALL_NOT_COMMITTED after rollback.
      const rolledBack = await withConnection(url, async (connection) => {
        const inside: {
          held?: H.SendHeld<H.TaskRunRef<{ readonly label: string }, { readonly label: string }, never>,
            H.DeferredSendKeyed<H.TaskRunRef<{ readonly label: string }, { readonly label: string }, never>>>;
          answer?: { readonly kind: string };
        } = {};

        await assert.rejects(
          app.inTransaction(connection, async (tx) => {
            const held = await tx.afterCommit.sendKeyed(prog.echo, { label: "call-answer-rolled" }, {
              key: H.Once.forever("call-answer-rolled-key"),
            });

            mustBe(held, "SEND_HELD");
            inside.held = held;
            inside.answer = await app.callAnswer(held.call);
            throw new RollBack();
          }),
          RollBack,
        );

        return { held: helpersH.must(inside.held, "a held send"), answer: helpersH.must(inside.answer, "an answer") };
      });

      const { held, answer } = rolledBack;

      // guarantee: O16p
      assert.equal(answer.kind, "CALL_NOT_COMMITTED_YET", `answer of the open transaction: ${JSON.stringify(answer)}`);
      const rolled = await app.callAnswer(held.call);

      // guarantee: O16p
      assert.equal(rolled.kind, "CALL_NOT_COMMITTED", `answer of the rolled back call: ${JSON.stringify(rolled)}`);
      assert.equal(await runExists(app, held.run), false, "a rolled back send made a run");

      // CALL_NOT_YET_APPLIED: the transaction commits while no worker runs; then a worker applies it to SENT.
      const exitCode = await worker.terminate();

      assert.equal(exitCode, 0, worker.logTail());
      assert.deepEqual(await worker.leakedChildren(), []);

      const committed = await withConnection(url, async (connection) => {
        const outcome = await app.inTransaction(connection, async (tx) => {
          const made = await tx.afterCommit.sendKeyed(prog.echo, { label: "call-answer-committed" }, {
            key: H.Once.forever("call-answer-committed-key"),
          });

          mustBe(made, "SEND_HELD");

          return made;
        });

        mustBe(outcome, "COMMITTED");

        return outcome.value;
      });

      const pending = await app.callAnswer(committed.call);

      assert.equal(pending.kind, "CALL_NOT_YET_APPLIED", JSON.stringify(pending));
      const worker2 = workers.start(LOCATOR, { name: "w2" });

      await harness.liveWorkerId(app, worker2.pid);
      const applied = await waitCallAnswer(() => app.callAnswer(committed.call));

      mustBe(applied, "SENT");
      assert.equal(applied.alreadySent, false, JSON.stringify(applied));
      assert.equal(applied.run.id.toText(), committed.run.id.toText(), JSON.stringify(applied));
      assert.deepEqual(await completedValue(app.wait(applied.run, { maxWait: BOUND })), {
        label: "call-answer-committed",
      });
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

/** An app with the app database of the outbox tests. */
function outboxApp(definitions: H.Definitions, url: string, appUrl: string): H.Horsies {
  const created = H.Horsies.create(definitions, {
    database: { url },
    appDatabases: [{ name: OUTBOX_NAME, url: appUrl, relayWake: { kind: "POLL", every: H.Duration.milliseconds(100) } }],
  });

  mustBe(created, "OK");

  return created.value;
}

test("surface_02_apply_refused_for_a_task_the_worker_does_not_register", async () => {
  await withTempDatabase("surface02_refused_app", async (appUrl) => {
    await harness.withScenario("surface02_apply_refused", async ({ url, workers }) => {
      const prog = program();
      const schemaWorker = workers.start(SUBSET_LOCATOR, { name: "schema" });

      await harness.openApp(prog.subsetDefinitions, url, async (schemaApp) => {
        await harness.liveWorkerId(schemaApp, schemaWorker.pid);
      });
      const exitCode = await schemaWorker.terminate();

      assert.equal(exitCode, 0, schemaWorker.logTail());
      assert.deepEqual(await schemaWorker.leakedChildren(), []);
      const setupApp = outboxApp(prog.definitions, url, appUrl);

      try {
        const installed = await setupApp.ops.installOutbox(OUTBOX_NAME);

        mustBe(installed, "OUTBOX_INSTALLED");
      } finally {
        await setupApp.close();
      }

      const worker = workers.start(OUTBOX_LOCATOR, { name: "w1", env: { [OUTBOX_URL_VARIABLE]: appUrl } });
      const app = outboxApp(prog.definitions, url, appUrl);

      try {
        await harness.liveWorkerId(app, worker.pid);
        const warm = await harness.whenRangeOpen(() => app.send(prog.echo, { label: "apply-refused-warm" }));

        mustBe(warm, "SENT");
        assert.deepEqual(await completedValue(app.wait(warm.run, { maxWait: BOUND })), { label: "apply-refused-warm" });

        const held = await withConnection(appUrl, async (connection) => {
          const outcome = await app.inTransaction(connection, { database: OUTBOX_NAME }, async (tx) => {
            const made = await tx.afterCommit.sendKeyed(prog.gated, { label: "apply-refused" }, {
              key: H.Once.forever("apply-refused-key"),
            });

            mustBe(made, "SEND_HELD");

            return made;
          });

          mustBe(outcome, "COMMITTED");

          return outcome.value;
        });

        const answer = await waitCallAnswer(() => app.callAnswer(held.call));

        mustBe(answer, "NOT_SENT");
        const refused = answer.reason;

        mustBe(refused, "APPLY_REFUSED", `reason of the refused apply: `);
        // guarantee: O16p
        assert.equal(refused.code, "APPLY_REFUSED", `reason of the refused apply: ${JSON.stringify(refused)}`);
        assert.equal(refused.retry, "AFTER_DEPLOYMENT_CHANGE", JSON.stringify(refused));
        assert.equal(refused.subject.call, "CALL_ANSWER", JSON.stringify(refused));
        const cause = refused.cause;

        mustBe(cause, "DEPLOY_ERROR");
        assert.equal(cause.code, "TASK_NOT_REGISTERED", JSON.stringify(cause));
        assert.equal(await runExists(app, held.run), false, "the refused send made a run");
        await invariants.checkNoStuckRun(app);
      } finally {
        await app.close();
      }
    });
  });
}, 360_000);

test("surface_02_feed_outcomes_replay_test_and_live_check", async () => {
  await harness.withScenario("surface02_feed_ops", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // Feed: register, the same name again, read empty then a window, remove and remove again.
      const registered = await app.feed.register("feed-outcomes", { start: "NOW", maxLag: READER_LAG });

      mustBe(registered, "READER_REGISTERED");
      const startPosition = registered.position;
      const again = await app.feed.register("feed-outcomes", { start: "OLDEST", maxLag: READER_LAG });

      mustBe(again, "READER_ALREADY_REGISTERED");
      assert.equal(again.position.toText(), startPosition.toText(), JSON.stringify(again));
      const empty = await app.feed.acknowledgeAndRead("feed-outcomes", { acknowledgeTo: startPosition, maxWait: FEED_WAIT });

      mustBe(empty, "FEED_EMPTY");
      assert.equal(empty.position.toText(), startPosition.toText(), JSON.stringify(empty));

      const sent = await harness.whenRangeOpen(() => app.send(prog.echo, { label: "feed-event" }));

      mustBe(sent, "SENT");
      assert.deepEqual(await completedValue(app.wait(sent.run, { maxWait: BOUND })), { label: "feed-event" });
      const window = await app.feed.acknowledgeAndRead("feed-outcomes", { acknowledgeTo: startPosition, maxWait: BOUND });

      mustBe(window, "FEED_WINDOW");
      assert.ok(window.events.length >= 1, JSON.stringify(window));

      for (const item of window.events) {
        assert.equal(typeof item.position.toText(), "string", JSON.stringify(item));
        assert.ok(isInstant(item.at), JSON.stringify(item));
      }

      assert.equal(window.lastPosition.toText(), window.events.at(-1)?.position.toText(), JSON.stringify(window));
      let position = window.lastPosition;
      let reachedEnd = false;

      for (let page = 0; page < invariants.PAGE_BOUND && !reachedEnd; page += 1) {
        const next = await app.feed.acknowledgeAndRead("feed-outcomes", { acknowledgeTo: position, maxWait: FEED_WAIT });

        if (next.kind === "FEED_EMPTY") {
          assert.equal(next.position.toText(), position.toText(), JSON.stringify(next));
          reachedEnd = true;
        } else {
          mustBe(next, "FEED_WINDOW");
          assert.ok(next.events.length > 0, JSON.stringify(next));
          position = next.lastPosition;
        }
      }

      assert.ok(reachedEnd, `the feed did not end in ${String(invariants.PAGE_BOUND)} reads`);

      const badName = "feed\ud800bad";
      const notRegistered = await app.feed.register(badName, { start: "NOW", maxLag: READER_LAG });

      mustBe(notRegistered, "READER_NOT_REGISTERED");
      mustBe(notRegistered.reason, "INVALID_CALL");
      assert.equal(notRegistered.reason.code, "TEXT_NOT_UTF8", JSON.stringify(notRegistered));
      assert.equal(notRegistered.reason.field, "name", JSON.stringify(notRegistered));
      assert.equal(notRegistered.reason.subject.call, "REGISTER_FEED_READER", JSON.stringify(notRegistered));
      const notRemoved = await app.feed.unregister(badName);

      mustBe(notRemoved, "READER_NOT_REMOVED");
      mustBe(notRemoved.reason, "INVALID_CALL");
      assert.equal(notRemoved.reason.code, "TEXT_NOT_UTF8", JSON.stringify(notRemoved));
      assert.equal(notRemoved.reason.field, "name", JSON.stringify(notRemoved));
      assert.equal(notRemoved.reason.subject.call, "UNREGISTER_FEED_READER", JSON.stringify(notRemoved));
      const notReadInvalid = await app.feed.acknowledgeAndRead(badName, { acknowledgeTo: startPosition, maxWait: FEED_WAIT });

      mustBe(notReadInvalid, "NOT_READ");
      mustBe(notReadInvalid.reason, "INVALID_CALL");
      assert.equal(notReadInvalid.reason.code, "TEXT_NOT_UTF8", JSON.stringify(notReadInvalid));
      assert.equal(notReadInvalid.reason.field, "name", JSON.stringify(notReadInvalid));
      assert.equal(notReadInvalid.reason.subject.call, "READ_FEED", JSON.stringify(notReadInvalid));

      const removed = await app.feed.unregister("feed-outcomes");

      mustBe(removed, "READER_REMOVED");
      const absent = await app.feed.unregister("feed-outcomes");

      mustBe(absent, "READER_ALREADY_ABSENT");
      const gone = await app.feed.acknowledgeAndRead("feed-outcomes", { acknowledgeTo: startPosition, maxWait: FEED_WAIT });

      mustBe(gone, "NOT_READ");
      mustBe(gone.reason, "FEED_READER_NOT_REGISTERED");

      // replayTest: clean with no live durable runs; incomplete over maxRuns; not tested for maxRuns 0.
      const clean = await app.ops.replayTest({ maxRuns: 10 });

      mustBe(clean, "REPLAY_CLEAN");
      assert.equal(clean.report.tested, 0, JSON.stringify(clean));
      assert.equal(clean.report.notTested, 0, JSON.stringify(clean));
      assert.deepEqual(clean.report.couldNotTest, [], JSON.stringify(clean));

      const first = await harness.whenRangeOpen(() => app.start(prog.waitGo, { label: "replay-first" }));
      const second = await harness.whenRangeOpen(() => app.start(prog.waitGo, { label: "replay-second" }));

      mustBe(first, "STARTED");
      mustBe(second, "STARTED");
      await helpersH.waitSuspendedIn(app, first.run, "WAIT_FOR_FIRST", { what: "first replay run" });
      await helpersH.waitSuspendedIn(app, second.run, "WAIT_FOR_FIRST", { what: "second replay run" });
      const incomplete = await app.ops.replayTest({ maxRuns: 1 });

      mustBe(incomplete, "REPLAY_INCOMPLETE", `replay test over its maximum: `);
      assert.equal(incomplete.report.tested, 1, JSON.stringify(incomplete));
      assert.equal(incomplete.report.notTested, 1, JSON.stringify(incomplete));
      assert.deepEqual(incomplete.report.couldNotTest, [], JSON.stringify(incomplete));
      const notTested = await app.ops.replayTest({ maxRuns: 0 });

      mustBe(notTested, "NOT_TESTED");
      mustBe(notTested.reason, "INVALID_CALL");
      assert.equal(notTested.reason.code, "COUNT_OUT_OF_RANGE", JSON.stringify(notTested));
      assert.equal(notTested.reason.field, "maxRuns", JSON.stringify(notTested));
      assert.equal(notTested.reason.subject.call, "REPLAY_TEST", JSON.stringify(notTested));

      // checkLive: a known installation, with problems or none; NOT_CHECKED on an unreachable database.
      const live = await app.ops.checkLive();

      if (live.kind === "NOT_CHECKED") {
        assert.fail(JSON.stringify(live));
      }

      assert.ok(typeof live.installation === "string" && live.installation !== "", JSON.stringify(live));

      if (live.kind === "LIVE_CHECK_REPORT") {
        assert.ok([...live.problems, ...live.findings].length > 0, JSON.stringify(live));
      }

      for (const [label, started] of [["replay-first", first], ["replay-second", second]] as const) {
        const signaled = await app.signal(started.run, Go, { note: "replay-done" }, { matchKey: label });

        mustBe(signaled, "SIGNALED");
        const end = await app.wait(started.run, { maxWait: BOUND });

        mustBe(end, "COMPLETED");
      }

      await invariants.checkNoStuckRun(app);
    });

    const unreachable = harness.producer(prog.definitions, "postgresql://postgres@127.0.0.1:1/surface_unreachable", {
      giveUpAfter: CLOSED_PORT_GIVE_UP,
    });

    try {
      const checked = await unreachable.ops.checkLive();

      mustBe(checked, "NOT_CHECKED");
      mustBe(checked.reason, "TRANSIENT_ERROR");
      assert.equal(checked.reason.code, "DATABASE_UNREACHABLE", JSON.stringify(checked));
      assert.equal(checked.reason.subject.call, "CHECK_LIVE", JSON.stringify(checked));
    } finally {
      await unreachable.close();
    }
  });
}, 360_000);

async function listRunRows(app: H.Horsies, filter: H.RunFilter): Promise<H.RunSummary[]> {
  const rows: H.RunSummary[] = [];
  let after: H.PageCursor | undefined;

  for (let page = 0; page < invariants.PAGE_BOUND; page += 1) {
    const found = await app.ops.listRuns(filter, {
      pageSize: invariants.PAGE_SIZE,
      ...(after === undefined ? {} : { after }),
    });

    mustBe(found, "FOUND");
    rows.push(...found.value.items);
    after = found.value.nextPage;

    if (after === undefined) {
      return rows;
    }
  }

  assert.fail(`more than ${String(invariants.PAGE_BOUND)} pages of runs`);
}

/** Runs `body` with a registered tracer: `traced(name, call)` makes `call` under an active span and gives its trace id. */
async function withTracing<T>(
  body: (traced: <R>(name: string, call: () => Promise<R>) => Promise<{ result: R; traceId: string }>) => Promise<T>,
): Promise<T> {
  const provider = new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter: new InMemorySpanExporter() })],
  });

  otel.context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  otel.trace.setGlobalTracerProvider(provider);
  // A program with no propagator sends no trace: the carrier that the propagator writes goes with the trace id.
  otel.propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  const tracer = otel.trace.getTracer("surface-reasons-test");

  try {
    return await body(async (name, call) => {
      const span = tracer.startSpan(name);

      try {
        const result = await otel.context.with(otel.trace.setSpan(otel.context.active(), span), call);

        return { result, traceId: span.spanContext().traceId };
      } finally {
        span.end();
      }
    });
  } finally {
    otel.propagation.disable();
    otel.trace.disable();
    otel.context.disable();
  }
}

async function taskState(app: H.Horsies, run: H.TaskRunRef<unknown, unknown, unknown>): Promise<H.TaskRunFacts> {
  const read = await app.state(run);

  mustBe(read, "FOUND");

  return read.value;
}

async function workflowState(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<H.WorkflowRunFacts> {
  const read = await app.state(run as invariants.AnyDurableRunRef);

  mustBe(read, "FOUND");

  return read.value;
}

/** The public fields of a workflow run state, with no text form. */
function statusFacts(status: H.WorkflowRunState): readonly string[] {
  switch (status.kind) {
    case "OPEN":
      return [status.kind, status.code];
    case "PAUSED":
      return [status.kind, status.pauseReason];
    case "ENDED":
      return [status.kind, status.end];
    case "QUARANTINED":
      return [status.kind, status.code];
    case "QUARANTINED_WHILE_PAUSED":
      return [status.kind, status.pauseReason];
  }
}

test("surface_02_run_states_summaries_and_keyed_open_ended", async () => {
  await harness.withScenario("surface02_states", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await withTracing(async (traced) => {
      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        // TaskRunFacts of a waiting task: priority set by the call, deadline set, queue, origin, and trace id.
        const pausedQueue = await app.queues.pause("default", { reason: "surface: read a waiting task state" });

        mustBe(pausedQueue, "APPLIED");

        const { result: sent, traceId: taskTrace } = await traced("surface-task-state", () =>
          harness.whenRangeOpen(() =>
            app.send(prog.echo, { label: "state-task" }, {
              priority: 37,
              deadline: H.Deadline.everyAttempt({ startBy: H.Duration.seconds(30) }),
            })));

        mustBe(sent, "SENT");
        const waiting = await taskState(app, sent.run);

        mustBe(waiting.state, "OPEN");
        assert.equal(waiting.state.code, "WAITING", JSON.stringify(waiting));
        assert.equal(waiting.taskName, "sr_echo", JSON.stringify(waiting));
        assert.deepEqual(waiting.queue, { kind: "ON_QUEUE", name: "default" }, JSON.stringify(waiting));
        assert.equal(waiting.origin.kind, "SENT_BY_CALLER", JSON.stringify(waiting));
        assert.ok(isInstant(waiting.sentAt) && isInstant(waiting.dueAt), JSON.stringify(waiting));
        const deadline = helpersH.must(waiting.deadline, JSON.stringify(waiting));

        assert.ok(microsOf(deadline) > microsOf(waiting.dueAt), JSON.stringify(waiting));
        assert.equal(waiting.idempotencyKey, undefined, JSON.stringify(waiting));
        assert.ok(typeof waiting.operationKey === "string" && waiting.operationKey !== "", JSON.stringify(waiting));
        assert.equal(waiting.priority, 37, JSON.stringify(waiting));
        assert.equal(waiting.limitPlace, "NO_RUN_LIMIT", JSON.stringify(waiting));
        assert.equal(waiting.traceId, taskTrace, JSON.stringify(waiting));
        const sentAt = waiting.sentAt;
        const resumedQueue = await app.queues.resume("default", { reason: "surface: release the waiting task" });

        mustBe(resumedQueue, "APPLIED");
        assert.deepEqual(await completedValue(app.wait(sent.run, { maxWait: BOUND })), { label: "state-task" });
        const endedTask = await taskState(app, sent.run);

        mustBe(endedTask.state, "ENDED");
        assert.equal(endedTask.state.end, "COMPLETED", JSON.stringify(endedTask));

        // A keyed task keeps its idempotency key in TaskRunFacts.
        const pausedAgain = await app.queues.pause("default", { reason: "surface: read a keyed waiting task" });

        mustBe(pausedAgain, "APPLIED");

        const keyedTask = await harness.whenRangeOpen(() =>
          app.sendKeyed(prog.echo, { label: "state-keyed-task" }, { key: H.Once.forever("state-task-key") }));

        mustBe(keyedTask, "SENT");
        const keyedTaskState = await taskState(app, keyedTask.run);

        assert.equal(keyedTaskState.idempotencyKey, "state-task-key", JSON.stringify(keyedTaskState));
        const resumedAgain = await app.queues.resume("default", { reason: "surface: release the keyed task" });

        mustBe(resumedAgain, "APPLIED");
        assert.deepEqual(await completedValue(app.wait(keyedTask.run, { maxWait: BOUND })), {
          label: "state-keyed-task",
        });

        // WorkflowRunFacts of an active durable run, then its end request fields.
        const { result: started, traceId: workflowTrace } = await traced("surface-wf-state", () =>
          harness.whenRangeOpen(() => app.start(prog.waitGo, { label: "state-active" })));

        mustBe(started, "STARTED");
        const activeRun = started.run;

        await helpersH.waitSuspendedIn(app, activeRun, "WAIT_FOR_FIRST", { what: "the active state run" });
        const active = await workflowState(app, activeRun);

        assert.deepEqual(statusFacts(active.state), ["OPEN", "ACTIVE"], JSON.stringify(active));
        assert.deepEqual(
          [...active.allowedCommands].sort(),
          ["CANCEL", "FAIL", "MOVE_TO_VERSION", "PAUSE", "REQUEST_END"],
        );
        assert.equal(active.workflowName, "sr_wait_go", JSON.stringify(active));
        assert.equal(active.workflowVersion, 1, JSON.stringify(active));
        assert.equal(active.form, "DURABLE_FUNCTION", JSON.stringify(active));
        assert.equal(active.origin.kind, "SENT_BY_CALLER", JSON.stringify(active));
        assert.ok(isInstant(active.startedAt) && isInstant(active.dueAt), JSON.stringify(active));
        assert.ok(isInstant(active.deadline), JSON.stringify(active));
        assert.equal(active.idempotencyKey, undefined, JSON.stringify(active));
        assert.equal(active.limitPlace, "NO_RUN_LIMIT", JSON.stringify(active));
        assert.ok(active.endRequestedAt === undefined && active.endWindowEndsAt === undefined, JSON.stringify(active));
        assert.equal(active.pendingVersionMove, undefined, JSON.stringify(active));
        assert.equal(active.traceId, workflowTrace, JSON.stringify(active));

        const endWindow = H.Duration.seconds(30);
        const requested = await app.requestEnd(activeRun, { window: endWindow, reason: "surface: read end fields" });

        mustBe(requested, "END_REQUEST_RECORDED");
        const endFields = await workflowState(app, activeRun);
        const requestedAt = helpersH.must(endFields.endRequestedAt, JSON.stringify(endFields));
        const windowEndsAt = helpersH.must(endFields.endWindowEndsAt, JSON.stringify(endFields));
        const windowMs = windowEndsAt.toDate().getTime() - requestedAt.toDate().getTime();
        const askedMs = harness.durationMs(endWindow);

        assert.ok(askedMs - 1000 <= windowMs && windowMs <= askedMs, JSON.stringify(endFields));
        assert.ok(microsOf(requestedAt) >= microsOf(active.startedAt), JSON.stringify(endFields));
        const signaled = await app.signal(activeRun, Go, { note: "state-active-done" }, { matchKey: "state-active" });

        mustBe(signaled, "SIGNALED");
        assert.deepEqual(await completedValue(app.wait(activeRun, { maxWait: BOUND })), { label: "state-active" });

        // WorkflowRunFacts of a paused run and its listed summary row; then resume and complete it.
        const pausedStart = await harness.whenRangeOpen(() => app.start(prog.waitGo, { label: "state-paused" }));

        mustBe(pausedStart, "STARTED");
        const pausedRun = pausedStart.run;

        await helpersH.waitSuspendedIn(app, pausedRun, "WAIT_FOR_FIRST", { what: "the paused state run" });
        const pausedCommand = await app.pause(pausedRun, { reason: "surface: paused state read" });

        mustBe(pausedCommand, "APPLIED");
        const pausedState = await workflowState(app, pausedRun);

        assert.deepEqual(statusFacts(pausedState.state), ["PAUSED", "OPERATOR"], JSON.stringify(pausedState));
        assert.deepEqual([...pausedState.allowedCommands].sort(), ["CANCEL", "FAIL", "MOVE_TO_VERSION", "RESUME"]);
        const rows = await listRunRows(app, H.RunFilter.openWorkflowRuns({ workflow: prog.waitGo }));
        const pausedRows = rows.filter((row) => invariants.isSameId(row.run, pausedRun.id));

        assert.equal(pausedRows.length, 1, JSON.stringify(pausedRows));
        const pausedRow = helpersH.must(pausedRows[0], "the paused row");

        mustBe(pausedRow, "WORKFLOW");
        assert.equal(pausedRow.form, "DURABLE_FUNCTION", JSON.stringify(pausedRow));
        assert.equal(pausedRow.name, "sr_wait_go", JSON.stringify(pausedRow));
        assert.equal(pausedRow.workflowVersion, 1, JSON.stringify(pausedRow));
        assert.deepEqual(statusFacts(pausedRow.state), ["PAUSED", "OPERATOR"], JSON.stringify(pausedRow));
        assert.ok(isInstant(pausedRow.sentAt), JSON.stringify(pausedRow));
        const resumedCommand = await app.resume(pausedRun, { reason: "surface: resumed state read" });

        mustBe(resumedCommand, "APPLIED");
        const resumed = await workflowState(app, pausedRun);

        assert.deepEqual(statusFacts(resumed.state), ["OPEN", "ACTIVE"], JSON.stringify(resumed));

        const signaledPaused = await app.signal(pausedRun, Go, { note: "state-paused-done" }, {
          matchKey: "state-paused",
        });

        mustBe(signaledPaused, "SIGNALED");
        assert.deepEqual(await completedValue(app.wait(pausedRun, { maxWait: BOUND })), { label: "state-paused" });

        // Quarantined status and its allowed commands; a failed task summary row.
        const quarantinedStart = await harness.whenRangeOpen(() =>
          app.start(prog.alwaysRaise, { label: "state-quarantine" }));

        mustBe(quarantinedStart, "STARTED");
        const quarantinedRun = quarantinedStart.run;
        const held = await helpersH.waitQuarantined(app, quarantinedRun, { what: "the state quarantine" });
        const quarantined = await workflowState(app, quarantinedRun);

        mustBe(quarantined.state, "QUARANTINED");
        assert.equal(quarantined.state.code, "QUARANTINED", JSON.stringify(quarantined));
        assert.deepEqual(comparable(quarantined.state.quarantine), comparable(held), JSON.stringify(quarantined));
        assert.deepEqual(
          [...quarantined.allowedCommands].sort(),
          ["CANCEL", "FAIL", "MOVE_TO_VERSION", "UNBLOCK"],
        );

        const cancelledQuarantine = await app.cancel(quarantinedRun, {
          runningSteps: "STOP_RUNNING_STEPS",
          reason: "surface: end quarantine",
        });

        mustBe(cancelledQuarantine, "APPLIED");
        const quarantineEnd = await app.wait(quarantinedRun, { maxWait: BOUND });

        mustBe(quarantineEnd, "NOT_COMPLETED");

        const failedTask = await harness.whenRangeOpen(() =>
          app.send(prog.raiseTask, { label: "state-failed-task" }));

        mustBe(failedTask, "SENT");
        const failedEnd = await app.wait(failedTask.run, { maxWait: BOUND });

        mustBe(failedEnd, "NOT_COMPLETED");
        const taskRows = await listRunRows(app, H.RunFilter.endedTaskRuns({ task: prog.raiseTask }));
        const failedRows = taskRows.filter((row) => invariants.isSameId(row.run, failedTask.run.id));

        assert.equal(failedRows.length, 1, JSON.stringify(failedRows));
        const failedRow = helpersH.must(failedRows[0], "the failed row");

        mustBe(failedRow, "TASK");
        assert.equal(failedRow.form, "TASK", JSON.stringify(failedRow));
        assert.equal(failedRow.name, "sr_raise_task", JSON.stringify(failedRow));
        mustBe(failedRow.state, "ENDED");
        assert.equal(failedRow.state.end, "FAILED", JSON.stringify(failedRow));
        assert.ok(isInstant(failedRow.sentAt), JSON.stringify(failedRow));

        // A pending version move and a held run-limit place.
        const moving = await harness.whenRangeOpen(() => app.start(prog.moveSignal, { label: "state-move" }));

        mustBe(moving, "STARTED");
        await helpersH.waitSuspendedIn(app, moving.run, "WAIT_FOR_FIRST", { what: "the moving state run" });
        const movedCommand = await app.moveToVersion(moving.run, { version: 2, reason: "surface: pending version move" });

        mustBe(movedCommand, "VERSION_MOVE_RECORDED");
        assert.equal(movedCommand.version, 2, JSON.stringify(movedCommand));
        const movingState = await workflowState(app, moving.run);

        assert.equal(movingState.workflowVersion, 1, JSON.stringify(movingState));
        assert.equal(movingState.pendingVersionMove, 2, JSON.stringify(movingState));
        const movedSignal = await app.signal(moving.run, Go, { note: "moved" }, { matchKey: "state-move" });

        mustBe(movedSignal, "SIGNALED");
        assert.deepEqual(await completedValue(app.wait(moving.run, { maxWait: BOUND })), {
          label: "state-move",
          version: 2,
        });
        const movingEnd = await workflowState(app, moving.run);

        assert.equal(movingEnd.workflowVersion, 2, JSON.stringify(movingEnd));
        assert.equal(movingEnd.pendingVersionMove, undefined, JSON.stringify(movingEnd));
        assert.deepEqual(statusFacts(movingEnd.state), ["ENDED", "COMPLETED"], JSON.stringify(movingEnd));

        const limited = await harness.whenRangeOpen(() => app.start(prog.limited, { label: "state-limit" }));

        mustBe(limited, "STARTED");
        await helpersH.waitSuspendedIn(app, limited.run, "WAIT_FOR_FIRST", { what: "the limited state run" });
        const limitedState = await workflowState(app, limited.run);

        assert.equal(limitedState.limitPlace, "HOLDS_PLACE", JSON.stringify(limitedState));
        const limitedSignal = await app.signal(limited.run, Go, { note: "limited" }, { matchKey: "state-limit" });

        mustBe(limitedSignal, "SIGNALED");
        assert.deepEqual(await completedValue(app.wait(limited.run, { maxWait: BOUND })), {
          label: "state-limit",
          version: 1,
        });

        // Keyed workflow: idempotency key on state, OPEN while open, ENDED after it ends.
        const stateKey = H.Once.forever("surface-state-key");

        const keyedStart = await harness.whenRangeOpen(() =>
          app.startKeyed(prog.waitGo, { label: "state-keyed" }, { key: stateKey }));

        mustBe(keyedStart, "STARTED");
        const keyedRun = keyedStart.run;

        await helpersH.waitSuspendedIn(app, keyedRun, "WAIT_FOR_FIRST", { what: "the keyed state run" });
        const keyedState = await workflowState(app, keyedRun);

        assert.equal(keyedState.idempotencyKey, "surface-state-key", JSON.stringify(keyedState));
        const openKey = await app.runForKey(prog.waitGo, "surface-state-key");

        mustBe(openKey, "FOUND");
        // guarantee: R05p
        assert.deepEqual([openKey.value.kind, openKey.value.run.id.toText()], ["OPEN", keyedRun.id.toText()], `keyed read of the open run: `);
        const missingKey = await app.runForKey(prog.waitGo, "surface-key-not-used");

        mustBe(missingKey, "NO_RUN_FOR_KEY");
        const keyedSignal = await app.signal(keyedRun, Go, { note: "keyed-done" }, { matchKey: "state-keyed" });

        mustBe(keyedSignal, "SIGNALED");
        assert.deepEqual(await completedValue(app.wait(keyedRun, { maxWait: BOUND })), { label: "state-keyed" });
        const endedKey = await app.runForKey(prog.waitGo, "surface-state-key");

        mustBe(endedKey, "FOUND");
        mustBe(endedKey.value, "ENDED");
        assert.equal(endedKey.value.run.id.toText(), keyedRun.id.toText(), JSON.stringify(endedKey));
        assert.equal(endedKey.value.end, "COMPLETED", JSON.stringify(endedKey));

        // Graph form and its workflow summary row.
        const graphStart = await harness.whenRangeOpen(() => app.start(prog.graph, { label: "graph-state" }));

        mustBe(graphStart, "STARTED");
        const graphRun = graphStart.run;

        assert.deepEqual(await completedValue(app.wait(graphRun, { maxWait: BOUND })), { label: "graph-state" });
        const graphState = await workflowState(app, graphRun);

        assert.equal(graphState.form, "GRAPH", JSON.stringify(graphState));
        const graphRows = await listRunRows(app, H.RunFilter.endedWorkflowRuns({ children: "INCLUDED", workflow: prog.graph }));
        const graphSummary = graphRows.filter((row) => invariants.isSameId(row.run, graphRun.id));

        assert.equal(graphSummary.length, 1, JSON.stringify(graphSummary));
        const row = helpersH.must(graphSummary[0], "the graph row");

        mustBe(row, "WORKFLOW");
        assert.equal(row.form, "GRAPH", JSON.stringify(row));
        assert.equal(row.name, "sr_graph", JSON.stringify(row));
        assert.equal(row.workflowVersion, 1, JSON.stringify(row));
        assert.deepEqual(statusFacts(row.state), ["ENDED", "COMPLETED"], JSON.stringify(row));
        assert.ok(isInstant(row.sentAt), JSON.stringify(row));

        // The completed task's sentAt came from the state read.
        assert.ok(sentAt.toDate().getTime() <= Date.now(), sentAt.toDate().toISOString());
        await invariants.checkNoStuckRun(app);
      });
    });
  });
}, 360_000);

test("surface_02_every_held_call_text_parses_to_its_deferred_variant", async () => {
  await withTempDatabase("surface02_texts_app", async (appUrl) => {
    await harness.withScenario("surface02_call_texts", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start(LOCATOR, { name: "w1" });
      const app = outboxApp(prog.definitions, url, appUrl);

      try {
        await harness.liveWorkerId(app, worker.pid);
        const installed = await app.ops.installOutbox(OUTBOX_NAME);

        mustBe(installed, "OUTBOX_INSTALLED");
        const source = await harness.whenRangeOpen(() => app.send(prog.echo, { label: "dc-source" }));

        mustBe(source, "SENT");
        assert.deepEqual(await completedValue(app.wait(source.run, { maxWait: BOUND })), { label: "dc-source" });
        const openStart = await harness.whenRangeOpen(() => app.start(prog.waitGo, { label: "dc-open" }));

        mustBe(openStart, "STARTED");
        const openRun = openStart.run;

        await helpersH.waitSuspendedIn(app, openRun, "WAIT_FOR_FIRST", { what: "the dc-open wait" });

        await withConnection(appUrl, async (connection) => {
          await assert.rejects(
            app.inTransaction(connection, { database: OUTBOX_NAME }, async (tx) => {
              const cases: [string, H.DeferredCall["kind"], { readonly kind: string; toText(): string }][] = [];

              const send = await tx.afterCommit.send(prog.echo, { label: "dc-send" });

              mustBe(send, "SEND_HELD");
              cases.push(["send", "SEND", send.call]);

              const sendKeyed = await tx.afterCommit.sendKeyed(prog.echo, { label: "dc-send-keyed" }, {
                key: H.Once.forever("dc-send-key"),
              });

              mustBe(sendKeyed, "SEND_HELD");
              cases.push(["send_keyed", "SEND_KEYED", sendKeyed.call]);
              const sendBatch = await tx.afterCommit.sendBatch(prog.echo, [{ input: { label: "dc-batch" } }]);

              mustBe(sendBatch, "SEND_BATCH_HELD");
              cases.push(["send_batch", "SEND_BATCH", sendBatch.call]);

              const sendBatchKeyed = await tx.afterCommit.sendBatchKeyed(prog.echo, [
                { input: { label: "dc-batch-keyed" }, key: H.Once.forever("dc-batch-key") },
              ]);

              mustBe(sendBatchKeyed, "SEND_BATCH_HELD");
              cases.push(["send_batch_keyed", "SEND_BATCH_KEYED", sendBatchKeyed.call]);
              const start = await tx.afterCommit.start(prog.waitGo, { label: "dc-start" });

              mustBe(start, "START_HELD");
              cases.push(["start", "START", start.call]);

              const startKeyed = await tx.afterCommit.startKeyed(prog.waitGo, { label: "dc-start-keyed" }, {
                key: H.Once.forever("dc-start-key"),
              });

              mustBe(startKeyed, "START_HELD");
              cases.push(["start_keyed", "START_KEYED", startKeyed.call]);
              const startBatch = await tx.afterCommit.startBatch(prog.waitGo, [{ input: { label: "dc-start-batch" } }]);

              mustBe(startBatch, "START_BATCH_HELD");
              cases.push(["start_batch", "START_BATCH", startBatch.call]);

              const startBatchKeyed = await tx.afterCommit.startBatchKeyed(prog.waitGo, [
                { input: { label: "dc-start-batch-keyed" }, key: H.Once.forever("dc-start-batch-key") },
              ]);

              mustBe(startBatchKeyed, "START_BATCH_HELD");
              cases.push(["start_batch_keyed", "START_BATCH_KEYED", startBatchKeyed.call]);
              const signal = await tx.afterCommit.signal(openRun, Go, { note: "dc-signal" }, { matchKey: "dc-open" });

              mustBe(signal, "SIGNAL_HELD");
              cases.push(["signal", "SIGNAL", signal.call]);

              const signalOrStart = await tx.afterCommit.signalOrStart(prog.waitGo, { label: "dc-sos" }, Go, { note: "dc-sos" }, {
                key: H.Once.forever("dc-sos-key"),
                matchKey: "dc-sos",
              });

              mustBe(signalOrStart, "SIGNAL_OR_START_HELD");
              cases.push(["signal_or_start", "SIGNAL_OR_START", signalOrStart.call]);
              const rerun = await tx.afterCommit.rerun(source.run, { reason: "dc-rerun" });

              mustBe(rerun, "RERUN_HELD");
              cases.push(["rerun", "RERUN", rerun.call]);

              const rerunKeyed = await tx.afterCommit.rerunKeyed(source.run, {
                reason: "dc-rerun-keyed",
                key: H.Once.forever("dc-rerun-key"),
              });

              mustBe(rerunKeyed, "RERUN_HELD");
              cases.push(["rerun_keyed", "RERUN_KEYED", rerunKeyed.call]);

              for (const [label, expected, call] of cases) {
                assert.equal(call.kind, expected, label);
                const text = call.toText();

                assert.ok(typeof text === "string" && text !== "", label);
                const parsed = H.DeferredCall.parse(text);

                mustBe(parsed, "OK", `${label}: `);
                // guarantee: P8-8
                assert.deepEqual([parsed.value.kind, parsed.value.toText()], [expected, text], `parsed form of a held call: ${label}`);
              }

              assert.equal(cases.length, 12);
              throw new RollBack();
            }),
            RollBack,
          );
        });

        const cancelled = await app.cancel(openRun, {
          runningSteps: "STOP_RUNNING_STEPS",
          reason: "surface: end dc-open",
        });

        mustBe(cancelled, "APPLIED");
        const end = await app.wait(openRun, { maxWait: BOUND });

        mustBe(end, "NOT_COMPLETED");
      } finally {
        await app.close();
      }
    });
  });
}, 360_000);

const CALL_NAMES = [
  "SEND", "SEND_BATCH", "START", "START_BATCH", "SIGNAL", "SIGNAL_OR_START", "RERUN", "REPEAT",
  "RUN_FOR_KEY", "CALL_ANSWER", "WAIT", "WAIT_CHANGE", "WAIT_PUBLISHED", "WAIT_REPLY", "WAIT_OUTPUT",
  "STATE", "INPUT", "PUBLISHED", "ATTEMPTS", "STEPS", "STEP", "END_HOOKS", "HISTORY", "CANCEL_RUN",
  "PAUSE_WORKFLOW_RUN", "RESUME_WORKFLOW_RUN", "UNBLOCK_WORKFLOW_RUN", "FAIL_WORKFLOW_RUN",
  "REQUEST_WORKFLOW_END", "MOVE_WORKFLOW_TO_VERSION", "PUBLISH", "READ_PUBLISHED", "WRITE_OUTPUT",
  "REPLY", "CREATE_SCHEDULE", "CHANGE_SCHEDULE", "REMOVE_SCHEDULE", "PAUSE_SCHEDULE", "RESUME_SCHEDULE",
  "FIRE_SCHEDULE", "SCHEDULE_STATE", "SCHEDULE_FIRES", "QUEUE_STATE", "PAUSE_QUEUE", "RESUME_QUEUE",
  "SET_MAX_OPEN", "LIMIT_STATE", "LIMIT_RUNS", "REGISTER_FEED_READER", "UNREGISTER_FEED_READER", "READ_FEED",
  "FEED_POSITION", "LIST_RUNS", "HEALTH", "DRAIN_WORKER", "REGISTERED_WORKFLOW", "DATABASE_TIME", "CHECK_LIVE",
  "REPLAY_TEST", "INSTALL_OUTBOX", "SERVE", "CREATE", "CHECK", "PARSE", "TEST_RUNTIME",
] as const satisfies readonly H.CallName[];

// `CallName` is a type in TypeScript: the typecheck fails when the union has a name that the list has not.
const EVERY_CALL_NAME_LISTED: [Exclude<H.CallName, (typeof CALL_NAMES)[number]>] extends [never] ? true : never = true;

function isCalledReason(value: unknown): value is { readonly subject: { readonly call: H.CallName } } {
  return typeof value === "object" && value !== null && "subject" in value
    && typeof value.subject === "object" && value.subject !== null && "call" in value.subject;
}

/** The `subject.call` of the reason of a failed outcome or of an `Err` is `expected`. */
function called(outcome: object, expected: H.CallName): void {
  const reason = "error" in outcome ? outcome.error : "reason" in outcome ? outcome.reason : undefined;

  if (!isCalledReason(reason)) {
    assert.fail(`${expected}: no reason in ${JSON.stringify(outcome)}`);
  }

  assert.equal(reason.subject.call, expected, `subject call of ${expected}: ${JSON.stringify(outcome)}`);
}

test("surface_02_call_name_enum_and_live_subject_calls", async () => {
  assert.ok(EVERY_CALL_NAME_LISTED);
  assert.equal(new Set(CALL_NAMES).size, 65);

  await harness.withScenario("surface02_call_names", async ({ url, workers }) => {
    const prog = program();
    const worker = workers.start(LOCATOR, { name: "w1" });
    const old = new Date(Date.now() - 2 * 24 * 60 * 60 * 1000);
    const unknownTask = H.TaskRunRef.ofId(unknownTaskRunId(old));
    const unknownWorkflow = H.GraphRunRef.ofId(unknownWorkflowRunId(old));
    const unknownDurable = H.DurableRunRef.ofId(unknownWorkflow.id);

    const published = H.definePublishedValue({
      name: "surface_call_name_published",
      value: H.h.object({ label: H.h.string() }),
    });

    const badName = "surface\ud800bad";
    const pattern = H.SchedulePattern.interval(H.Duration.hours(1));
    const zero = H.Duration.seconds(0);

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // Send and start verbs refuse an invalid priority or an empty batch.
      called(await app.send(prog.echo, { label: "cn-send" }, { priority: 0 }), "SEND");
      called(await app.sendBatch(prog.echo, []), "SEND_BATCH");
      called(await app.start(prog.waitGo, { label: "cn-start" }, { priority: 0 }), "START");
      called(await app.startBatch(prog.waitGo, []), "START_BATCH");
      called(await app.signal(unknownWorkflow, Go, { note: "cn" }, { matchKey: "cn" }), "SIGNAL");
      called(
        await app.signalOrStart(prog.waitGo, { label: "cn-sos" }, Go, { note: "cn" }, {
          key: H.Once.forever("k".repeat(300)),
          matchKey: "cn",
          dedupKey: "cn",
        }),
        "SIGNAL_OR_START",
      );
      called(await app.rerun(unknownTask, { reason: "cn-rerun" }), "RERUN");
      called(await app.runForKey(prog.waitGo, "bad\ud800key"), "RUN_FOR_KEY");

      // Labeled reads and waits of an absent run.
      called(await app.wait(unknownWorkflow, { maxWait: zero }), "WAIT");
      called(await app.waitChange(unknownWorkflow, { maxWait: zero }), "WAIT_CHANGE");
      called(await app.waitPublished(unknownWorkflow, published, { maxWait: zero }), "WAIT_PUBLISHED");
      called(await app.waitOutput(unknownTask, { maxWait: zero }), "WAIT_OUTPUT");
      called(await app.state(unknownWorkflow), "STATE");
      called(await app.input(unknownWorkflow), "INPUT");
      called(await app.published(unknownWorkflow, published), "PUBLISHED");
      called(await app.attempts(unknownTask), "ATTEMPTS");
      called(await app.steps(unknownWorkflow, { pageSize: 10 }), "STEPS");
      called(await app.step(unknownWorkflow, "missing", prog.echo), "STEP");
      called(await app.endHooks(unknownWorkflow), "END_HOOKS");
      called(await app.history(unknownWorkflow, { pageSize: 10 }), "HISTORY");

      // Operator commands on absent targets.
      called(await app.cancel(unknownTask, { scope: "STOP_IF_RUNNING", reason: "cn" }), "CANCEL_RUN");
      called(await app.pause(unknownWorkflow, { reason: "cn" }), "PAUSE_WORKFLOW_RUN");
      called(await app.resume(unknownWorkflow, { reason: "cn" }), "RESUME_WORKFLOW_RUN");
      called(
        await app.fail(unknownWorkflow, { runningSteps: "LET_RUNNING_STEPS_FINISH", reason: "cn" }),
        "FAIL_WORKFLOW_RUN",
      );
      called(
        await app.requestEnd(unknownDurable, { window: H.Duration.seconds(10), reason: "cn" }),
        "REQUEST_WORKFLOW_END",
      );
      called(await app.moveToVersion(unknownDurable, { version: 2, reason: "cn" }), "MOVE_WORKFLOW_TO_VERSION");

      // Schedules, queues and limits with an invalid name.
      called(
        await app.schedules.create({
          name: badName,
          target: prog.echo,
          input: { label: "cn" },
          pattern,
          timezone: "UTC",
          catchUp: 1,
          reason: "cn",
        }),
        "CREATE_SCHEDULE",
      );
      called(await app.schedules.pause(badName, { reason: "cn" }), "PAUSE_SCHEDULE");
      called(await app.schedules.resume(badName, { reason: "cn" }), "RESUME_SCHEDULE");
      called(await app.schedules.fire(badName, { fireTime: new Date(), reason: "cn" }), "FIRE_SCHEDULE");
      called(await app.schedules.state(badName), "SCHEDULE_STATE");
      called(await app.schedules.fires(badName, { pageSize: 10 }), "SCHEDULE_FIRES");
      called(await app.queues.state(badName), "QUEUE_STATE");
      called(await app.queues.pause(badName, { reason: "cn" }), "PAUSE_QUEUE");
      called(await app.queues.resume(badName, { reason: "cn" }), "RESUME_QUEUE");
      called(await app.limits.setMaxOpen(badName, { maxOpen: 1, reason: "cn" }), "SET_MAX_OPEN");
      called(await app.limits.state(badName), "LIMIT_STATE");
      called(await app.limits.listRuns(badName, { pageSize: 10 }), "LIMIT_RUNS");
      called(await app.ops.registeredWorkflow(badName), "REGISTERED_WORKFLOW");
      called(await app.ops.installOutbox("not_declared"), "INSTALL_OUTBOX");

      // Client and local parse checks.
      const created = H.Horsies.create(prog.definitions, {
        database: { url },
        giveUpAfter: H.Duration.seconds(-1),
      });

      mustBe(created, "ERR");
      assert.equal(created.error.kind, "INVALID_CONFIG", JSON.stringify(created));
      assert.equal(created.error.subject.call, "CREATE", JSON.stringify(created));

      const badTask = H.defineTask({
        name: "surface_call_name_bad_task",
        input: H.h.object({ label: H.h.string() }),
        output: H.h.object({ label: H.h.string() }),
        execution: "SHARED_ASYNC",
        timeout: H.Duration.seconds(1),
        retry: H.Retry.fixed({ maxAttempts: 1, delay: H.Duration.seconds(1), on: ["TASK_TIMEOUT"] }),
      });

      const badBody = H.implement(badTask, async (_attempt, value) => H.ok({ label: value.label }));
      const checked = H.check(H.Definitions({ tasks: [badBody] }));

      mustBe(checked, "ERR");
      assert.equal(checked.error.kind, "INVALID_CONFIG", JSON.stringify(checked));
      assert.equal(checked.error.subject.call, "CHECK", JSON.stringify(checked));

      const parsed = H.WorkflowRunId.parse("not-a-workflow-run-id");

      mustBe(parsed, "ERR");
      assert.equal(parsed.error.kind, "INVALID_CALL", JSON.stringify(parsed));
      assert.equal(parsed.error.subject.call, "PARSE", JSON.stringify(parsed));

      let timer: ReturnType<typeof setTimeout> | undefined;

      const served = await Promise.race([
        app.serve(),
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(() => {
            reject(new Error("serve() of an app with no worker did not return within 5 s"));
          }, 5_000);
        }),
      ]);

      clearTimeout(timer);
      mustBe(served, "ERR");
      mustBe(served.error, "INVALID_CALL");
      assert.equal(served.error.code, "WORKER_CONFIG_MISSING", JSON.stringify(served));
      assert.equal(served.error.subject.call, "SERVE", JSON.stringify(served));
    });

    const unreachable = harness.producer(prog.definitions, "postgresql://postgres@127.0.0.1:1/surface_call_names", {
      giveUpAfter: CLOSED_PORT_GIVE_UP,
    });

    try {
      called(await unreachable.feed.currentPosition(), "FEED_POSITION");
      called(await unreachable.ops.listRuns(H.RunFilter.openTaskRuns(), { pageSize: 10 }), "LIST_RUNS");
      called(await unreachable.ops.health(), "HEALTH");
      called(await unreachable.ops.databaseTime(), "DATABASE_TIME");
    } finally {
      await unreachable.close();
    }
  });
}, 360_000);
