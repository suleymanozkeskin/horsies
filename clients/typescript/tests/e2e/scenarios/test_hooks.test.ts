// Scenario HOK-01: order lifecycle notifications through end hooks, on live workers.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersL from "./helpers_l.ts";
import * as harness from "./harness.ts";
import { feedSince, watchFeed } from "./helpers_feed.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import type { Mode } from "./programs/common.ts";
import * as hookProgram from "./programs/notifications.ts";
import {
  HOOK_GATE,
  LATE_QUEUE,
  Release,
  hookKey,
} from "./programs/notifications.ts";

const HOK_01_MODES: readonly Mode[] = ["shared_async", "isolated"];

// The hook runs of the scenario (the specification, counted from the program): graph run hooks 2 (one per graph),
// label node hooks 2, charge step hooks 2, audit_trail hooks 2, slow_hook 1 (the second order's hook is refused).
const EXPECTED_HOOK_RUNS = 9;

type HookRunId = H.TaskRunId | H.WorkflowRunId;

async function hookRuns(
  app: H.Perennial,
  subject: invariants.AnyWorkflowRunRef,
  step: number | string | undefined,
  count: number,
  what: string,
): Promise<readonly HookRunId[]> {
  /** The runs that the end hooks of a run or one of its steps started, once there are `count` of them. */
  return await helpersH.waitUntil(
    async () => {
      let found;

      if (subject.form === "GRAPH") {
        found = step === undefined
          ? await app.endHooks(subject)
          : await app.endHooks(subject, { node: String(step) });
      } else {
        found = step === undefined
          ? await app.endHooks(subject)
          : await app.endHooks(subject, { step: Number(step) });
      }

      if (found.kind !== "FOUND") {
        return undefined;
      }

      return found.value.runs.length === count ? found.value.runs : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

async function nodeStepNumber(
  app: H.Perennial,
  run: H.GraphRunRef<hookProgram.ShipIn, hookProgram.Dispatched>,
  node: string,
  definition: hookProgram.Program["labelTask"],
): Promise<number> {
  const found = await app.step(run, node, definition);

  // guarantee: D36p
  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind !== "FOUND") {
    throw new Error(JSON.stringify(found));
  }

  return found.value.facts.number;
}

function hookRunAt(runs: readonly HookRunId[], index: number, subject: string): HookRunId {
  const run = runs[index];

  // guarantee: D66p
  assert.ok(run !== undefined, `${subject}: no hook run at ${String(index)}`);

  return run;
}

describe("HOK-01 end hooks on every trigger with typed inputs, a failing hook, a full limit and a killed hook worker", () => {
  for (const mode of HOK_01_MODES) {
    test(`hok_01_end_hooks_on_every_trigger_with_typed_inputs_a_failing_hook_a_full_limit_and_a_killed_hook_worker [${mode}]`, async () => {
      await harness.withScenario(`hok01_${mode}`, async ({ url, workers }) => {
        const prog = hookProgram.program(mode);
        const locator = `notifications:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await helpersH.liveWorkerId(app, first.pid);
          const feedStart = await watchFeed(app, "hok01");

          // Two graph runs: one completes, one fails (its label node ends with a declared error).
          const startedG1 = await harness.whenRangeOpen(() =>
            app.start(prog.shipment, { orderId: "g1", labelFails: false })
          );

          // guarantee: R56p
          assert.equal(startedG1.kind, "STARTED", JSON.stringify(startedG1));

          if (startedG1.kind !== "STARTED") {
            throw new Error(JSON.stringify(startedG1));
          }

          const g1 = startedG1.run;

          const startedG2 = await harness.whenRangeOpen(() =>
            app.start(prog.shipment, { orderId: "g2", labelFails: true })
          );

          assert.equal(startedG2.kind, "STARTED", JSON.stringify(startedG2));

          if (startedG2.kind !== "STARTED") {
            throw new Error(JSON.stringify(startedG2));
          }

          const g2 = startedG2.run;
          const endG1 = await helpers.waitForEnd(app, g1, { bound: harness.STEP_BOUND });

          assert.deepEqual(endG1, { kind: "COMPLETED", value: { orderId: "g1" } }, JSON.stringify(endG1));
          const endG2 = await helpers.waitForEnd(app, g2, { bound: harness.STEP_BOUND });
          const g2Read = endG2 as { readonly kind: string; readonly reason?: { readonly kind?: string } };

          assert.equal(g2Read.kind, "NOT_COMPLETED", JSON.stringify(endG2));
          assert.equal(g2Read.reason?.kind, "END_JOIN_NOT_MET", JSON.stringify(endG2));

          const graphHooks: Record<string, readonly HookRunId[]> = {
            g1: await hookRuns(app, g1, undefined, 1, "g1: the run end hook"),
            g2: await hookRuns(app, g2, undefined, 1, "g2: the run end hook"),
          };

          const labelHooks: Record<string, readonly HookRunId[]> = {
            g1: await hookRuns(app, g1, "label", 1, "g1: the label node hook"),
            g2: await hookRuns(app, g2, "label", 1, "g2: the label node hook"),
          };

          const labelStep: Record<string, number> = {
            g1: await nodeStepNumber(app, g1, "label", prog.labelTask),
            g2: await nodeStepNumber(app, g2, "label", prog.labelTask),
          };

          // Two order runs: o1 is released and completes; o2 is cancelled. Both charge first.
          const startedO1 = await harness.whenRangeOpen(() =>
            app.start(prog.orderFlow, { orderId: "o1", holdPack: false })
          );

          assert.equal(startedO1.kind, "STARTED", JSON.stringify(startedO1));

          if (startedO1.kind !== "STARTED") {
            throw new Error(JSON.stringify(startedO1));
          }

          const o1 = startedO1.run;

          await helpersL.waitWaitOpen(app, o1, "o1: the Release wait open");
          await helpersH.waitUntil(
            async () => ((await ledger.effects(url)).some((e) => e.effect === "pack" && e.key === "o1") ? true : undefined),
            { bound: harness.STEP_BOUND, what: "o1: pack finished before release" },
          );

          const chargeHooks: Record<string, readonly HookRunId[]> = {
            o1: await hookRuns(app, o1, 1, 1, "o1: the charge step hook"),
          };

          const released = await app.signal(o1, Release, { reason: "paid" }, { matchKey: "o1" });

          assert.equal(released.kind, "SIGNALED", JSON.stringify(released));
          const endO1 = await helpers.waitForEnd(app, o1, { bound: harness.STEP_BOUND });

          assert.deepEqual(endO1, { kind: "COMPLETED", value: { orderId: "o1" } }, JSON.stringify(endO1));

          const orderHooks: Record<string, readonly HookRunId[]> = {
            o1: await hookRuns(app, o1, undefined, 2, "o1: the two run end hooks"),
          };

          await helpersH.waitUntil(
            async () => {
              const starts = await ledger.bodyStarts(url, "slow_hook");

              return starts.some((start) => start.key === "o1") ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "o1: slow_hook standing at its gate" },
          );

          const startedO2 = await harness.whenRangeOpen(() =>
            app.start(prog.orderFlow, { orderId: "o2", holdPack: true })
          );

          assert.equal(startedO2.kind, "STARTED", JSON.stringify(startedO2));

          if (startedO2.kind !== "STARTED") {
            throw new Error(JSON.stringify(startedO2));
          }

          const o2 = startedO2.run;

          await helpersL.waitWaitOpen(app, o2, "o2: the Release wait open");
          await helpersH.waitUntil(
            async () => ((await ledger.bodyStarts(url, "pack")).some((s) => s.key === "o2") ? true : undefined),
            { bound: harness.STEP_BOUND, what: "o2: pack standing at its gate" },
          );
          chargeHooks["o2"] = await hookRuns(app, o2, 1, 1, "o2: the charge step hook");

          const cancelled = await app.cancel(o2, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "cancel o2",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const endO2 = await helpers.waitForEnd(app, o2, { bound: harness.STEP_BOUND });
          const o2Read = endO2 as { readonly kind: string; readonly reason?: { readonly kind?: string } };

          assert.equal(o2Read.kind, "NOT_COMPLETED", JSON.stringify(endO2));
          assert.equal(o2Read.reason?.kind, "CANCELLED", JSON.stringify(endO2));
          orderHooks["o2"] = await hookRuns(app, o2, undefined, 1, "o2: the one run end hook that started");
          let packHooksO2: readonly HookRunId[] = [];

          // guarantee: R18p
          assert.ok((packHooksO2 = await hookRuns(app, o2, 2, 1, "o2: the cancelled pack step hook")).length > 0);
          const packDone = { kind: "COMPLETED", value: { hook: "pack" } };

          assert.deepEqual(
            await helpers.waitForEnd(app, prog.notifyPack.ref(hookRunAt(packHooksO2, 0, "o2 pack hook") as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            }),
            packDone,
          );

          // Every hook run except slow_hook ends before the kill.
          for (const [orderId, runs] of Object.entries(orderHooks)) {
            const hookId = hookRunAt(runs, 0, `${orderId} order hook`);

            const audited = await helpers.waitForEnd(app, prog.auditTrail.ref(hookId as H.WorkflowRunId), {
              bound: harness.STEP_BOUND,
            });

            assert.deepEqual(audited, { kind: "COMPLETED", value: { orderId } }, `${orderId}: ${JSON.stringify(audited)}`);
          }

          for (const runs of Object.values(graphHooks)) {
            const hookId = hookRunAt(runs, 0, "graph hook");

            const done = await helpers.waitForEnd(app, prog.notifyGraphEnd.ref(hookId as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            });

            assert.deepEqual(done, { kind: "COMPLETED", value: { hook: "graph_end" } }, JSON.stringify(done));
          }

          for (const runs of Object.values(chargeHooks)) {
            const hookId = hookRunAt(runs, 0, "charge hook");

            const done = await helpers.waitForEnd(app, prog.notifyCharge.ref(hookId as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            });

            assert.deepEqual(done, { kind: "COMPLETED", value: { hook: "charge" } }, JSON.stringify(done));
          }

          for (const runs of Object.values(labelHooks)) {
            const hookId = hookRunAt(runs, 0, "label hook");

            const failed = await helpers.waitForEnd(app, prog.notifyLabel.ref(hookId as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            });

            const failedRead = failed as {
              readonly kind: string;
              readonly reason?: { readonly kind?: string; readonly code?: string };
            };

            assert.equal(failedRead.kind, "NOT_COMPLETED", JSON.stringify(failed));
            assert.equal(failedRead.reason?.kind, "BUILT_IN_FAILURE", JSON.stringify(failed));
            assert.equal(failedRead.reason?.code, "UNHANDLED_EXCEPTION", JSON.stringify(failed));
          }

          // The kill: the worker of slow_hook dies while the hook stands at its gate; a fresh worker finishes it.
          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await helpersH.liveWorkerId(app, second.pid);
          await ledger.openGate(url, HOOK_GATE);

          const slowId = hookRunAt(orderHooks["o1"] ?? [], 1, "o1 slow hook");
          const slow = prog.slowHook.ref(slowId as H.TaskRunId);
          const slowEnd = await helpers.waitForEnd(app, slow, { bound: harness.RECOVERY_BOUND });

          assert.deepEqual(slowEnd, { kind: "COMPLETED", value: { hook: "slow" } }, JSON.stringify(slowEnd));

          // outcome_everywhere: the subjects ended as run; no hook changed one.
          await invariants.checkWorkflowEnd(app, g1, "COMPLETED", endG1);
          await invariants.checkWorkflowNotCompleted(
            app,
            g2,
            "FAILED",
            "END_JOIN_NOT_MET",
            "END_JOIN_NOT_MET",
          );
          await invariants.checkWorkflowEnd(app, o1, "COMPLETED", endO1);
          await invariants.checkWorkflowNotCompleted(
            app,
            o2,
            "CANCELLED",
            "CANCELLED",
            "CANCELLED_BY_OPERATOR",
          );

          // The refused hook: the second order's slow_hook found the one place held.
          const refused = invariants.eventsOf(await invariants.history(app, o2), "END_HOOK_NOT_STARTED_EVENT");

          assert.equal(refused.length, 1, `o2: ${JSON.stringify(refused)}`);
          const refusedEvent = refused[0];

          assert.ok(refusedEvent !== undefined, "o2: missing refused end hook event");
          assert.equal(refusedEvent.step, undefined, JSON.stringify(refusedEvent));
          assert.equal(refusedEvent.code, "RUN_LIMIT_FULL", JSON.stringify(refusedEvent));
          assert.deepEqual(
            invariants.eventsOf(await invariants.history(app, o1), "END_HOOK_NOT_STARTED_EVENT"),
            [],
          );

          const notStarted = (await feedSince(app, "hok01", feedStart)).flatMap((event) =>
            event.kind === "END_HOOK_NOT_STARTED_EVENT" ? [[event.runId.toText(), event.step, event.code]] : []
          );

          // guarantee: E11p
          assert.deepEqual(notStarted, [[o2.id.toText(), undefined, "RUN_LIMIT_FULL"]], `feed end hooks not started: ${JSON.stringify(notStarted)}`);

          // The attempts of the hooks: the graph end hook retried after its first attempt raised; the label hook
          // failed with the unhandled exception; the charge and audit hooks each completed in one attempt.
          for (const [orderId, runs] of Object.entries(graphHooks)) {
            const hookId = hookRunAt(runs, 0, `${orderId} graph hook`);
            const facts = await invariants.attempts(app, prog.notifyGraphEnd.ref(hookId as H.TaskRunId));

            assert.equal(facts.length, 2, `${orderId}: graph end hook attempts ${JSON.stringify(facts)}`);
            const firstAttempt = facts[0];

            assert.ok(firstAttempt !== undefined, `${orderId}: no first graph end hook attempt`);
            assert.equal(firstAttempt.kind, "ENDED", `${orderId}: ${JSON.stringify(firstAttempt)}`);

            if (firstAttempt.kind === "ENDED") {
              assert.equal(firstAttempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(firstAttempt));

              if (firstAttempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
                assert.equal(firstAttempt.end.code, "UNHANDLED_EXCEPTION", JSON.stringify(firstAttempt));
              }
            }

            const secondAttempt = facts[1];

            assert.ok(
              secondAttempt !== undefined
              && secondAttempt.kind === "ENDED"
              && secondAttempt.end.kind === "ATTEMPT_COMPLETED",
              `${orderId}: ${JSON.stringify(secondAttempt)}`,
            );
          }

          for (const [orderId, runs] of Object.entries(labelHooks)) {
            const hookId = hookRunAt(runs, 0, `${orderId} label hook`);
            const facts = await invariants.attempts(app, prog.notifyLabel.ref(hookId as H.TaskRunId));

            assert.equal(facts.length, 1, `${orderId}: label hook attempts ${JSON.stringify(facts)}`);
            const attempt = facts[0];

            assert.ok(attempt !== undefined && attempt.kind === "ENDED", `${orderId}: ${JSON.stringify(attempt)}`);

            if (attempt !== undefined && attempt.kind === "ENDED") {
              assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(attempt));

              if (attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
                assert.equal(attempt.end.code, "UNHANDLED_EXCEPTION", JSON.stringify(attempt));
              }
            }
          }

          for (const [orderId, runs] of Object.entries(chargeHooks)) {
            const hookId = hookRunAt(runs, 0, `${orderId} charge hook`);
            const facts = await invariants.attempts(app, prog.notifyCharge.ref(hookId as H.TaskRunId));

            assert.equal(facts.length, 1, `${orderId}: charge hook attempts ${JSON.stringify(facts)}`);
            const attempt = facts[0];

            assert.ok(
              attempt !== undefined && attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
              `${orderId}: ${JSON.stringify(facts)}`,
            );
          }

          for (const [orderId, runs] of Object.entries(orderHooks)) {
            const hookRun = prog.auditTrail.ref(hookRunAt(runs, 0, `${orderId} order hook`) as H.WorkflowRunId);
            const step = await app.step(hookRun, 1, prog.auditStep);

            assert.equal(step.kind, "FOUND", `${orderId}: ${JSON.stringify(step)}`);

            if (step.kind !== "FOUND") {
              continue;
            }

            const facts = step.value.facts as H.StepFacts;

            assert.ok("run" in facts && facts.run.kind === "RUN", `${orderId}: ${JSON.stringify(facts)}`);

            if (!("run" in facts) || facts.run.kind !== "RUN") {
              continue;
            }

            const attempts = await invariants.attempts(
              app,
              prog.auditStep.ref(facts.run.runId as H.TaskRunId),
            );

            assert.equal(attempts.length, 1, `${orderId}: ${JSON.stringify(attempts)}`);
            const attempt = attempts[0];

            assert.ok(
              attempt !== undefined && attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
              `${orderId}: ${JSON.stringify(attempts)}`,
            );
          }

          // The kill of slow_hook: attempt 1 lost with the killed worker, attempt 2 completed.
          const slowAttempts = await invariants.attempts(app, slow);

          assert.equal(
            invariants.checkLostThenRetried(slowAttempts, { worker: killedWorker, subject: "slow_hook o1" }),
            1,
            JSON.stringify(slowAttempts),
          );

          // lineage: each hook run names its subject and its step.
          for (const [orderId, run] of [["g1", g1], ["g2", g2]] as const) {
            const graphHookId = hookRunAt(graphHooks[orderId] ?? [], 0, `${orderId} graph hook`);
            const labelHookId = hookRunAt(labelHooks[orderId] ?? [], 0, `${orderId} label hook`);

            await invariants.checkOrigin(app, prog.notifyGraphEnd.ref(graphHookId as H.TaskRunId), {
              kind: "END_HOOK_OF",
              runId: run.id,
            });
            await invariants.checkOrigin(app, prog.notifyLabel.ref(labelHookId as H.TaskRunId), {
              kind: "END_HOOK_OF",
              runId: run.id,
              step: labelStep[orderId] ?? -1,
            });
          }

          for (const [orderId, run] of [["o1", o1], ["o2", o2]] as const) {
            const chargeHookId = hookRunAt(chargeHooks[orderId] ?? [], 0, `${orderId} charge hook`);
            const orderHookId = hookRunAt(orderHooks[orderId] ?? [], 0, `${orderId} order hook`);

            await invariants.checkOrigin(app, prog.notifyCharge.ref(chargeHookId as H.TaskRunId), {
              kind: "END_HOOK_OF",
              runId: run.id,
              step: 1,
            });
            await invariants.checkOrigin(app, prog.auditTrail.ref(orderHookId as H.WorkflowRunId), {
              kind: "END_HOOK_OF",
              runId: run.id,
            });
          }

          await invariants.checkOrigin(app, slow, { kind: "END_HOOK_OF", runId: o1.id });

          // o3: its deadline passes at the Release wait; its run end hooks start on DEADLINE_PASSED.
          const startedO3 = await app.start(prog.orderFlow, { orderId: "o3", holdPack: false }, { deadline: H.Duration.seconds(2) });

          assert.equal(startedO3.kind, "STARTED", JSON.stringify(startedO3));

          if (startedO3.kind !== "STARTED") {
            throw new Error(JSON.stringify(startedO3));
          }

          const o3 = startedO3.run;
          const endO3 = await helpers.waitForEnd(app, o3, { bound: harness.STEP_BOUND });

          await invariants.checkWorkflowNotCompleted(app, o3, "DEADLINE_PASSED", "DEADLINE_PASSED", "WORKFLOW_RUN_DEADLINE_PASSED");
          assert.equal((endO3 as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(endO3));
          let o3Hooks: readonly HookRunId[] = [];

          // guarantee: R27p
          assert.ok((o3Hooks = await hookRuns(app, o3, undefined, 2, "o3: the run end hooks on DEADLINE_PASSED")).length > 0);
          const o3Audit = prog.auditTrail.ref(hookRunAt(o3Hooks, 0, "o3 audit hook") as H.WorkflowRunId);

          assert.deepEqual(await helpers.waitForEnd(app, o3Audit, { bound: harness.STEP_BOUND }), {
            kind: "COMPLETED",
            value: { orderId: "o3" },
          });
          await invariants.checkOrigin(app, o3Audit, { kind: "END_HOOK_OF", runId: o3.id });

          // late_label ends DEADLINE_PASSED while its queue is paused; boom_label raises.
          const pausedLate = await app.queues.pause(LATE_QUEUE.name, { reason: "hok01: hold late_label past its deadline" });

          assert.equal(pausedLate.kind, "APPLIED", JSON.stringify(pausedLate));
          const startedG3 = await app.start(prog.lateGraph, { orderId: "g3", labelFails: false });
          const startedG4 = await app.start(prog.boomGraph, { orderId: "g3", labelFails: false });

          assert.ok(startedG3.kind === "STARTED" && startedG4.kind === "STARTED", JSON.stringify({ startedG3, startedG4 }));
          const g3 = startedG3.run;
          const g4 = startedG4.run;
          let boomHooks: readonly HookRunId[] = [];

          // guarantee: R18p
          assert.ok((boomHooks = await hookRuns(app, g4, "boom_label", 1, "g4: boom_label node hook")).length > 0);

          assert.deepEqual(
            await helpers.waitForEnd(app, prog.notifyBoom.ref(hookRunAt(boomHooks, 0, "boom hook") as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            }),
            { kind: "COMPLETED", value: { hook: "boom" } },
          );

          // Read the deadline of the waiting late_label run, and wait until the database clock is past it.
          const deadline = await helpersH.waitUntil(
            async () => {
              const runId = await invariants.stepRunId(app, g3, "late_label", prog.lateLabelTask);

              if (runId === undefined) {
                return undefined;
              }

              const state = await app.state(prog.lateLabelTask.ref(runId as H.TaskRunId));

              assert.equal(state.kind, "FOUND", JSON.stringify(state));

              return state.kind === "FOUND" ? state.value.startBy : undefined;
            },
            { bound: harness.STEP_BOUND, what: "g3: late_label waiting with its deadline" },
          );

          await helpersH.waitUntil(
            async () => ((await helpersG.databaseTime(app)).toDate().getTime() > deadline.toDate().getTime() ? true : undefined),
            { bound: harness.STEP_BOUND, what: "g3: the database clock past the late_label deadline" },
          );
          const resumedLate = await app.queues.resume(LATE_QUEUE.name, { reason: "hok01: let late_label expire" });

          assert.equal(resumedLate.kind, "APPLIED", JSON.stringify(resumedLate));
          let lateHooks: readonly HookRunId[] = [];

          // guarantee: R18p
          assert.ok((lateHooks = await hookRuns(app, g3, "late_label", 1, "g3: late_label node hook")).length > 0);

          assert.deepEqual(
            await helpers.waitForEnd(app, prog.notifyLate.ref(hookRunAt(lateHooks, 0, "late hook") as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            }),
            { kind: "COMPLETED", value: { hook: "late" } },
          );

          for (const [run, what] of [[g3, "g3"], [g4, "g4"]] as const) {
            const ended = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

            assert.equal((ended as { readonly kind: string }).kind, "NOT_COMPLETED", `${what}: ${JSON.stringify(ended)}`);
          }

          // Every hook of o3 and every pack hook ends before the effects are read.
          const o3Charge = await hookRuns(app, o3, 1, 1, "o3: the charge step hook");

          assert.deepEqual(
            await helpers.waitForEnd(app, prog.notifyCharge.ref(hookRunAt(o3Charge, 0, "o3 charge hook") as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            }),
            { kind: "COMPLETED", value: { hook: "charge" } },
          );

          for (const [run, what] of [[o3, "o3"], [o1, "o1"]] as const) {
            const packRuns = await hookRuns(app, run, 2, 1, `${what}: the pack step hook`);

            assert.deepEqual(
              await helpers.waitForEnd(app, prog.notifyPack.ref(hookRunAt(packRuns, 0, `${what} pack hook`) as H.TaskRunId), {
                bound: harness.STEP_BOUND,
              }),
              packDone,
            );
          }

          assert.deepEqual(
            await helpers.waitForEnd(app, prog.slowHook.ref(hookRunAt(o3Hooks, 1, "o3 slow hook") as H.TaskRunId), {
              bound: harness.STEP_BOUND,
            }),
            { kind: "COMPLETED", value: { hook: "slow" } },
          );

          // effects_once: each hook saw the run, the input and the end of its subject (typed); a hook runs once per end.
          const graphKey: Record<string, string> = {
            g1: hookKey(g1.id, "g1", "COMPLETED", "completed"),
            g2: hookKey(g2.id, "g2", "FAILED", "join_not_met"),
          };

          const labelKey: Record<string, string> = {
            g1: `${g1.id.toText()}|${String(labelStep["g1"])}|g1|COMPLETED|completed`,
            g2: `${g2.id.toText()}|${String(labelStep["g2"])}|g2|FAILED|label_refused`,
          };

          const chargeKey: Record<string, string> = {
            o1: `${o1.id.toText()}|1|o1|COMPLETED|completed`,
            o2: `${o2.id.toText()}|1|o2|COMPLETED|completed`,
            o3: `${o3.id.toText()}|1|o3|COMPLETED|completed`,
          };

          const effects = await ledger.effects(url);
          const keysOf = (effect: string): Set<string> => new Set(effects.filter((e) => e.effect === effect).map((e) => e.key));

          // guarantee: R27p
          assert.ok(keysOf("audit").has("o2:CANCELLED:cancelled:CANCELLED_BY_OPERATOR"), JSON.stringify([...keysOf("audit")]));
          // guarantee: R27p
          assert.ok(keysOf("audit").has("o3:DEADLINE_PASSED:deadline_passed:WORKFLOW_RUN_DEADLINE_PASSED"), JSON.stringify([...keysOf("audit")]));
          // guarantee: R18p
          assert.ok(keysOf("pack_hook").has("o2|CANCELLED|cancelled"), JSON.stringify([...keysOf("pack_hook")]));
          // guarantee: R18p
          assert.ok(keysOf("late_hook").has("g3|DEADLINE_PASSED|deadline_passed"), JSON.stringify([...keysOf("late_hook")]));
          // guarantee: R18p
          assert.ok(keysOf("boom_hook").has("g3|FAILED|UNHANDLED_EXCEPTION"), JSON.stringify([...keysOf("boom_hook")]));
          // effects_once: no effect beyond these, and none applied twice. The held pack of o2 applies no effect.
          await invariants.checkEffectsOnce(url, {
            label: new Set(["g1"]),
            dispatch: new Set(["g1"]),
            charge: new Set(["o1", "o2", "o3"]),
            pack: new Set(["o1", "o3"]),
            graph_hook: new Set(Object.values(graphKey)),
            label_hook: new Set(Object.values(labelKey)),
            charge_hook: new Set(Object.values(chargeKey)),
            pack_hook: new Set(["o1|COMPLETED|completed", "o2|CANCELLED|cancelled", "o3|COMPLETED|completed"]),
            late_hook: new Set(["g3|DEADLINE_PASSED|deadline_passed"]),
            boom_hook: new Set(["g3|FAILED|UNHANDLED_EXCEPTION"]),
            audit: new Set([
              "o1:COMPLETED:completed:completed",
              "o2:CANCELLED:cancelled:CANCELLED_BY_OPERATOR",
              "o3:DEADLINE_PASSED:deadline_passed:WORKFLOW_RUN_DEADLINE_PASSED",
            ]),
            slow_hook: new Set([
              hookKey(o1.id, "o1", "COMPLETED", "completed"),
              hookKey(o3.id, "o3", "DEADLINE_PASSED", "deadline_passed"),
            ]),
          });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("label", "g1")]: 1,
            [invariants.pairKey("label", "g2")]: 1,
            [invariants.pairKey("dispatch", "g1")]: 1,
            [invariants.pairKey("graph_hook", "g1")]: 2,
            [invariants.pairKey("graph_hook", "g2")]: 2,
            [invariants.pairKey("label_hook", "g1")]: 1,
            [invariants.pairKey("label_hook", "g2")]: 1,
            [invariants.pairKey("charge", "o1")]: 1,
            [invariants.pairKey("charge", "o2")]: 1,
            [invariants.pairKey("charge_hook", "o1")]: 1,
            [invariants.pairKey("charge_hook", "o2")]: 1,
            [invariants.pairKey("audit", "o1")]: 1,
            [invariants.pairKey("audit", "o2")]: 1,
            [invariants.pairKey("slow_hook", "o1")]: 2,
            [invariants.pairKey("charge", "o3")]: 1,
            [invariants.pairKey("charge_hook", "o3")]: 1,
            [invariants.pairKey("pack", "o1")]: 1,
            [invariants.pairKey("pack", "o2")]: 1,
            [invariants.pairKey("pack", "o3")]: 1,
            [invariants.pairKey("pack_hook", "o1")]: 1,
            [invariants.pairKey("pack_hook", "o2")]: 1,
            [invariants.pairKey("pack_hook", "o3")]: 1,
            [invariants.pairKey("late_hook", "g3")]: 1,
            [invariants.pairKey("boom_label", "g3")]: 1,
            [invariants.pairKey("boom_hook", "g3")]: 1,
            [invariants.pairKey("audit", "o3")]: 1,
            [invariants.pairKey("slow_hook", "o3")]: 1,
          });

          const total =
            Object.values(graphHooks).reduce((sum, runs) => sum + runs.length, 0)
            + Object.values(labelHooks).reduce((sum, runs) => sum + runs.length, 0)
            + Object.values(chargeHooks).reduce((sum, runs) => sum + runs.length, 0)
            + Object.values(orderHooks).reduce((sum, runs) => sum + runs.length, 0);

          assert.equal(total, EXPECTED_HOOK_RUNS - 0, `hook runs started: ${String(total)}, expected ${String(EXPECTED_HOOK_RUNS)}`);

          // outcome_everywhere: every hook run and every subject through a fresh app. Every subject task run names
          // its parent and step as its origin.
          const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
            [g1, endG1],
            [g2, endG2],
            [o1, endO1],
            [o2, endO2],
            [
              prog.notifyGraphEnd.ref(hookRunAt(graphHooks["g1"] ?? [], 0, "g1 graph hook") as H.TaskRunId),
              { kind: "COMPLETED", value: { hook: "graph_end" } },
            ],
            [
              prog.notifyGraphEnd.ref(hookRunAt(graphHooks["g2"] ?? [], 0, "g2 graph hook") as H.TaskRunId),
              { kind: "COMPLETED", value: { hook: "graph_end" } },
            ],
            [
              prog.notifyCharge.ref(hookRunAt(chargeHooks["o1"] ?? [], 0, "o1 charge hook") as H.TaskRunId),
              { kind: "COMPLETED", value: { hook: "charge" } },
            ],
            [
              prog.notifyCharge.ref(hookRunAt(chargeHooks["o2"] ?? [], 0, "o2 charge hook") as H.TaskRunId),
              { kind: "COMPLETED", value: { hook: "charge" } },
            ],
            [
              prog.auditTrail.ref(hookRunAt(orderHooks["o1"] ?? [], 0, "o1 order hook") as H.WorkflowRunId),
              { kind: "COMPLETED", value: { orderId: "o1" } },
            ],
            [
              prog.auditTrail.ref(hookRunAt(orderHooks["o2"] ?? [], 0, "o2 order hook") as H.WorkflowRunId),
              { kind: "COMPLETED", value: { orderId: "o2" } },
            ],
            [slow, { kind: "COMPLETED", value: { hook: "slow" } }],
          ];

          for (const [orderId, g] of [["g1", g1], ["g2", g2]] as const) {
            const labelHookRun = prog.notifyLabel.ref(
              hookRunAt(labelHooks[orderId] ?? [], 0, `${orderId} label hook`) as H.TaskRunId,
            );

            const labelHookWaited = await invariants.waitWorkflow(app, labelHookRun, H.Duration.microseconds(0));

            freshReads.push([labelHookRun, labelHookWaited]);
            const labelRead = await app.step(g, "label", prog.labelTask);

            assert.equal(labelRead.kind, "FOUND", `${orderId}: ${JSON.stringify(labelRead)}`);

            if (labelRead.kind === "FOUND") {
              const facts = labelRead.value.facts as H.StepFacts;

              assert.ok("run" in facts && facts.run.kind === "RUN", `${orderId}: ${JSON.stringify(facts)}`);

              if ("run" in facts && facts.run.kind === "RUN") {
                await invariants.checkOrigin(app, prog.labelTask.ref(facts.run.runId as H.TaskRunId), {
                  kind: "SENT_BY_RUN",
                  runId: g.id,
                  step: facts.number,
                });
              }
            }

            const dispatchRead = await app.step(g, "dispatch", prog.dispatchTask);

            assert.equal(dispatchRead.kind, "FOUND", `${orderId}: ${JSON.stringify(dispatchRead)}`);

            if (dispatchRead.kind !== "FOUND") {
              continue;
            }

            const facts = dispatchRead.value.facts as H.StepFacts;

            if (facts.state === "SKIPPED") {
              assert.equal(orderId, "g2", JSON.stringify(facts));
              assert.equal(
                await invariants.stepRunId(app, g, "dispatch", prog.dispatchTask),
                undefined,
                `${orderId}: dispatch made a run`,
              );
            } else {
              assert.ok("run" in facts && facts.run.kind === "RUN", `${orderId}: ${JSON.stringify(facts)}`);

              if ("run" in facts && facts.run.kind === "RUN") {
                await invariants.checkOrigin(app, prog.dispatchTask.ref(facts.run.runId as H.TaskRunId), {
                  kind: "SENT_BY_RUN",
                  runId: g.id,
                  step: facts.number,
                });
              }
            }
          }

          for (const [orderId, o] of [["o1", o1], ["o2", o2]] as const) {
            const chargeRead = await app.step(o, 1, prog.chargeTask);

            assert.equal(chargeRead.kind, "FOUND", `${orderId}: ${JSON.stringify(chargeRead)}`);

            if (chargeRead.kind !== "FOUND") {
              continue;
            }

            const facts = chargeRead.value.facts as H.StepFacts;

            assert.ok("run" in facts && facts.run.kind === "RUN", `${orderId}: ${JSON.stringify(facts)}`);

            if ("run" in facts && facts.run.kind === "RUN") {
              await invariants.checkOrigin(app, prog.chargeTask.ref(facts.run.runId as H.TaskRunId), {
                kind: "SENT_BY_RUN",
                runId: o.id,
                step: facts.number,
              });
            }
          }

          await helpers.checkFreshAppReads(prog.definitions, url, freshReads);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});
