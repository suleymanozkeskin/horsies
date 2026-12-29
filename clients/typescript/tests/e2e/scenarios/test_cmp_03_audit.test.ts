// Scenario CMP-03 (composition): a graph whose child graphs and child durable functions end every way, read through
// every surface.
// A durable body here returns the NOT_COMPLETED outcome of a step: the run ends FAILED with FAILED_OUTCOME_RETURNED
// (regression test of the returned failed outcome: test_ts_bug_returned_failed_outcome.test.ts).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Duration } from "../../../perennial/src/index.ts";
import type * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { MODES } from "./programs/common.ts";
import {
  AUDIT_ID,
  DURABLE_CHILDREN,
  GRAPH_CHILDREN,
  program,
  type Program,
} from "./programs/audit.ts";

const END_BOUND = harness.STEP_BOUND;
/** From the operator commands to the end of the audit: the deadline of the late children (3 s) and the tally node. */

// The specification of CMP-03: how each child ends (end kind, text of the end), written out from the scenario.
const SPEC: Record<string, readonly [H.RunEndKind, string]> = {
  g_ok: ["COMPLETED", "COMPLETED"],
  g_join: ["FAILED", "FAILED EndJoinNotMet"],
  g_failed: ["FAILED", "FAILED FAILED_BY_OPERATOR"],
  g_cancel: ["CANCELLED", "CANCELLED CANCELLED_BY_OPERATOR"],
  g_late: ["DEADLINE_PASSED", "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED"],
  d_failed: ["FAILED", "FAILED FAILED_OUTCOME_RETURNED"],
  d_cancel: ["CANCELLED", "CANCELLED CANCELLED_BY_OPERATOR"],
  d_late: ["DEADLINE_PASSED", "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED"],
};

const CHILD_NAMES = [...GRAPH_CHILDREN, ...DURABLE_CHILDREN] as const;

const SPEC_TALLY = {
  auditId: AUDIT_ID,
  ends: CHILD_NAMES.map((name) => [name, SPEC[name]?.[1] ?? ""]),
};

function definitionOf(prog: Program, child: string): unknown {
  return ({
    g_ok: prog.okGraph,
    g_join: prog.joinGraph,
    g_failed: prog.holdGraph,
    g_cancel: prog.holdGraph,
    g_late: prog.napGraph,
    d_failed: prog.failDurable,
    d_cancel: prog.holdDurable,
    d_late: prog.holdDurable,
  } as Record<string, unknown>)[child];
}

function endText(outcome: unknown): string {
  const value = outcome as { readonly kind: string; readonly reason?: { readonly kind: string; readonly code?: string }; readonly [key: string]: unknown };

  if (value.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (value.kind === "NOT_COMPLETED") {
    const reason = value.reason;

    if (reason === undefined) {
      // guarantee: W2
      assert.fail(`NOT_COMPLETED without a reason: ${JSON.stringify(outcome)}`);
    }

    if (reason.kind === "END_JOIN_NOT_MET") {
      return "FAILED EndJoinNotMet";
    }

    if (reason.kind === "BUILT_IN_FAILURE") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "FAILED_OUTCOME_RETURNED") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "CANCELLED") {
      return `CANCELLED ${String(reason.code)}`;
    }

    if (reason.kind === "DEADLINE_PASSED") {
      return `DEADLINE_PASSED ${String(reason.code)}`;
    }
  }

  // guarantee: G3
  assert.fail(`an outcome that no child of the audit has: ${JSON.stringify(outcome)}`);
}

function reasonClassName(kind: string): string {
  switch (kind) {
    case "BUILT_IN_FAILURE":
      return "BuiltInFailure";
    case "FAILED_OUTCOME_RETURNED":
      return "FailedOutcomeReturned";
    case "CANCELLED":
      return "Cancelled";
    case "DEADLINE_PASSED":
      return "DeadlinePassed";
    case "END_JOIN_NOT_MET":
      return "EndJoinNotMet";
    case "NODE_SKIPPED":
      return "NodeSkipped";
    case "CHILD_STEP_KEPT_RUNNING":
      return "ChildStepKeptRunning";
    default:
      // guarantee: G06p
      assert.fail(`an outcome that no child of the audit has: ${kind}`);
  }
}

function outcomeSignature(outcome: unknown): string {
  const value = outcome as {
    readonly kind: string;
    readonly reason?: { readonly kind: string; readonly code?: string };
  };

  if (value.kind === "COMPLETED") {
    return "Completed";
  }

  if (value.kind === "NOT_COMPLETED") {
    const reason = value.reason;

    if (reason === undefined) {
      // guarantee: G07p
      assert.fail(`NOT_COMPLETED without a reason: ${JSON.stringify(outcome)}`);
    }

    return `NotCompleted(${reasonClassName(reason.kind)}, ${String(reason.code)})`;
  }

  // guarantee: R48p
  assert.fail(`an outcome that no child of the audit has: ${JSON.stringify(outcome)}`);
}

function endEventCause(outcome: unknown): unknown {
  const value = outcome as {
    readonly kind: string;
    readonly reason?: { readonly kind: string; readonly code?: string };
  };

  if (value.kind === "COMPLETED") {
    return undefined;
  }

  if (value.kind === "NOT_COMPLETED") {
    const reason = value.reason;

    if (reason === undefined) {
      // guarantee: R52p
      assert.fail(`NOT_COMPLETED without a reason: ${JSON.stringify(outcome)}`);
    }

    if (reason.kind === "END_JOIN_NOT_MET") {
      return "END_JOIN_NOT_MET";
    }

    return reason.code;
  }

  // guarantee: B25
  assert.fail(`an outcome that no child of the audit has: ${JSON.stringify(outcome)}`);
}

async function readStep(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  node: string | number,
  definition: unknown,
): Promise<unknown> {
  const step = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    node: string | number,
    definition: unknown,
  ) => Promise<unknown>;

  return await step.call(app, run, node, definition);
}

function foundStep(read: unknown, subject: string): H.StepState<unknown, unknown, any> {
  const value = read as { readonly kind: string; readonly value?: H.StepState<unknown, unknown, any> };

  // guarantee: E8
  assert.equal(value.kind, "FOUND", `${subject}: ${JSON.stringify(read)}`);

  if (value.value === undefined) {
    // guarantee: W9
    assert.fail(`${subject}: no value`);
  }

  return value.value;
}

function childOf(
  children: ReadonlyMap<string, invariants.AnyWorkflowRunRef>,
  name: string,
): invariants.AnyWorkflowRunRef {
  const child = children.get(name);

  // guarantee: W12
  assert.ok(child !== undefined, `missing ${name}`);

  if (child === undefined) {
    throw new Error(`missing ${name}`);
  }

  return child;
}

function endedTaskStep(
  read: unknown,
  task: { ref(id: never): invariants.AnyTaskRunRef },
  subject: string,
): { readonly run: invariants.AnyTaskRunRef; readonly number: number } {
  const state = foundStep(read, subject);
  const facts = state.facts;

  assert.equal(facts.state, "ENDED", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.state !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  assert.equal(facts.run.kind, "RUN", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.run.kind !== "RUN") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  return { run: task.ref(facts.run.runId as never), number: facts.number };
}

describe("CMP-03 audit graph reads every end of child graphs and child durables", () => {
  for (const mode of MODES) {
    test(`cmp_03_audit_graph_reads_every_end_of_child_graphs_and_child_durables [${mode}]`, async () => {
      await harness.withScenario("cmp03_audit", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`audit:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.auditSuppliers, { auditId: AUDIT_ID }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;
          const children = new Map<string, invariants.AnyWorkflowRunRef>();

          for (const name of CHILD_NAMES) {
            const definition = definitionOf(prog, name);
            const readRun = definition as { ref(id: never): invariants.AnyWorkflowRunRef };

            const made = await harness.waitUntil(
              async () => await invariants.stepRunId(app, root, name, definition),
              { bound: harness.STEP_BOUND, what: `the run of node ${name}` },
            );

            children.set(name, readRun.ref(made as never));
          }

          // The three children that hold for a signal are waiting in it before the operator acts.
          for (const name of ["g_failed", "g_cancel"]) {
            const child = children.get(name);

            assert.ok(child !== undefined, `missing ${name}`);
            await helpers.waitForOpenStep(app, child, "SIGNAL_WAIT", { what: `${name} waiting for its signal` });
          }

          const dCancel = children.get("d_cancel");

          assert.ok(dCancel !== undefined, "missing d_cancel");
          await helpers.waitForOpenStep(app, dCancel, "WAIT_FOR_FIRST", { what: "d_cancel waiting for its signal" });

          const gFailed = children.get("g_failed");

          assert.ok(gFailed !== undefined, "missing g_failed");
          const failed = await app.fail(gFailed, { runningSteps: "STOP_RUNNING_STEPS", reason: "audit: fail g_failed" });

          assert.equal(failed.kind, "APPLIED", JSON.stringify(failed));

          for (const name of ["g_cancel", "d_cancel"]) {
            const child = children.get(name);

            assert.ok(child !== undefined, `missing ${name}`);

            const cancelled = await (app.cancel as unknown as (
              run: invariants.AnyWorkflowRunRef,
              options: { readonly runningSteps: H.RunningSteps; readonly reason: string },
            ) => Promise<{ readonly kind: string }>).call(app, child, {
              runningSteps: "STOP_RUNNING_STEPS",
              reason: `audit: cancel ${name}`,
            });

            assert.equal(cancelled.kind, "APPLIED", `${name}: ${JSON.stringify(cancelled)}`);
          }

          const end = await helpers.waitForEnd(app, root, { bound: END_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: SPEC_TALLY });

          // A second cancel of a child that ended: RunAlreadyEnded, and it writes no event.
          const gOk = children.get("g_ok");

          assert.ok(gOk !== undefined, "missing g_ok");
          const eventsBefore = (await invariants.history(app, gOk)).length;

          const again = await (app.cancel as unknown as (
            run: invariants.AnyWorkflowRunRef,
            options: { readonly runningSteps: H.RunningSteps; readonly reason: string },
          ) => Promise<{ readonly kind: string; readonly reason?: { readonly kind: string } }>).call(app, gOk, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "audit: cancel g_ok again",
          });

          assert.equal(again.kind, "NOT_APPLIED", JSON.stringify(again));
          assert.equal(again.reason?.kind, "RUN_ALREADY_ENDED", JSON.stringify(again));
          assert.equal((await invariants.history(app, gOk)).length, eventsBefore);

          // outcome_everywhere: for each child, its wait, its state, its end event, the node outcome in the parent and
          // the entry that tally received all read the spec.
          const childOutcomes: [invariants.AnyWorkflowRunRef, unknown][] = [];

          for (const name of CHILD_NAMES) {
            const child = children.get(name);
            const spec = SPEC[name];

            assert.ok(child !== undefined && spec !== undefined, `missing ${name}`);
            const [kind, text] = spec;
            const waited = await invariants.waitWorkflow(app, child, Duration.microseconds(0));

            assert.equal(endText(waited), text, `${name}: wait read ${JSON.stringify(waited)}`);

            const state = await app.state(child);

            assert.equal(state.kind, "FOUND", `${name}: ${JSON.stringify(state)}`);

            if (state.kind === "FOUND") {
              assert.ok(
                state.value.state.kind === "ENDED" && state.value.state.end === kind,
                `${name}: ${JSON.stringify(state)}`,
              );
            }

            const event = await invariants.endEvent(app, child);

            assert.equal(event.ended.end, kind, `${name}: end event ${JSON.stringify(event)}`);
            const eventCause = (event.ended as { readonly cause?: unknown }).cause;

            assert.equal(
              eventCause,
              endEventCause(waited),
              `${name}: end event cause ${JSON.stringify(eventCause)}, wait ${JSON.stringify(waited)}`,
            );

            const node = foundStep(await readStep(app, root, name, definitionOf(prog, name)), `${name} node`);

            assert.equal(endText(node.outcome), text, `${name}: node outcome ${JSON.stringify(node.outcome)}`);
            assert.equal(
              outcomeSignature(node.outcome),
              outcomeSignature(waited),
              `${name}: node outcome ${JSON.stringify(node.outcome)}, wait ${JSON.stringify(waited)}`,
            );
            assert.ok(
              node.facts.state === "ENDED" && node.facts.end === kind,
              `${name}: ${JSON.stringify(node.facts)}`,
            );
            childOutcomes.push([child, waited]);
          }

          const joinNode = foundStep(await readStep(app, root, "g_join", prog.joinGraph), "g_join node");
          const joinEnd = joinNode.outcome as { readonly kind: string; readonly reason?: { readonly kind: string; readonly notCompleted?: readonly string[]; readonly total?: number } };

          assert.equal(joinEnd.kind, "NOT_COMPLETED", JSON.stringify(joinEnd));
          assert.equal(joinEnd.reason?.kind, "END_JOIN_NOT_MET", JSON.stringify(joinEnd));
          assert.deepEqual(joinEnd.reason?.notCompleted, ["seal"]);
          assert.equal(joinEnd.reason?.total, 1);

          await helpers.checkFreshAppReads(prog.definitions, url, [[root, end], ...childOutcomes]);
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          // effects_once: tally ran once; no other body wrote an effect.
          await invariants.checkEffectsOnce(url, { tally: new Set([AUDIT_ID]) });
          await invariants.checkBodyStarts(url, { [invariants.pairKey("tally", AUDIT_ID)]: 1 });

          // history_matches_effects: each task run of a child names its one attempt and its end; a skipped task node
          // made no run. The ok and bad nodes of the child graphs, the raising step of d_failed and tally.
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
          const taskEnds = new Map<string, H.RunEndKind>();
          const taskOrigins = new Map<string, H.Origin>();

          const recordEndedTask = async (
            name: string,
            graph: invariants.AnyWorkflowRunRef,
            nodeId: number | string,
            task: { ref(id: never): invariants.AnyTaskRunRef },
            end: H.RunEndKind,
          ): Promise<void> => {
            const made = endedTaskStep(
              await readStep(app, graph, nodeId, task),
              task,
              `${name} ${String(nodeId)}`,
            );

            taskRuns.set(name, made.run);
            taskEnds.set(name, end);
            taskOrigins.set(name, { kind: "SENT_BY_RUN", runId: graph.id, step: made.number });
          };

          await recordEndedTask("g_ok", childOf(children, "g_ok"), "work", prog.okWork, "COMPLETED");
          await recordEndedTask("g_join", childOf(children, "g_join"), "bad", prog.badWork, "FAILED");
          await recordEndedTask("d_failed", childOf(children, "d_failed"), 1, prog.explode, "FAILED");
          await recordEndedTask("tally", root, "tally", prog.tallyTask, "COMPLETED");

          const taskExpected: Readonly<Record<string, readonly [number, string | null]>> = {
            g_ok: [1, null],
            g_join: [1, "BAD_WORK"],
            d_failed: [1, "UNHANDLED_EXCEPTION"],
            tally: [1, null],
          };

          for (const [name, run] of taskRuns) {
            const expected = taskExpected[name];

            assert.ok(expected !== undefined, `no expected attempts for ${name}`);

            if (expected === undefined) {
              throw new Error(`no expected attempts for ${name}`);
            }

            const attempts = await invariants.attempts(app, run);
            const [expectedCount, expectedCode] = expected;

            assert.equal(attempts.length, expectedCount, `${name}: ${JSON.stringify(attempts)}`);
            const attempt = attempts[0];

            assert.ok(attempt !== undefined && attempt.kind === "ENDED", `${name}: ${JSON.stringify(attempts)}`);

            if (attempt === undefined || attempt.kind !== "ENDED") {
              throw new Error(`${name}: ${JSON.stringify(attempts)}`);
            }

            if (expectedCode === null) {
              // guarantee: E5
              assert.equal(attempt.end.kind, "ATTEMPT_COMPLETED", `${name}: ${JSON.stringify(attempt)}`);
            } else if (expectedCode === "BAD_WORK") {
              // guarantee: E5
              assert.equal(attempt.end.kind, "ATTEMPT_FAILED", `${name}: ${JSON.stringify(attempt)}`);

              if (attempt.end.kind === "ATTEMPT_FAILED") {
                assert.equal(attempt.end.error.code, "BAD_WORK", `${name}: ${JSON.stringify(attempt)}`);
              }
            } else {
              assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${name}: ${JSON.stringify(attempt)}`);

              if (attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
                // guarantee: E5
                assert.equal(attempt.end.code, "UNHANDLED_EXCEPTION", `${name}: ${JSON.stringify(attempt)}`);
              }
            }

            const state = await app.state(run);
            const expectedEnd = taskEnds.get(name);

            assert.ok(expectedEnd !== undefined, `missing end of ${name}`);
            assert.equal(state.kind, "FOUND", `${name}: ${JSON.stringify(state)}`);
            assert.ok(
              state.kind === "FOUND"
                && state.value.state.kind === "ENDED"
                && state.value.state.end === expectedEnd,
              `${name}: ${JSON.stringify(state)}`,
            );
            const origin = taskOrigins.get(name);

            assert.ok(origin !== undefined, `missing origin of ${name}`);

            if (origin === undefined) {
              throw new Error(`missing origin of ${name}`);
            }

            await invariants.checkOrigin(app, run, origin);
          }

          for (const name of ["g_failed", "g_cancel", "g_late"]) {
            const graph = childOf(children, name);

            const skippedFinish = foundStep(
              await readStep(app, graph, "finish", prog.okWork),
              `${name} finish`,
            );

            assert.equal(skippedFinish.facts.state, "SKIPPED", `${name}: ${JSON.stringify(skippedFinish.facts)}`);
            assert.equal(
              await invariants.stepRunId(app, graph, "finish", prog.okWork),
              undefined,
              `${name}: a skipped finish made a run`,
            );
          }

          // lineage and no_stuck_run: every child names its node as its origin.
          for (const [index, name] of CHILD_NAMES.entries()) {
            const child = children.get(name);

            assert.ok(child !== undefined, `missing ${name}`);
            const node = foundStep(await readStep(app, root, name, definitionOf(prog, name)), `${name} node`);

            assert.equal(node.facts.number, index + 1, `${name}: step number ${String(node.facts.number)}, declared ${String(index + 1)}th`);
            await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", runId: root.id, step: index + 1 });
          }

          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

          for (const name of CHILD_NAMES) {
            const child = children.get(name);

            assert.ok(child !== undefined, `missing ${name}`);
            assert.equal(await helpers.openStepOfKind(app, child, "SIGNAL_WAIT"), false);
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
