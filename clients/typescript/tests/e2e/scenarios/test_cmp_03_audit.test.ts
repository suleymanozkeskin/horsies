// Scenario CMP-03 (composition): a graph whose child graphs and child durable functions end every way, read through
// every surface.
// TypeScript product finding: child d_failed returns the NOT_COMPLETED outcome of its step from the durable body;
// the TypeScript client encodes that as RAISED (HorsiesFailedOutcome), so the engine quarantines the run with
// WORKFLOW_CODE_RAISED instead of ending FAILED with FAILED_OUTCOME_RETURNED. Smallest reproduction:
// test_ts_bug_returned_failed_outcome.test.ts. The scenario test stays faithful (test.failing) until the client fixes it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Duration } from "../../../horsies/src/index.ts";
import type * as H from "../../../horsies/src/index.ts";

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
      assert.fail(`NOT_COMPLETED without a reason: ${JSON.stringify(outcome)}`);
    }

    if (reason.kind === "END_JOIN_NOT_MET") {
      return "FAILED EndJoinNotMet";
    }

    if (reason.kind === "SYSTEM_FAILURE") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "CANCELLED") {
      return `CANCELLED ${String(reason.code)}`;
    }

    if (reason.kind === "DEADLINE_PASSED") {
      return `DEADLINE_PASSED ${String(reason.code)}`;
    }
  }

  assert.fail(`an outcome that no child of the audit has: ${JSON.stringify(outcome)}`);
}

async function readStep(app: H.Horsies, run: invariants.AnyWorkflowRunRef, node: string, definition: unknown): Promise<unknown> {
  const step = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    node: string,
    definition: unknown,
  ) => Promise<unknown>;

  return await step.call(app, run, node, definition);
}

function foundStep(read: unknown, subject: string): H.StepState<unknown, unknown, any> {
  const value = read as { readonly kind: string; readonly value?: H.StepState<unknown, unknown, any> };

  assert.equal(value.kind, "FOUND", `${subject}: ${JSON.stringify(read)}`);

  if (value.value === undefined) {
    assert.fail(`${subject}: no value`);
  }

  return value.value;
}

describe("CMP-03 audit graph reads every end of child graphs and child durables", () => {
  for (const mode of MODES) {
    test.failing(`cmp_03_audit_graph_reads_every_end_of_child_graphs_and_child_durables [${mode}]`, async () => {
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

            const node = foundStep(await readStep(app, root, name, definitionOf(prog, name)), `${name} node`);

            assert.equal(endText(node.outcome), text, `${name}: node outcome ${JSON.stringify(node.outcome)}`);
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

          // lineage and no_stuck_run: every child names its node as its origin.
          for (const [index, name] of CHILD_NAMES.entries()) {
            const child = children.get(name);

            assert.ok(child !== undefined, `missing ${name}`);
            const node = foundStep(await readStep(app, root, name, definitionOf(prog, name)), `${name} node`);

            assert.equal(node.facts.number, index + 1, `${name}: step number ${String(node.facts.number)}, declared ${String(index + 1)}th`);
            await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", run: root.id, step: index + 1 });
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
