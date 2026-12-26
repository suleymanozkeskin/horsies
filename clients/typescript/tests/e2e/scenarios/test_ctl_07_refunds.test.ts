// Scenario CTL-07: the refund desk. Reruns of a failed task, of a failed graph and of a cancelled durable function, a
// rerun of a rerun, a keyed rerun, the refusals, and the lineage of every rerun.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import { originText } from "./programs/digest.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  program,
  type Program,
} from "./programs/refunds.ts";

const TASK = "T1";
const GRAPH = "G1";
const FLOW = "D1";
const KEY = H.Once("refund-g1", { keep: H.Duration.hours(1) });

interface Sources {
  task?: invariants.AnyTaskRunRef;
  graph?: invariants.AnyGraphRunRef;
  flow?: invariants.AnyDurableRunRef;
}

function reasonKind(reason: unknown): string {
  return (reason as { readonly kind: string }).kind;
}

function outcomeReasonKind(outcome: unknown): string | undefined {
  const value = outcome as { readonly reason?: { readonly kind?: string; readonly code?: string } };

  return value.reason?.kind;
}

function rerunOk<R>(outcome: { readonly kind: string; readonly run?: R }): R {
  // guarantee: E11
  assert.equal(outcome.kind, "RERUN", JSON.stringify(outcome));

  if (outcome.kind !== "RERUN" || outcome.run === undefined) {
    throw new Error(`rerun did not give a run: ${JSON.stringify(outcome)}`);
  }

  return outcome.run;
}

async function runSources(
  app: H.Horsies,
  prog: Program,
  url: string,
  options: { readonly withTask: boolean; readonly withWorkflows: boolean },
): Promise<Sources> {
  const runs: Sources = {};

  if (options.withTask) {
    const sent = await harness.whenRangeOpen(() => app.send(prog.refundTask, { label: TASK }));

    // guarantee: E12
    assert.equal(sent.kind, "SENT", JSON.stringify(sent));

    if (sent.kind !== "SENT") {
      throw new Error(JSON.stringify(sent));
    }

    const task = sent.run;

    runs.task = task;
    // guarantee: T08p
    assert.deepEqual(
      await helpers.waitForEnd(app, task, { bound: harness.STEP_BOUND }),
      { kind: "REFUND_DECLINED", label: TASK },
    );

    return runs;
  }

  if (options.withWorkflows) {
    const graph = await helpersH.startWorkflow(app, prog.refundBatch, { label: GRAPH });
    const flow = await helpersH.startWorkflow(app, prog.refundFlow, { label: FLOW });

    runs.graph = graph;
    runs.flow = flow;
    await helpers.waitBodyKeys(url, "flow", new Set([FLOW]));
    // A rerun of an open run is refused.
    const openRefused = await app.rerun(flow, { reason: "the flow is open" });

    // guarantee: S4
    assert.equal(openRefused.kind, "NOT_RERUN", JSON.stringify(openRefused));

    if (openRefused.kind === "NOT_RERUN") {
      assert.equal(reasonKind(openRefused.reason), "RERUN_REFUSED_SOURCE_NOT_ENDED", JSON.stringify(openRefused));
    }

    const cancelled = await app.cancel(flow, { runningSteps: "STOP_RUNNING_STEPS", reason: "stop" });

    assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
    const graphEnd = await helpers.waitForEnd(app, graph, { bound: harness.STEP_BOUND });
    const flowEnd = await helpers.waitForEnd(app, flow, { bound: harness.STEP_BOUND });

    assert.equal((graphEnd as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(graphEnd));
    assert.equal(outcomeReasonKind(graphEnd), "END_JOIN_NOT_MET", JSON.stringify(graphEnd));
    assert.equal((flowEnd as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(flowEnd));
    assert.equal(outcomeReasonKind(flowEnd), "CANCELLED", JSON.stringify(flowEnd));
    await ledger.openGate(url, `flow:${FLOW}`);
  }

  return runs;
}

async function checkEnded(app: H.Horsies, run: invariants.AnyWorkflowRunRef, end: H.RunEndKind): Promise<void> {
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.equal(state.value.state.kind, "ENDED", JSON.stringify(state));
    assert.equal(state.value.state.end, end, `${run.id.toText()}: ${JSON.stringify(state)}`);
  }
}

async function checkListed(
  app: H.Horsies,
  source: invariants.AnyWorkflowRunRef,
  reruns: ReadonlySet<string>,
): Promise<void> {
  const listed = await app.ops.listRuns(H.RunFilter.rerunsOf(source), { pageSize: 100 });

  assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

  if (listed.kind === "FOUND") {
    const actual = listed.value.items.map((item) => item.runId.toText()).sort();

    assert.deepEqual(
      actual,
      [...reruns].sort(),
      `${source.id.toText()}: ${JSON.stringify(listed.value.items)}`,
    );
  }
}

describe("CTL-07 the refund desk", () => {
  test("ctl_07_reruns_of_a_failed_graph_and_a_cancelled_durable_run", async () => {
    await harness.withScenario("ctl07_reruns", async ({ url, workers }) => {
      const prog = program();

      workers.start("refunds:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const runs = await runSources(app, prog, url, { withTask: false, withWorkflows: true });
        const graphSource = helpersH.must(runs.graph, "missing graph source");
        const flowSource = helpersH.must(runs.flow, "missing flow source");

        // The graph declines twice: a keyed rerun (twice with one key: the second gives the first rerun) fails again,
        // and the rerun of that rerun completes. The flow's rerun completes.
        const graphRerun1 = rerunOk(await app.rerunKeyed(graphSource, { reason: "refund the batch", key: KEY }));
        const again = await app.rerunKeyed(graphSource, { reason: "refund the batch", key: KEY });

        assert.equal(again.kind, "RERUN", JSON.stringify(again));

        if (again.kind === "RERUN") {
          assert.equal(again.alreadyRerun, true, JSON.stringify(again));
          assert.ok(invariants.isSameId(again.run.id, graphRerun1.id), JSON.stringify(again));
        }

        const graphEnd1 = await helpers.waitForEnd(app, graphRerun1, { bound: harness.STEP_BOUND });

        assert.equal((graphEnd1 as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(graphEnd1));
        assert.equal(outcomeReasonKind(graphEnd1), "END_JOIN_NOT_MET", JSON.stringify(graphEnd1));
        const graphRerun2 = rerunOk(await app.rerun(graphRerun1, { reason: "refund once more" }));

        assert.deepEqual(
          await helpers.waitForEnd(app, graphRerun2, { bound: harness.STEP_BOUND }),
          { kind: "COMPLETED", value: { label: GRAPH } },
        );
        const flowRerun = rerunOk(await app.rerun(flowSource, { reason: "refund the flow" }));

        assert.deepEqual(
          await helpers.waitForEnd(app, flowRerun, { bound: harness.STEP_BOUND }),
          { kind: "COMPLETED", value: { stage: "flow", label: FLOW } },
        );

        // A completed run cannot be rerun.
        for (const refused of [
          await app.rerun(graphRerun2, { reason: "already done" }),
          await app.rerun(flowRerun, { reason: "already done" }),
        ]) {
          assert.equal(refused.kind, "NOT_RERUN", JSON.stringify(refused));

          if (refused.kind === "NOT_RERUN") {
            assert.equal(reasonKind(refused.reason), "RERUN_REFUSED_SOURCE_COMPLETED", JSON.stringify(refused));
          }
        }

        // Sources are unchanged; lineage reads RerunOf(source); the lists name the reruns.
        await checkEnded(app, graphSource, "FAILED");
        await checkEnded(app, graphRerun1, "FAILED");
        await checkEnded(app, flowSource, "CANCELLED");
        await invariants.checkOrigin(app, graphRerun1, { kind: "RERUN_OF", source: graphSource.id });
        await invariants.checkOrigin(app, graphRerun2, { kind: "RERUN_OF", source: graphRerun1.id });
        await invariants.checkOrigin(app, flowRerun, { kind: "RERUN_OF", source: flowSource.id });
        await checkListed(app, graphSource, new Set([graphRerun1.id.toText()]));
        await checkListed(app, graphRerun1, new Set([graphRerun2.id.toText()]));
        await checkListed(app, flowSource, new Set([flowRerun.id.toText()]));
        await invariants.checkOrigin(app, graphSource, { kind: "SENT_BY_CALLER" });
        await invariants.checkOrigin(app, flowSource, { kind: "SENT_BY_CALLER" });

        for (const [rerun, source] of [
          [graphRerun1, graphSource],
          [graphRerun2, graphRerun1],
          [flowRerun, flowSource],
        ] as const) {
          const rerunInput = await app.input(rerun);
          const sourceInput = await app.input(source);

          assert.equal(rerunInput.kind, "FOUND", JSON.stringify(rerunInput));
          assert.equal(sourceInput.kind, "FOUND", JSON.stringify(sourceInput));

          if (rerunInput.kind === "FOUND" && sourceInput.kind === "FOUND") {
            assert.deepEqual(rerunInput.value, sourceInput.value, `${rerun.id.toText()}: ${JSON.stringify(rerunInput)}`);
          }
        }

        // outcome_everywhere: every source and rerun on wait, state, end event and a fresh app.
        function isEndJoinNotMet(waited: unknown): boolean {
          const value = waited as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          return value.kind === "NOT_COMPLETED"
            && value.reason?.kind === "END_JOIN_NOT_MET"
            && value.reason.code === "END_JOIN_NOT_MET";
        }

        function isCancelledByOperator(waited: unknown): boolean {
          const value = waited as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          return value.kind === "NOT_COMPLETED"
            && value.reason?.kind === "CANCELLED"
            && value.reason.code === "CANCELLED_BY_OPERATOR";
        }

        await invariants.checkEndReads(app, graphSource, "FAILED", isEndJoinNotMet, { subject: "graph source" });
        await invariants.checkEndReads(app, graphRerun1, "FAILED", isEndJoinNotMet, { subject: "graph rerun 1" });
        await invariants.checkWorkflowEnd(
          app,
          graphRerun2,
          "COMPLETED",
          { kind: "COMPLETED", value: { label: GRAPH } },
        );
        await invariants.checkEndReads(app, flowSource, "CANCELLED", isCancelledByOperator, { subject: "flow source" });
        const flowRerunEnd = await invariants.waitWorkflow(app, flowRerun, H.Duration.microseconds(0));

        await invariants.checkWorkflowEnd(app, flowRerun, "COMPLETED", flowRerunEnd);

        const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
          [graphRerun2, { kind: "COMPLETED", value: { label: GRAPH } }],
          [flowRerun, flowRerunEnd],
        ];

        for (const run of [graphSource, graphRerun1, flowSource] as const) {
          freshReads.push([run, await invariants.waitWorkflow(app, run, H.Duration.microseconds(0))]);
        }

        // history_matches_effects: the task runs of every graph and flow, their attempts and their origins.
        const taskSpecs: readonly (readonly [
          string,
          invariants.AnyWorkflowRunRef,
          string | number,
          { ref(id: never): invariants.AnyTaskRunRef },
          string,
        ])[] = [
          ["graph_source", graphSource, "pay", prog.refundNode, "failed"],
          ["graph_rerun1", graphRerun1, "pay", prog.refundNode, "failed"],
          ["graph_rerun2", graphRerun2, "pay", prog.refundNode, "completed"],
          ["flow_source", flowSource, 1, prog.flowStep, "not_completed"],
          ["flow_rerun", flowRerun, 1, prog.flowStep, "completed"],
        ];

        const attemptOrigins = new Map<string, string>();

        for (const [label, run, nodeId, task, expected] of taskSpecs) {
          const read = await (app.step as unknown as (
            run: invariants.AnyWorkflowRunRef,
            node: string | number,
            definition: unknown,
          ) => Promise<{ readonly kind: string; readonly value?: { readonly facts: H.StepFacts } }>).call(
            app,
            run,
            nodeId,
            task,
          );

          assert.equal(read.kind, "FOUND", `${label}: ${JSON.stringify(read)}`);

          const facts = read.value?.facts;

          assert.ok(facts !== undefined && "run" in facts && facts.run.kind === "RUN", `${label}: ${JSON.stringify(facts)}`);

          if (facts === undefined || !("run" in facts) || facts.run.kind !== "RUN") {
            continue;
          }

          const taskRun = helpers.refOfDefinition(task, facts.run.runId, `${label} task run`);

          const origin = { kind: "SENT_BY_RUN", runId: run.id, step: facts.number } as const;
          attemptOrigins.set(label, originText(origin));
          await invariants.checkOrigin(app, taskRun, origin);
          const attempts = await invariants.attempts(app, taskRun);

          assert.equal(attempts.length, 1, `${label}: ${JSON.stringify(attempts)}`);
          const attempt = attempts[0];

          assert.ok(attempt !== undefined && attempt.kind === "ENDED", `${label}: ${JSON.stringify(attempts)}`);

          if (attempt === undefined || attempt.kind !== "ENDED") {
            continue;
          }

          switch (expected) {
            case "completed":
              assert.equal(attempt.end.kind, "ATTEMPT_COMPLETED", `${label}: ${JSON.stringify(attempt)}`);
              break;
            case "failed":
              assert.equal(attempt.end.kind, "ATTEMPT_FAILED", `${label}: ${JSON.stringify(attempt)}`);

              if (attempt.end.kind === "ATTEMPT_FAILED") {
                assert.equal(attempt.end.error.code, "REFUND_DECLINED", `${label}: ${JSON.stringify(attempt)}`);
              }

              break;
            case "not_completed":
              assert.ok(
                attempt.end.kind === "ATTEMPT_COMPLETED" || attempt.end.kind === "ATTEMPT_CANCELLED",
                `${label}: ${JSON.stringify(attempt)}`,
              );
              break;
          }

          freshReads.push([taskRun, await invariants.waitWorkflow(app, taskRun, H.Duration.microseconds(0))]);
        }

        await helpers.checkFreshAppReads(prog.definitions, url, freshReads);

        // What the bodies saw: the origin of each start (the node's origin is the step of its graph run).
        const effects = await ledger.effects(url);

        const origins = effects
          .filter((effect) => effect.effect === "origin" && effect.key.startsWith(GRAPH))
          .map((effect) => effect.key)
          .sort();

        assert.equal(origins.length, 3, JSON.stringify(origins));

        const expectedOrigins: readonly (readonly [string, string, string])[] = [
          [`${GRAPH}:0:`, attemptOrigins.get("graph_source") ?? "", originText({ kind: "SENT_BY_CALLER" })],
          [
            `${GRAPH}:1:`,
            attemptOrigins.get("graph_rerun1") ?? "",
            originText({ kind: "RERUN_OF", source: graphSource.id }),
          ],
          [
            `${GRAPH}:2:`,
            attemptOrigins.get("graph_rerun2") ?? "",
            originText({ kind: "RERUN_OF", source: graphRerun1.id }),
          ],
        ];

        for (const [prefix, origin, rootOrigin] of expectedOrigins) {
          const matched = origins.filter((key) => key.startsWith(prefix));

          assert.equal(matched.length, 1, `${prefix}: ${JSON.stringify(origins)}`);
          invariants.checkRecordedOrigin(helpersH.must(matched[0], `missing ${prefix}`), {
            origin,
            rootOrigin,
            subject: `graph pay attempt ${prefix}`,
          });
        }

        await invariants.checkEffectsOnce(url, {
          refund: new Set([GRAPH]),
          flow: new Set([FLOW]),
          origin: new Set(effects.filter((effect) => effect.effect === "origin").map((effect) => effect.key)),
        });
        assert.deepEqual(await ledger.repeats(url), []);
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("pay", GRAPH)]: 3,
          [invariants.pairKey("flow", FLOW)]: 2,
        });
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);

  test("ctl_07_bug_a_rerun_of_a_failed_task_is_claimed_and_runs", async () => {
    await harness.withScenario("ctl07_task_rerun", async ({ url, workers }) => {
      const prog = program();

      workers.start("refunds:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const runs = await runSources(app, prog, url, { withTask: true, withWorkflows: false });
        const taskSource = helpersH.must(runs.task, "missing task source");
        const rerun1 = rerunOk(await app.rerun(taskSource, { reason: "refund again" }));

        assert.deepEqual(
          await helpers.waitForEnd(app, rerun1, { bound: harness.STEP_BOUND }),
          { kind: "REFUND_DECLINED", label: TASK },
        );
        const rerun2 = rerunOk(await app.rerun(rerun1, { reason: "refund once more" }));

        assert.deepEqual(
          await helpers.waitForEnd(app, rerun2, { bound: harness.STEP_BOUND }),
          { kind: "COMPLETED", value: { label: TASK } },
        );
        await invariants.checkOrigin(app, rerun2, { kind: "RERUN_OF", source: rerun1.id });
      });
    });
  }, 180_000);
});
