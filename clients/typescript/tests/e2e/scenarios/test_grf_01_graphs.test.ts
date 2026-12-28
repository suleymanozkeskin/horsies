// Scenario GRF-01 (graphs): invoice graphs run every shape and every node reads back its specified outcome.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { microsOf } from "./time.ts";
import * as ledger from "./ledger.ts";
import { MODES, RETRY_DELAY } from "./programs/common.ts";
import {
  AFTER_GATE,
  NODE_VALUE,
  PUBLISH_GATE,
  PUBLISHED_VALUE,
  program as publishNodeProgram,
  type NodeIn,
} from "./programs/publish_node.ts";
import {
  INVOICE_GATE,
  RATE_ATTEMPTS,
  RATE_BUSY,
  keyOf,
  program,
  type InvoiceIn,
  type Program,
  type ReviewReport,
} from "./programs/invoices.ts";

const STEP_BOUND = H.Duration.seconds(60);
const OPEN_PROBE = H.Duration.milliseconds(100);
/** The wait on a graph that is held open at its gate (the catalog entry: a wait of 0.1 s reads StillOpen). */

// The specification of the completed nodes of invoice_dag: node -> (base, parents). A node returns its base plus
// the values of its parents; `fetch` has the literal parent 0.
const VALUE_SPEC: Readonly<Record<string, readonly [number, readonly string[]]>> = {
  fetch: [1, []],
  validate: [10, ["fetch"]],
  enrich: [100, ["validate"]],
  line_a: [1000, ["enrich"]],
  line_b: [2000, ["enrich"]],
  line_c: [3000, ["enrich"]],
  line_d: [4000, ["enrich"]],
  left: [5, ["line_a"]],
  right: [6, ["line_a"]],
  merge: [7, ["left", "right"]],
  l1_x: [20, ["line_b"]],
  l1_y: [30, ["line_c"]],
  l2: [40, ["l1_x", "l1_y"]],
  l3: [50, ["l2", "merge"]],
};

const FAILED_NODES = ["bad_tax", "rate_lookup"] as const;
const SKIPPED_NODES = ["post_tax", "ledger_tax"] as const;

const ALL_DAG_NODES: readonly string[] = [
  ...Object.keys(VALUE_SPEC),
  ...FAILED_NODES,
  ...SKIPPED_NODES,
  "review",
];

const DAG = "i1";
const SOLO = "s1";
const CHAIN = "f1";

function expectedValue(node: string): number {
  const spec = helpersH.must(VALUE_SPEC[node], `missing spec of node ${node}`);
  const [base, parents] = spec;

  return base + parents.reduce((sum, parent) => sum + expectedValue(parent), 0);
}

const EXPECTED_REVIEW: ReviewReport = {
  invoiceId: DAG,
  mergeValue: 7 + (5 + 1000 + 111) + (6 + 1000 + 111),
  mergeCompleted: true,
  failed: ["UNHANDLED_EXCEPTION", RATE_BUSY],
  taxChain: "NODE_SKIPPED",
};

function definitionOf(prog: Program, node: string): any {
  if (node === "merge" || node === "l3") {
    return prog.pairStep;
  }

  if (node === "l2") {
    return prog.manyStep;
  }

  if (node === "bad_tax") {
    return prog.taxRaiser;
  }

  if (node === "rate_lookup") {
    return prog.rateLookup;
  }

  if (node === "review") {
    return prog.reviewTask;
  }

  return prog.chainStep;
}

function outcomeKind(outcome: unknown): string | undefined {
  return (outcome as { readonly kind?: string }).kind;
}

function outcomeReasonKind(outcome: unknown): string | undefined {
  return (outcome as { readonly reason?: { readonly kind?: string } }).reason?.kind;
}

function outcomeReasonCode(outcome: unknown): string | undefined {
  return (outcome as { readonly reason?: { readonly code?: string } }).reason?.code;
}

function isSystemFailure(outcome: unknown, code: H.BuiltInCode): boolean {
  return outcomeKind(outcome) === "NOT_COMPLETED" && outcomeReasonKind(outcome) === "BUILT_IN_FAILURE" && outcomeReasonCode(outcome) === code;
}

function isSkipped(outcome: unknown): boolean {
  return outcomeKind(outcome) === "NOT_COMPLETED" && outcomeReasonKind(outcome) === "NODE_SKIPPED";
}

function isEndJoinNotMet(outcome: unknown): boolean {
  return outcomeKind(outcome) === "NOT_COMPLETED" && outcomeReasonKind(outcome) === "END_JOIN_NOT_MET";
}

async function readNode(app: H.Perennial, run: H.GraphRunRef<InvoiceIn, unknown>, node: string, definition: any): Promise<any> {
  const found = await (app.step as any)(run, node, definition) as { readonly kind: string; readonly value?: any };

  // guarantee: G1
  assert.equal(found.kind, "FOUND", `node ${node}: ${JSON.stringify(found)}`);

  if (found.kind !== "FOUND" || found.value === undefined) {
    throw new Error(`node ${node}: ${JSON.stringify(found)}`);
  }

  return found.value;
}

function isOpenStep(step: H.StepFacts): boolean {
  return step.state === "PENDING" || step.state === "READY" || step.state === "STARTED";
}

async function checkOpenGraph(
  app: H.Perennial,
  prog: Program,
  run: H.GraphRunRef<InvoiceIn, ReviewReport>,
  scenarioUrl: string,
): Promise<void> {
  // While `fetch` stands at its gate: the graph reads open, only `fetch` has started, and every other node is
  // pending without a run (a join does not begin before its parents ended).
  const waited = await invariants.waitWorkflow(app, run, OPEN_PROBE);

  // guarantee: G2
  assert.equal(waited.kind, "STILL_OPEN", `a wait on an open graph read ${JSON.stringify(waited)}`);
  // guarantee: G3
  assert.equal(waited.state, "ACTIVE", JSON.stringify(waited));
  const state = await app.state(run);

  // guarantee: G4
  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    // guarantee: G11
    assert.equal(state.value.state.kind, "OPEN", JSON.stringify(state));

    if (state.value.state.kind === "OPEN") {
      // guarantee: E7
      assert.equal(state.value.state.code, String(waited.state), JSON.stringify(state));
    }
  }

  const steps = await invariants.steps(app, run);

  // guarantee: G17
  assert.deepEqual(
    steps.map((step) => step.node ?? "").sort(),
    [...ALL_DAG_NODES].sort(),
    JSON.stringify(steps.map((step) => step.node)),
  );

  for (const step of steps) {
    assert.ok(isOpenStep(step), `node ${step.node ?? ""} is not open while fetch holds the graph: ${JSON.stringify(step)}`);

    if (step.node === "fetch") {
      assert.equal(step.state, "STARTED", JSON.stringify(step));
    } else {
      const openStep = step as H.StepOpen;

      assert.equal(
        openStep.run.kind,
        "NOT_MADE_YET",
        `node ${step.node ?? ""} has a run before its parents ended: ${JSON.stringify(step)}`,
      );
    }
  }

  const started = new Set(
    (await ledger.bodyStarts(scenarioUrl, "node"))
      .filter((start) => start.key.startsWith(`${DAG}:`))
      .map((start) => start.key),
  );

  assert.deepEqual([...started], [keyOf(DAG, "fetch")], `bodies started while fetch holds the graph: ${JSON.stringify([...started])}`);

  const pending = await app.step(run, "merge", prog.pairStep);

  assert.equal(pending.kind, "FOUND", JSON.stringify(pending));

  if (pending.kind === "FOUND") {
    assert.ok(isOpenStep(pending.value.facts), JSON.stringify(pending));
    // StepState.outcome is absent while the step is open (SubjectNotEnded in the Python client).
    assert.equal(pending.value.outcome, undefined, JSON.stringify(pending));
  }
}

function stepView(step: H.StepFacts): unknown {
  const base = {
    number: step.number,
    node: step.node,
    kind: step.kind,
    state: step.state,
    recordedAt: step.recordedAt.toDate().toISOString(),
    text: step.text,
  };

  if (step.state === "SKIPPED") {
    return base;
  }

  if (step.state === "KEPT_RUNNING") {
    return { ...base, child: step.child.toText(), parentEndedAt: step.parentEndedAt.toDate().toISOString() };
  }

  const run = step.run.kind === "RUN"
    ? { kind: "RUN", run: step.run.runId.toText() }
    : { kind: step.run.kind };

  if (step.state === "ENDED") {
    return { ...base, run, end: step.end };
  }

  return { ...base, run };
}

async function checkDagNodes(
  app: H.Perennial,
  prog: Program,
  run: H.GraphRunRef<InvoiceIn, ReviewReport>,
): Promise<Map<string, invariants.AnyTaskRunRef>> {
  // Every node of invoice_dag reads its specified outcome through `app.step` and `app.steps`; gives each step's
  // task run ref (None for a node that made no run).
  const runs = new Map<string, invariants.AnyTaskRunRef>();
  const listed = new Map<string, H.StepFacts>();

  for (const step of await invariants.steps(app, run)) {
    listed.set(helpersH.must(step.node, `step ${String(step.number)} has no node`), step);
  }

  assert.deepEqual([...listed.keys()].sort(), [...ALL_DAG_NODES].sort(), JSON.stringify([...listed.keys()]));

  for (const node of ALL_DAG_NODES) {
    const state = await readNode(app, run, node, definitionOf(prog, node));
    const facts = state.facts as H.StepFacts;

    assert.equal(facts.node, node, JSON.stringify(facts));
    assert.equal(facts.kind, "TASK", JSON.stringify(facts));
    assert.deepEqual(
      stepView(facts),
      stepView(helpersH.must(listed.get(node), `missing listed step ${node}`)),
      `node ${node}: app.step and app.steps disagree`,
    );

    if (Object.hasOwn(VALUE_SPEC, node)) {
      assert.deepEqual(state.outcome, { kind: "COMPLETED", value: expectedValue(node) }, `node ${node}: ${JSON.stringify(state.outcome)}`);
      assert.equal(facts.state, "ENDED", JSON.stringify(facts));

      if (facts.state === "ENDED") {
        assert.equal(facts.end, "COMPLETED", JSON.stringify(facts));
      }
    } else if (node === "review") {
      assert.deepEqual(state.outcome, { kind: "COMPLETED", value: EXPECTED_REVIEW }, JSON.stringify(state.outcome));
      assert.equal(facts.state, "ENDED", JSON.stringify(facts));

      if (facts.state === "ENDED") {
        assert.equal(facts.end, "COMPLETED", JSON.stringify(facts));
      }
    } else if (node === "bad_tax") {
      assert.ok(isSystemFailure(state.outcome, "UNHANDLED_EXCEPTION"), JSON.stringify(state.outcome));
      assert.equal(facts.state, "ENDED", JSON.stringify(facts));

      if (facts.state === "ENDED") {
        assert.equal(facts.end, "FAILED", JSON.stringify(facts));
      }
    } else if (node === "rate_lookup") {
      assert.deepEqual(state.outcome, { kind: "RATE_BUSY", invoiceId: DAG }, JSON.stringify(state.outcome));
      assert.equal(facts.state, "ENDED", JSON.stringify(facts));

      if (facts.state === "ENDED") {
        assert.equal(facts.end, "FAILED", JSON.stringify(facts));
      }
    } else {
      assert.ok(isSkipped(state.outcome), `node ${node}: ${JSON.stringify(state.outcome)}`);
      assert.equal(facts.state, "SKIPPED", `node ${node} is not skipped: ${JSON.stringify(facts)}`);
    }

    if (facts.state === "ENDED") {
      assert.equal(facts.run.kind, "RUN", JSON.stringify(facts));

      if (facts.run.kind === "RUN") {
        runs.set(node, definitionOf(prog, node).ref(facts.run.runId));
      }
    }
  }

  return runs;
}

async function checkJoinOrder(app: H.Perennial, starts: Map<string, number[]>, applied: Map<string, number>, run: invariants.AnyWorkflowRunRef): Promise<void> {
  // A node began only after every parent that it waits for ended: after the parent step's end time, and after the
  // effect of a completed parent; for the review, after the step ends of the failed parents too; rate_lookup started
  // three times, one retry delay apart.
  const endedSteps = new Map<string, number>();

  for (const step of await invariants.steps(app, run)) {
    if (step.state === "ENDED" && step.node !== undefined) {
      endedSteps.set(step.node, microsOf(step.recordedAt));
    }
  }

  for (const [node, spec] of Object.entries(VALUE_SPEC)) {
    const [, parents] = spec;
    const firstStart = helpersH.must(starts.get(keyOf(DAG, node))?.[0], `no start of ${node}`);

    for (const parent of parents) {
      const parentDone = helpersH.must(applied.get(keyOf(DAG, parent)), `no effect of ${parent}`);

      assert.ok(
        firstStart >= parentDone,
        `${node} began before its parent ${parent} completed`,
      );
      const parentStepEnd = helpersH.must(endedSteps.get(parent), `no end time of step ${parent}`);

      assert.ok(
        firstStart >= parentStepEnd,
        `${node} began before its parent ${parent} step ended`,
      );
    }
  }

  const reviewStart = helpersH.must(starts.get(keyOf(DAG, "review"))?.[0], "no start of review");
  const mergeDone = helpersH.must(applied.get(keyOf(DAG, "merge")), "no effect of merge");

  assert.ok(reviewStart >= mergeDone, "review began before merge completed");
  const mergeStepEnd = helpersH.must(endedSteps.get("merge"), "no end time of step merge");

  assert.ok(reviewStart >= mergeStepEnd, "review began before merge step ended");

  for (const failed of FAILED_NODES) {
    const failedStepEnd = helpersH.must(endedSteps.get(failed), `no end time of step ${failed}`);

    assert.ok(reviewStart >= failedStepEnd, `review began before ${failed} step ended`);
    const times = helpersH.must(starts.get(keyOf(DAG, failed)), `no start of ${failed}`);
    const last = helpersH.must(times[times.length - 1], `no start time of ${failed}`);

    assert.ok(reviewStart >= last, `review began before ${failed} started its last body`);
  }

  const rateStarts = helpersH.must(starts.get(keyOf(DAG, "rate_lookup")), "no starts of rate_lookup");

  assert.equal(rateStarts.length, RATE_ATTEMPTS, JSON.stringify(rateStarts));

  for (let index = 1; index < rateStarts.length; index += 1) {
    const earlier = helpersH.must(rateStarts[index - 1], "missing earlier rate_lookup start");
    const later = helpersH.must(rateStarts[index], "missing later rate_lookup start");
    const gapMicros = later - earlier;

    assert.ok(
      gapMicros >= harness.durationMs(RETRY_DELAY) * 1000,
      `rate_lookup retried after ${String(gapMicros / 1000)} ms, the delay is ${String(harness.durationMs(RETRY_DELAY))} ms`,
    );
  }

  for (const chainNode of ["post_tax", "ledger_tax"] as const) {
    assert.ok(!starts.has(keyOf(DAG, chainNode)), `skipped node ${chainNode} started a body`);
  }
}

async function checkAttempts(
  app: H.Perennial,
  url: string,
  runs: ReadonlyMap<string, invariants.AnyTaskRunRef>,
): Promise<void> {
  // history_matches_effects: each applied effect belongs to the one completed attempt of its node's task run;
  // rate_lookup has three failed attempts; bad_tax one attempt that did not complete.
  const applied = new Map<string, ledger.Effect>();

  for (const effect of await ledger.effects(url)) {
    if (effect.effect === "node") {
      applied.set(effect.key, effect);
    }
  }

  for (const [node, run] of runs) {
    const attempts = await invariants.attempts(app, run);

    assert.ok(attempts.every((attempt) => attempt.kind === "ENDED"), `${node}: ${JSON.stringify(attempts)}`);

    if (node === "rate_lookup") {
      assert.equal(attempts.length, RATE_ATTEMPTS, JSON.stringify(attempts));
      assert.ok(
        attempts.every((attempt) => attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_FAILED"),
        JSON.stringify(attempts),
      );
      assert.ok(
        attempts.every(
          (attempt) =>
            attempt.kind === "ENDED"
            && attempt.end.kind === "ATTEMPT_FAILED"
            && attempt.end.error.code === RATE_BUSY,
        ),
        JSON.stringify(attempts),
      );
    } else if (node === "bad_tax") {
      const first = helpersH.must(attempts[0], "bad_tax has no attempt");

      assert.equal(attempts.length, 1, JSON.stringify(attempts));
      assert.ok(first.kind === "ENDED" && first.end.kind !== "ATTEMPT_COMPLETED", JSON.stringify(attempts));
    } else {
      const first = helpersH.must(attempts[0], `${node} has no attempt`);

      assert.equal(attempts.length, 1, `${node}: ${JSON.stringify(attempts)}`);
      assert.ok(first.kind === "ENDED" && first.end.kind === "ATTEMPT_COMPLETED", `${node}: ${JSON.stringify(attempts)}`);
      const effect = helpersH.must(applied.get(keyOf(DAG, node)), `no effect of ${node}`);

      assert.equal(effect.attempt, first.number, `${node}: effect and attempt differ`);
    }
  }
}

async function startGraph(app: H.Perennial, graph: H.GraphDefinition<InvoiceIn, any>, invoiceId: string): Promise<H.GraphRunRef<InvoiceIn, any>> {
  const started = await harness.whenRangeOpen(() => app.start(graph, { invoiceId }));

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(JSON.stringify(started));
  }

  return started.run;
}

describe("GRF-01 invoice graphs run every shape and every node reads back its specified outcome", () => {
  for (const mode of MODES) {
    test(`grf_01_invoice_graphs_run_every_shape_and_every_node_reads_back_its_specified_outcome [${mode}]`, async () => {
      await harness.withScenario(`grf01_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`invoices:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const dag = await startGraph(app, prog.invoiceDag, DAG);
          const soloStarted = await app.start(prog.soloGraph, { invoiceId: SOLO });
          const chainStarted = await app.start(prog.failingChain, { invoiceId: CHAIN });

          assert.equal(soloStarted.kind, "STARTED", JSON.stringify(soloStarted));
          assert.equal(chainStarted.kind, "STARTED", JSON.stringify(chainStarted));

          if (soloStarted.kind !== "STARTED" || chainStarted.kind !== "STARTED") {
            throw new Error(`start refused: ${JSON.stringify(soloStarted)} ${JSON.stringify(chainStarted)}`);
          }

          const soloRun = soloStarted.run;
          const chainRun = chainStarted.run;

          await harness.waitUntil(
            async () =>
              (await ledger.bodyStarts(url, "node")).some((start) => start.key === keyOf(DAG, "fetch"))
                ? true
                : undefined,
            { bound: STEP_BOUND, what: "fetch at its gate" },
          );
          const soloEnd = await helpers.waitForEnd(app, soloRun, { bound: STEP_BOUND });
          const chainEnd = await helpers.waitForEnd(app, chainRun, { bound: STEP_BOUND });

          assert.deepEqual(soloEnd, { kind: "COMPLETED", value: 7 + 35 }, JSON.stringify(soloEnd));
          assert.equal((chainEnd as { readonly kind: string }).kind, "NOT_COMPLETED", JSON.stringify(chainEnd));
          assert.ok(isEndJoinNotMet(chainEnd), JSON.stringify(chainEnd));
          await checkOpenGraph(app, prog, dag, url);

          await ledger.openGate(url, INVOICE_GATE);
          const end = await helpers.waitForEnd(app, dag, { bound: STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: EXPECTED_REVIEW }, JSON.stringify(end));

          // outcome_everywhere: wait, state and the history end event agree on every graph.
          await invariants.checkWorkflowEnd(app, dag, "COMPLETED", end);
          await invariants.checkWorkflowEnd(app, soloRun, "COMPLETED", soloEnd);
          await invariants.checkEndReads(
            app,
            chainRun,
            "FAILED",
            isEndJoinNotMet,
            { subject: "failing_chain" },
          );

          // Every node of every graph reads back its specified outcome.
          const dagRuns = await checkDagNodes(app, prog, dag);

          assert.deepEqual(
            [...dagRuns.keys()].sort(),
            ALL_DAG_NODES.filter((node) => !(SKIPPED_NODES as readonly string[]).includes(node)).sort(),
          );
          const solo = await readNode(app, soloRun, "solo", prog.chainStep);

          assert.deepEqual(solo.outcome, { kind: "COMPLETED", value: 42 }, JSON.stringify(solo));
          const soloFacts = solo.facts as H.StepFacts;

          assert.ok(
            soloFacts.state === "ENDED" && soloFacts.run.kind === "RUN",
            JSON.stringify(soloFacts),
          );

          if (!(soloFacts.state === "ENDED" && soloFacts.run.kind === "RUN")) {
            throw new Error(JSON.stringify(soloFacts));
          }

          const soloTaskRun = prog.chainStep.ref(soloFacts.run.runId as H.TaskRunId);
          const chainRuns = new Map<string, invariants.AnyTaskRunRef>();

          for (const [node, definition] of [
            ["c1", prog.chainStep],
            ["c2", prog.taxRaiser],
            ["c3", prog.chainStep],
            ["c4", prog.chainStep],
          ] as const) {
            const state = await readNode(app, chainRun, node, definition);
            const facts = state.facts as H.StepFacts;

            if (node === "c1") {
              assert.deepEqual(state.outcome, { kind: "COMPLETED", value: 1 }, JSON.stringify(state));
            } else if (node === "c2") {
              assert.ok(isSystemFailure(state.outcome, "UNHANDLED_EXCEPTION"), JSON.stringify(state));
            } else {
              assert.ok(isSkipped(state.outcome) && facts.state === "SKIPPED", JSON.stringify(state));
            }

            if (facts.state === "ENDED") {
              assert.equal(facts.run.kind, "RUN", JSON.stringify(facts));

              if (facts.run.kind === "RUN") {
                chainRuns.set(node, definition.ref(facts.run.runId as H.TaskRunId));
              }
            }
          }

          assert.deepEqual([...chainRuns.keys()].sort(), ["c1", "c2"]);

          // effects_once, bodies_bounded: the specified effects, and one start per body except rate_lookup.
          const completed = [...Object.keys(VALUE_SPEC), "review"];

          await invariants.checkEffectsOnce(url, {
            node: new Set([
              ...completed.map((node) => keyOf(DAG, node)),
              keyOf(SOLO, "solo"),
              keyOf(CHAIN, "c1"),
            ]),
          });

          const starts: Record<string, number> = {};

          for (const node of [...completed, "bad_tax"]) {
            starts[invariants.pairKey("node", keyOf(DAG, node))] = 1;
          }

          starts[invariants.pairKey("node", keyOf(DAG, "rate_lookup"))] = RATE_ATTEMPTS;
          starts[invariants.pairKey("node", keyOf(SOLO, "solo"))] = 1;
          starts[invariants.pairKey("node", keyOf(CHAIN, "c1"))] = 1;
          starts[invariants.pairKey("node", keyOf(CHAIN, "c2"))] = 1;
          await invariants.checkBodyStarts(url, starts);

          const bodyStarts = await ledger.startTimes(url, "node");
          const effectTimes = await ledger.effectTimes(url, "node");

          await checkJoinOrder(app, bodyStarts, effectTimes, dag);

          // history_matches_effects: attempts of every task run (the DAG nodes, solo and the two chain nodes) against
          // the ledger, and a fresh app reads each workflow end.
          await checkAttempts(app, url, dagRuns);
          const allRuns = new Map<string, invariants.AnyTaskRunRef>();

          for (const [node, run] of dagRuns) {
            allRuns.set(invariants.pairKey("node", keyOf(DAG, node)), run);
          }

          allRuns.set(invariants.pairKey("node", keyOf(SOLO, "solo")), soloTaskRun);

          for (const [node, run] of chainRuns) {
            allRuns.set(invariants.pairKey("node", keyOf(CHAIN, node)), run);
          }

          await helpers.checkAttemptsMatchLedger(app, url, allRuns);
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [dag, end],
            [soloRun, soloEnd],
            [chainRun, chainEnd],
          ]);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});

describe("GRF-01 publish_as writes the node value with the node completion", () => {
  for (const mode of MODES) {
    test(`grf_01_publish_as_writes_the_node_value_with_the_node_completion [${mode}]`, async () => {
      await harness.withScenario(`grf01_publish_${mode}`, async ({ url, workers }) => {
        const prog = publishNodeProgram(mode);
        const locator = `publish_node:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, first.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.publishGraph, { label: "P1" } satisfies NodeIn)
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            throw new Error(JSON.stringify(started));
          }

          const run = started.run;

          await harness.waitUntil(
            async () =>
              (await ledger.bodyStarts(url, "publish_produce")).some((start) => start.key === "P1") ? true : undefined,
            { bound: STEP_BOUND, what: "the publish node body at its gate" },
          );
          // guarantee: G12p
          assert.deepEqual(await app.published(run, NODE_VALUE), { kind: "NOT_PUBLISHED_YET" });
          await ledger.openGate(url, PUBLISH_GATE);
          await harness.waitUntil(
            async () => {
              const found = await app.step(run, "publish", prog.produce);

              return found.kind === "FOUND" && found.value.facts.state === "ENDED" ? true : undefined;
            },
            { bound: STEP_BOUND, what: "the publish node ended" },
          );
          // guarantee: G12p
          assert.deepEqual(await app.published(run, NODE_VALUE), { kind: "PUBLISHED", value: PUBLISHED_VALUE });

          await harness.waitUntil(
            async () =>
              (await ledger.bodyStarts(url, "publish_after")).some((start) => start.key === "P1") ? true : undefined,
            { bound: STEP_BOUND, what: "the next node body at its gate" },
          );
          await first.killTree();
          const second = workers.start(locator, { name: "w2" });

          await helpersH.liveWorkerId(app, second.pid);
          // guarantee: G12p
          assert.deepEqual(await app.published(run, NODE_VALUE), { kind: "PUBLISHED", value: PUBLISHED_VALUE });
          await ledger.openGate(url, AFTER_GATE);
          const end = await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: 0 }, JSON.stringify(end));
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          // guarantee: G12p
          assert.deepEqual(await app.published(run, NODE_VALUE), { kind: "PUBLISHED", value: PUBLISHED_VALUE });
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
          await invariants.checkEffectsOnce(url, {
            publish_produce: new Set(["P1"]),
            publish_after: new Set(["P1"]),
          });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("publish_produce", "P1")]: 1,
            [invariants.pairKey("publish_after", "P1")]: 2,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});
