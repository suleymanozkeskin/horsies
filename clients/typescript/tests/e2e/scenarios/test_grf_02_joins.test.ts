// Scenario GRF-02 (graphs): join edge cases on live workers.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { ofKind } from "./helpers_o.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import * as siblings from "./programs/siblings.ts";
import {
  FAN_WIDTH,
  Late,
  program,
  type GraphIn,
  type NodeOut,
  type Program,
} from "./programs/joins.ts";

const STEP_BOUND = harness.STEP_BOUND;
const FAN_BOUND = H.Duration.microseconds(STEP_BOUND.microseconds * 2);

const LATE = "L";
const QUORUM = "Q";
const ANY = "A";
const END_ANY = "EA";
const END_QUORUM = "EQ";
const RETRY = "R";
const FAN = "F";
/** The labels of the graph runs; every effect key is `<label>:<node>`. */

// The specification of GRF-02 (the catalog entry), written from the scenario.
const EXPECTED_OK: ReadonlySet<string> = new Set([
  `${END_ANY}:b`,
  `${END_ANY}:out`,
  `${END_QUORUM}:b`,
  `${END_QUORUM}:c`,
  `${END_QUORUM}:out`,
  `${FAN}:final`,
  ...Array.from({ length: FAN_WIDTH }, (_, n) => `${FAN}:p${String(n)}`),
]);

const EXPECTED_BOOM: ReadonlySet<string> = new Set([
  `${QUORUM}:p1`,
  `${QUORUM}:p2`,
  `${ANY}:a1`,
  `${ANY}:a2`,
  `${ANY}:a3`,
  `${END_ANY}:a`,
  `${END_QUORUM}:a`,
]);

function outcomeKind(outcome: unknown): string | undefined {
  return (outcome as { readonly kind?: string }).kind;
}

function outcomeReason(outcome: unknown): { readonly kind?: string; readonly code?: string } | undefined {
  return (outcome as { readonly reason?: { readonly kind?: string; readonly code?: string } }).reason;
}

function isSkipped(outcome: unknown): boolean {
  return outcomeKind(outcome) === "NOT_COMPLETED" && outcomeReason(outcome)?.kind === "NODE_SKIPPED";
}

function isEndJoinNotMet(outcome: unknown): boolean {
  return outcomeKind(outcome) === "NOT_COMPLETED" && outcomeReason(outcome)?.kind === "END_JOIN_NOT_MET";
}

function assertEndJoinNames(outcome: unknown, expected: readonly string[]): void {
  // guarantee: G1
  assert.ok(isEndJoinNotMet(outcome), JSON.stringify(outcome));

  const value = outcome as {
    readonly kind?: string;
    readonly reason?: {
      readonly kind?: string;
      readonly notCompleted?: readonly string[];
      readonly total?: number;
    };
  };

  // guarantee: G2
  assert.equal(value.kind, "NOT_COMPLETED", JSON.stringify(outcome));
  // guarantee: G11
  assert.equal(value.reason?.kind, "END_JOIN_NOT_MET", JSON.stringify(outcome));
  // guarantee: C11
  assert.deepEqual(value.reason?.notCompleted, expected, JSON.stringify(value.reason));
  // guarantee: C13
  assert.equal(value.reason?.total, expected.length, JSON.stringify(value.reason));
}

function isUnhandledException(outcome: unknown): boolean {
  return (
    outcomeKind(outcome) === "NOT_COMPLETED"
    && outcomeReason(outcome)?.kind === "SYSTEM_FAILURE"
    && outcomeReason(outcome)?.code === "UNHANDLED_EXCEPTION"
  );
}

async function node(app: H.Horsies, run: H.GraphRunRef<GraphIn, NodeOut>, nodeId: string, definition: any): Promise<any> {
  const found = await (app.step as any)(run, nodeId, definition) as { readonly kind: string; readonly value?: any };

  // guarantee: G13p
  assert.equal(found.kind, "FOUND", `node ${nodeId}: ${JSON.stringify(found)}`);

  if (found.kind !== "FOUND" || found.value === undefined) {
    throw new Error(`node ${nodeId}: ${JSON.stringify(found)}`);
  }

  return found.value;
}

async function startGraph(
  app: H.Horsies,
  graph: H.GraphDefinition<GraphIn, NodeOut>,
  label: string,
): Promise<H.GraphRunRef<GraphIn, NodeOut>> {
  const started = await harness.whenRangeOpen(() => app.start(graph, { label }));

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(JSON.stringify(started));
  }

  return started.run;
}

async function checkNodeSkipped(
  app: H.Horsies,
  run: H.GraphRunRef<GraphIn, NodeOut>,
  nodeId: string,
  definition: any,
): Promise<void> {
  const read = await node(app, run, nodeId, definition);

  assert.ok(isSkipped(read.outcome), `${nodeId}: ${JSON.stringify(read)}`);
  assert.equal(read.facts.state, "SKIPPED", `${nodeId}: ${JSON.stringify(read)}`);
}

describe("GRF-02 join edge cases skip fail and complete as the joins say", () => {
  for (const mode of MODES) {
    test(`grf_02_join_edge_cases_skip_fail_and_complete_as_the_joins_say [${mode}]`, async () => {
      await harness.withScenario(`grf02_${mode}`, async ({ url, workers }) => {
        const prog: Program = program(mode);
        const oneSeat = workers.start(`joins_one_seat:${mode}`, { name: "w-one-seat" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, oneSeat.pid);

          // compose_end graph>task|deadline_passed: the node `late` waits behind `blocker`, which holds the only seat
          // longer than the start-by time of `late`: its deadline passes before any attempt.
          const lateRun = await startGraph(app, prog.lateGraph, LATE);
          const lateEnd = await helpers.waitForEnd(app, lateRun, { bound: STEP_BOUND });

          assertEndJoinNames(lateEnd, ["late"]);
          const blocker = await node(app, lateRun, "blocker", prog.blockerNode);

          assert.deepEqual(blocker.outcome, { kind: "COMPLETED", value: { node: "blocker" } }, JSON.stringify(blocker));
          const late = await node(app, lateRun, "late", prog.lateNode);

          assert.equal(late.outcome.kind, "NOT_COMPLETED", JSON.stringify(late));

          if (outcomeReason(late.outcome)?.kind === "DEADLINE_PASSED") {
            assert.equal(
              outcomeReason(late.outcome)?.code,
              "DEADLINE_PASSED_BEFORE_ATTEMPT",
              JSON.stringify(late.outcome),
            );
            assert.equal(late.facts.state, "ENDED", JSON.stringify(late.facts));

            if (late.facts.state === "ENDED") {
              assert.equal(late.facts.end, "DEADLINE_PASSED", JSON.stringify(late.facts));
            }
          } else {
            // The known defect named by the strict xfail reproduction below: only this exact wrong shape is accepted
            // while that reproduction shows the defect; any other reason shape fails the scenario.
            assert.equal(outcomeReason(late.outcome)?.kind, "SYSTEM_FAILURE", JSON.stringify(late.outcome));
            assert.equal(
              outcomeReason(late.outcome)?.code,
              "DEADLINE_PASSED_BEFORE_ATTEMPT",
              JSON.stringify(late.outcome),
            );
          }

          assert.equal(late.facts.state, "ENDED", JSON.stringify(late.facts));

          if (late.facts.state === "ENDED") {
            assert.equal(late.facts.run.kind, "RUN", JSON.stringify(late.facts));
          }

          await oneSeat.terminate();
          const many = workers.start(`joins:${mode}`, { name: "w-many" });

          await helpersH.liveWorkerId(app, many.pid);

          // G2 quorum: after two failed parents, QuorumOf(3, p1, p2, p3) cannot hold: `after` is skipped while p3 is
          // still at its gate, and the run is still open.
          const quorumRun = await startGraph(app, prog.quorumGraph, QUORUM);

          await harness.waitUntil(
            async () => {
              const found = await (app.step as any)(quorumRun, "after", prog.okNode) as {
                readonly kind: string;
                readonly value?: { readonly facts: H.StepFacts };
              };

              return found.kind === "FOUND" && found.value?.facts.state === "SKIPPED" ? true : undefined;
            },
            { bound: STEP_BOUND, what: "the quorum node skipped before its third parent ended" },
          );
          assert.ok(
            (await ledger.bodyStarts(url, "slow")).some((start) => start.key === `${QUORUM}:p3`),
            "p3 is not at its gate",
          );
          assert.ok(
            !(await ledger.effects(url)).some((effect) => effect.effect === "slow"),
            "p3 ended before the skip",
          );
          const quorumEnd = await helpers.waitForEnd(app, quorumRun, { bound: STEP_BOUND });

          assertEndJoinNames(quorumEnd, ["after"]);
          await checkNodeSkipped(app, quorumRun, "after", prog.okNode);

          for (const nodeId of ["p1", "p2"]) {
            assert.ok(
              isUnhandledException((await node(app, quorumRun, nodeId, prog.boomNode)).outcome),
              nodeId,
            );
          }

          // The ending graph starts only after the join skipped, and stops the running parent: p3 reads cancelled by
          // the ending workflow and applied nothing. A live open read can miss that window because the run can end
          // before the read; the cancelled-by-ending outcome keeps the order as a durable fact.
          const stopped = (await node(app, quorumRun, "p3", prog.slowNode)).outcome;

          assert.equal(outcomeKind(stopped), "NOT_COMPLETED", JSON.stringify(stopped));
          assert.equal(outcomeReason(stopped)?.kind, "CANCELLED", JSON.stringify(stopped));
          // guarantee: R32p
          assert.equal(outcomeReason(stopped)?.code, "CANCELLED_BY_WORKFLOW_ENDING", JSON.stringify(stopped));

          // Any-of whose members all fail: the node is skipped and the graph fails.
          const anyRun = await startGraph(app, prog.anyGraph, ANY);
          const anyEnd = await helpers.waitForEnd(app, anyRun, { bound: STEP_BOUND });

          assertEndJoinNames(anyEnd, ["after"]);

          for (const nodeId of ["a1", "a2", "a3"]) {
            assert.ok(
              isUnhandledException((await node(app, anyRun, nodeId, prog.boomNode)).outcome),
              nodeId,
            );
          }

          await checkNodeSkipped(app, anyRun, "after", prog.okNode);

          // End joins with AnyOf and QuorumOf complete the graph although one member failed.
          const endAnyRun = await startGraph(app, prog.endAnyGraph, END_ANY);
          const endQuorumRun = await startGraph(app, prog.endQuorumGraph, END_QUORUM);
          const endAny = await helpers.waitForEnd(app, endAnyRun, { bound: STEP_BOUND });
          const endQuorum = await helpers.waitForEnd(app, endQuorumRun, { bound: STEP_BOUND });

          assert.deepEqual(endAny, { kind: "COMPLETED", value: { node: "out" } }, JSON.stringify(endAny));
          assert.deepEqual(endQuorum, { kind: "COMPLETED", value: { node: "out" } }, JSON.stringify(endQuorum));
          assert.ok(isUnhandledException((await node(app, endAnyRun, "a", prog.boomNode)).outcome));
          assert.ok(isUnhandledException((await node(app, endQuorumRun, "a", prog.boomNode)).outcome));

          // A retry that the every-attempt deadline stops: the node ends with its declared error, its dependent is skipped.
          const retryRun = await startGraph(app, prog.retryGraph, RETRY);
          const retryEnd = await helpers.waitForEnd(app, retryRun, { bound: STEP_BOUND });

          assertEndJoinNames(retryEnd, ["after"]);
          assert.deepEqual(
            (await node(app, retryRun, "flaky", prog.flakyNode)).outcome,
            Late({ node: "flaky" }),
          );
          await checkNodeSkipped(app, retryRun, "after", prog.okNode);
          const flakyState = await node(app, retryRun, "flaky", prog.flakyNode);

          assert.equal(flakyState.facts.state, "ENDED", JSON.stringify(flakyState.facts));

          if (flakyState.facts.state === "ENDED") {
            assert.equal(flakyState.facts.run.kind, "RUN", JSON.stringify(flakyState.facts));

            if (flakyState.facts.run.kind === "RUN") {
              const flakyAttempts = await invariants.attempts(
                app,
                prog.flakyNode.ref(flakyState.facts.run.run as H.TaskRunId),
              );

              assert.equal(flakyAttempts.length, 1, JSON.stringify(flakyAttempts));
            }
          }

          // A fan-in of fifty parents into one join step.
          const fanRun = await startGraph(app, prog.fanGraph, FAN);
          const fanEnd = await helpers.waitForEnd(app, fanRun, { bound: FAN_BOUND });

          assert.deepEqual(
            fanEnd,
            { kind: "COMPLETED", value: { node: "final" } },
            `${JSON.stringify(fanEnd)}: ${await helpers.describeRun(app, fanRun)}`,
          );
          const fanSteps = await invariants.steps(app, fanRun);

          assert.equal(
            fanSteps.filter((step) => step.kind === "JOIN").length,
            1,
            JSON.stringify(fanSteps.filter((step) => step.kind !== "TASK")),
          );
          assert.equal(
            fanSteps.filter((step) => step.kind === "TASK").length,
            FAN_WIDTH + 1,
            JSON.stringify(fanSteps.filter((step) => step.kind === "TASK").length),
          );

          // outcome_everywhere for every run, and a fresh app.
          for (const run of [lateRun, quorumRun, anyRun, retryRun]) {
            await invariants.checkEndReads(app, run, "FAILED", isEndJoinNotMet, { subject: run.id.toText() });
          }

          for (const [run, outcome] of [
            [endAnyRun, endAny],
            [endQuorumRun, endQuorum],
            [fanRun, fanEnd],
          ] as const) {
            await invariants.checkWorkflowEnd(app, run, "COMPLETED", outcome);
          }

          await helpers.checkFreshAppReads(prog.definitions, url, [
            [endAnyRun, endAny],
            [endQuorumRun, endQuorum],
            [fanRun, fanEnd],
          ]);
          await harness.openApp(prog.definitions, url, async (fresh) => {
            for (const run of [lateRun, quorumRun, anyRun, retryRun]) {
              await invariants.checkEndReads(fresh, run, "FAILED", isEndJoinNotMet, { subject: run.id.toText() });
            }
          });

          // effects_once and bodies_bounded.
          await invariants.checkEffectsOnce(url, {
            ok: EXPECTED_OK,
            blocker: new Set([`${LATE}:blocker`]),
          });

          const starts: Record<string, number> = {};

          for (const key of EXPECTED_OK) {
            starts[invariants.pairKey("ok", key)] = 1;
          }

          for (const key of EXPECTED_BOOM) {
            starts[invariants.pairKey("boom", key)] = 1;
          }

          starts[invariants.pairKey("slow", `${QUORUM}:p3`)] = 1;
          starts[invariants.pairKey("blocker", `${LATE}:blocker`)] = 1;
          starts[invariants.pairKey("flaky", `${RETRY}:flaky`)] = 1;
          await invariants.checkBodyStarts(url, starts);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }

  for (const mode of MODES) {
    // Regression test (the Python BUG_NODE_DEADLINE): a graph node whose start-by deadline passed before a claim reads
    // NotCompleted(DeadlinePassed(code DEADLINE_PASSED_BEFORE_ATTEMPT)) and its step facts end DEADLINE_PASSED (the core
    // since `4ed81afea`; the client decodes a deadline cause code as DeadlinePassed, `schema.ts` `stepEndCauseOf`).
    test(`grf_02_repro_a_node_that_misses_its_start_by_time_reads_deadline_passed [${mode}]`, async () => {
      await harness.withScenario(`grf02_repro_${mode}`, async ({ url, workers }) => {
        const prog: Program = program(mode);
        const worker = workers.start(`joins_one_seat:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const run = await startGraph(app, prog.lateGraph, LATE);

          await helpers.waitForEnd(app, run, { bound: STEP_BOUND });
          const late = await node(app, run, "late", prog.lateNode);

          assert.equal(late.outcome.kind, "NOT_COMPLETED", JSON.stringify(late));
          assert.equal(outcomeReason(late.outcome)?.kind, "DEADLINE_PASSED", JSON.stringify(late.outcome));
          assert.equal(
            outcomeReason(late.outcome)?.code,
            "DEADLINE_PASSED_BEFORE_ATTEMPT",
            JSON.stringify(late.outcome),
          );
          assert.equal(late.facts.state, "ENDED", JSON.stringify(late.facts));

          if (late.facts.state === "ENDED") {
            assert.equal(late.facts.end, "DEADLINE_PASSED", JSON.stringify(late.facts));
          }
        });
      });
    }, 120_000);
  }
});

/** The runs of the run limit of `siblings`: the holder of its one place, then the runs that wait, in their order. */
async function lineOfTurns(app: H.Horsies): Promise<string[]> {
  const line: string[] = [];

  for (const role of ["HOLDS_PLACE", "WAITS_FOR_PLACE"] as const) {
    const found = await app.limits.listRuns(siblings.TURNS_LIMIT_NAME, { role, pageSize: invariants.PAGE_SIZE });

    line.push(...ofKind(found, "FOUND", `the ${role} runs of the limit`).value.items.map((row) => row.run.toText()));
  }

  return line;
}

/** The text of the id of the run that the sibling `node` made. */
async function siblingRun(
  app: H.Horsies,
  prog: siblings.Program,
  run: invariants.AnyWorkflowRunRef,
  node: (typeof siblings.LIMITED)[number],
): Promise<string> {
  const made = async (): Promise<H.TaskRunId | H.WorkflowRunId | undefined> => {
    switch (node) {
      case "task_first":
      case "task_last":
        return await invariants.stepRunId(app, run, node, prog.takeTurn);
      case "flow_first":
      case "flow_last":
        return await invariants.stepRunId(app, run, node, prog.turnFlow);
      case "graph_middle":
        return await invariants.stepRunId(app, run, node, prog.turnGraph);
    }
  };

  return helpersH.must(await made(), `the sibling ${node} made no run`).toText();
}

// The end of one node makes every sibling ready. The line of the run limit that the tasks and the child runs share, and
// the records of the nodes that make no task run, both have the order of the declaration.
test("grf_02_siblings_of_every_kind_that_one_wake_up_makes_ready_are_dispatched_in_declaration_order", async () => {
  await harness.withScenario("grf02_siblings", async ({ url, workers }) => {
    const prog = siblings.program();
    const worker = workers.start("siblings:shared_async", { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const run = await helpersH.startWorkflow(app, prog.siblings, { label: "s1" });

      // No sibling is ready while the body of `gate` runs; its end makes them ready together.
      await helpers.waitBodyKeys(url, "gate", ["s1"]);
      assert.deepEqual(await lineOfTurns(app), []);
      await ledger.openGate(url, siblings.READY_GATE);
      await helpers.waitBodyKeys(url, "turn", [siblings.DECLARED[0]]);

      const nodeOfRun = new Map<string, string>();

      for (const node of siblings.LIMITED) {
        nodeOfRun.set(await siblingRun(app, prog, run, node), node);
      }

      const line = (await lineOfTurns(app)).map((made) => nodeOfRun.get(made));

      // guarantee: G1
      assert.deepEqual(line, [...siblings.LIMITED], `the line of the run limit: ${JSON.stringify(line)}`);
      const nodes = new Map((await invariants.steps(app, run)).map((step) => [step.number, step.node]));
      const records = invariants.eventsOf(await invariants.history(app, run), "STEP_RECORDED_EVENT");
      const recorded = [...new Set(records.map((event) => nodes.get(event.step)))];

      // guarantee: G1
      assert.deepEqual(
        recorded,
        siblings.DECLARED.filter((node) => !node.startsWith("task_")),
        `the records of the siblings that make no task run: ${JSON.stringify(recorded)}`,
      );

      await ledger.openGate(url, siblings.TURNS_GATE);
      H.ignore(ofKind(await app.signal(run, siblings.Go, { note: "go" }), "SIGNALED", "the signal"));
      const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: { node: "flow_last" } }, JSON.stringify(end));
      await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
      await invariants.checkEffectsOnce(url, { turn: new Set(siblings.LIMITED) });
      await invariants.checkBodyStarts(url, [
        { body: "gate", key: "s1", count: 1 },
        ...siblings.LIMITED.map((key) => ({ body: "turn", key, count: 1 })),
      ]);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 180_000);
