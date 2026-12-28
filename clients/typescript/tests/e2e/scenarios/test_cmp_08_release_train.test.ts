// Scenario CMP-08 (composition): a graph with child graphs and child durable functions under joins and skips, through a
// worker kill. Any-of and quorum joins over children, a skip chain across tasks, a child graph and a child durable, a
// nested child that fails at depth 2, and an end join that decides.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import { microsOf } from "./time.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES } from "./programs/common.ts";
import {
  TRAIN_GATE,
  TRAIN_ID,
  Go,
  program,
  type Audit,
  type Note,
  type Program,
  type QuorumValue,
} from "./programs/release_train.ts";

const END_BOUND = H.Duration.milliseconds(harness.durationMs(harness.RECOVERY_BOUND) + 60_000);
/** From the kill to the end of the run: recovery, the retries of two gated bodies, two child graphs, the end join. */

// The specification of CMP-08, written out from the scenario (never read from the program).
const EXPECTED_END = {
  kind: "COMPLETED",
  value: {
    trainId: TRAIN_ID,
    ends: [["x", "COMPLETED"], ["y", "COMPLETED"], ["z", "DECLARED TEST_FAILED"]],
  } satisfies QuorumValue,
};

// first_build starts when build_a completes, while build_b waits for its signal and build_c waits at its gate.
const EXPECTED_NOTE: readonly (readonly string[])[] = [["a", "COMPLETED"]];
const EXPECTED_AUDIT: Audit = { trainId: TRAIN_ID, lint: "DECLARED LINT_FAILED", docs: "SKIPPED" };

function definitionOf(prog: Program, node: string): any {
  return {
    build_a: prog.buildOk,
    build_b: prog.buildHold,
    build_c: prog.buildFail,
    test_x: prog.runTest,
    test_y: prog.runTest,
    test_z: prog.runTest,
    docs: prog.docsGraph,
    announce_docs: prog.announceDocs,
    deep: prog.deepGraph,
  }[node];
}

function textOf(outcome: unknown): string {
  const value = outcome as {
    readonly kind?: string;
    readonly reason?: { readonly kind?: string; readonly code?: string };
  };

  if (value.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (value.kind === "NOT_COMPLETED") {
    if (value.reason?.kind === "END_JOIN_NOT_MET") {
      return "FAILED EndJoinNotMet";
    }

    if (value.reason?.kind === "NODE_SKIPPED") {
      return "SKIPPED";
    }
  }

  if (value.kind === "TEST_FAILED") {
    return "DECLARED TEST_FAILED";
  }

  if (value.kind === "LINT_FAILED") {
    return "DECLARED LINT_FAILED";
  }

  // guarantee: W6
  assert.fail(`an outcome that no node of the train has: ${JSON.stringify(outcome)}`);
}

function childOf(
  children: ReadonlyMap<string, invariants.AnyWorkflowRunRef>,
  node: string,
): invariants.AnyWorkflowRunRef {
  const child = children.get(node);

  // guarantee: W7
  assert.ok(child !== undefined, `missing child ${node}`);

  return child;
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

function endedTaskRun(
  read: unknown,
  task: { ref(id: never): invariants.AnyTaskRunRef },
  subject: string,
): { readonly run: invariants.AnyTaskRunRef; readonly number: number } {
  const value = read as {
    readonly kind: string;
    readonly value?: { readonly facts?: H.StepFacts };
  };

  // guarantee: W9
  assert.equal(value.kind, "FOUND", `${subject}: ${JSON.stringify(read)}`);

  if (value.kind !== "FOUND" || value.value?.facts === undefined) {
    throw new Error(`${subject}: ${JSON.stringify(read)}`);
  }

  const facts = value.value.facts;

  // guarantee: G1
  assert.equal(facts.state, "ENDED", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.state !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  // guarantee: G2
  assert.equal(facts.run.kind, "RUN", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.run.kind !== "RUN") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  return { run: task.ref(facts.run.runId as never), number: facts.number };
}

describe("CMP-08 release train joins skips and nested failures through a worker kill", () => {
  for (const mode of MODES) {
    test(`cmp_08_release_train_joins_skips_and_nested_failures_through_a_worker_kill [${mode}]`, async () => {
      await harness.withScenario("cmp08_release_train", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `release_train:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.releaseTrain, { trainId: TRAIN_ID })
          );

          // guarantee: G3
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;
          const children = new Map<string, invariants.AnyWorkflowRunRef>();

          for (const node of ["build_a", "build_b", "build_c", "test_x", "test_y", "test_z", "deep"]) {
            const child = await helpers.childRun(app, root, node, definitionOf(prog, node), {
              what: `the run of node ${node}`,
            });

            children.set(node, child as invariants.AnyWorkflowRunRef);
          }

          // Deterministic kill place: first_build has run (build_a completed, the other builds open), build_b waits for
          // its signal, the step of test_x and the task of build_c stand at their gate.
          try {
            await helpers.waitEffectKeys(url, "note", new Set([TRAIN_ID]));
          } catch (error) {
            throw new Error(
              `${error instanceof Error ? error.message : String(error)}; the train: ${await helpers.describeRun(app, root)}`,
              { cause: error },
            );
          }

          await helpers.waitBodyKeys(url, "test", new Set(["x"]));
          await helpers.waitBodyKeys(url, "break", new Set(["c"]));

          try {
            await harness.waitUntil(
              async () =>
                (await helpers.openStepOfKind(app, childOf(children, "build_b"), "SIGNAL_WAIT"))
                  ? true
                  : undefined,
              { bound: harness.STEP_BOUND, what: "build_b waiting for its signal" },
            );
          } catch (error) {
            throw new Error(
              `${error instanceof Error ? error.message : String(error)}; build_b: ${await helpers.describeRun(app, childOf(children, "build_b"))}; the train: ${await helpers.describeRun(app, root)}`,
              { cause: error },
            );
          }

          await first.killTree();

          const second = workers.start(locator, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, TRAIN_GATE);
          const sent = await app.signal(childOf(children, "build_b"), Go, { build: "b" });

          // guarantee: G11
          assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
          const end = await helpers.waitForEnd(app, root, { bound: END_BOUND });

          // guarantee: B12
          assert.deepEqual(end, EXPECTED_END);
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          // The nodes that never ran: the skip chain made no run and no body; the child that is skipped reads SKIPPED.
          for (const node of ["docs", "announce_docs"]) {
            const read = await app.step(root, node, definitionOf(prog, node));

            // guarantee: W8
            assert.equal(read.kind, "FOUND", JSON.stringify(read));

            if (read.kind === "FOUND") {
              assert.equal(textOf(read.value.outcome), "SKIPPED", `${node}: ${JSON.stringify(read.value.outcome)}`);
              assert.equal(read.value.facts.state, "SKIPPED", `${node}: ${JSON.stringify(read.value.facts)}`);
            }

            assert.equal(
              await invariants.stepRunId(app, root, node, definitionOf(prog, node)),
              undefined,
              `${node}: a skipped node made a run`,
            );
          }

          const publish = await app.step(root, "publish_docs", prog.publishTask);

          assert.equal(publish.kind, "FOUND", JSON.stringify(publish));

          if (publish.kind === "FOUND") {
            assert.equal(publish.value.facts.state, "SKIPPED", JSON.stringify(publish.value.facts));
          }

          // outcome_everywhere: each child through wait, state, end event and the parent's node.
          const spec: Record<string, readonly [H.RunEndKind, string]> = {
            build_a: ["COMPLETED", "COMPLETED"],
            build_b: ["COMPLETED", "COMPLETED"],
            build_c: ["FAILED", "FAILED EndJoinNotMet"],
            test_x: ["COMPLETED", "COMPLETED"],
            test_y: ["COMPLETED", "COMPLETED"],
            test_z: ["FAILED", "DECLARED TEST_FAILED"],
            deep: ["FAILED", "FAILED EndJoinNotMet"],
          };

          const reads: [invariants.AnyWorkflowRunRef, unknown][] = [[root, end]];

          for (const [node, [kind, text]] of Object.entries(spec)) {
            const child = childOf(children, node);
            const waited = await invariants.waitWorkflow(app, child, H.Duration.microseconds(0));

            assert.equal(textOf(waited), text, `${node}: wait read ${JSON.stringify(waited)}`);
            const state = await app.state(child);

            assert.equal(state.kind, "FOUND", `${node}: ${JSON.stringify(state)}`);

            if (state.kind === "FOUND") {
              assert.ok(
                state.value.state.kind === "ENDED" && state.value.state.end === kind,
                `${node}: ${JSON.stringify(state)}`,
              );
            }

            const event = await invariants.endEvent(app, child);

            assert.equal(event.ended.end, kind, `${node}: end event ${JSON.stringify(event)}`);
            const step = await app.step(root, node, definitionOf(prog, node));

            assert.equal(step.kind, "FOUND", `${node}: ${JSON.stringify(step)}`);

            if (step.kind === "FOUND") {
              assert.equal(textOf(step.value.outcome), text, `${node}: ${JSON.stringify(step)}`);
            }

            reads.push([child, waited]);
          }

          await helpers.checkFreshAppReads(prog.definitions, url, reads);

          // The nested failure: deep's own child graph failed first, at depth 2.
          const deep = childOf(children, "deep");

          const inner = await helpers.childRun(app, deep, "inner", prog.innerGraph, {
            what: "the run of the inner graph",
          });

          const innerEnd = await invariants.waitWorkflow(app, inner as invariants.AnyWorkflowRunRef, H.Duration.microseconds(0));

          assert.equal(textOf(innerEnd), "FAILED EndJoinNotMet", JSON.stringify(innerEnd));
          await invariants.checkOrigin(app, inner as invariants.AnyWorkflowRunRef, {
            kind: "SENT_BY_RUN",
            runId: deep.id,
            step: 1,
          });

          // first_build began before build_b ended.
          const firstBuild = await app.step(root, "first_build", prog.noteTask);

          assert.equal(firstBuild.kind, "FOUND", JSON.stringify(firstBuild));

          if (firstBuild.kind === "FOUND") {
            assert.equal(firstBuild.value.outcome?.kind, "COMPLETED", JSON.stringify(firstBuild.value.outcome));

            if (firstBuild.value.outcome?.kind === "COMPLETED") {
              assert.deepEqual((firstBuild.value.outcome.value as Note).ends, EXPECTED_NOTE, JSON.stringify(firstBuild.value.outcome));
            }
          }

          const bEvents = await invariants.history(app, childOf(children, "build_b"));

          assert.ok(
            await mix.effectTime(url, "note", TRAIN_ID) < microsOf(mix.endEventTime(bEvents)),
            "the note effect was not applied before build_b ended",
          );
          const audit = await app.step(root, "audit", prog.auditTask);

          assert.equal(audit.kind, "FOUND", JSON.stringify(audit));

          if (audit.kind === "FOUND") {
            assert.equal(audit.value.outcome?.kind, "COMPLETED", JSON.stringify(audit.value.outcome));

            if (audit.value.outcome?.kind === "COMPLETED") {
              assert.deepEqual(audit.value.outcome.value, EXPECTED_AUDIT, JSON.stringify(audit.value.outcome));
            }
          }

          const lint = await app.step(root, "lint", prog.lintTask);

          assert.equal(lint.kind, "FOUND", JSON.stringify(lint));

          if (lint.kind === "FOUND") {
            assert.equal(textOf(lint.value.outcome), "DECLARED LINT_FAILED", JSON.stringify(lint.value.outcome));
          }

          // effects_once and bodies_bounded: the two gated bodies started twice (the kill ended the first attempt); the
          // skipped nodes started nothing.
          await invariants.checkEffectsOnce(url, {
            build: new Set(["a", "b"]),
            note: new Set([TRAIN_ID]),
            test: new Set(["x", "y"]),
            quorum: new Set([TRAIN_ID]),
            lint_attempts: new Set([TRAIN_ID]),
            audit: new Set([TRAIN_ID]),
          });
          const K = invariants.pairKey;

          await invariants.checkBodyStarts(url, {
            [K("build", "a")]: 1,
            [K("build", "b")]: 1,
            [K("break", "c")]: 2,
            [K("inner_break", "deep-inner")]: 1,
            [K("note", TRAIN_ID)]: 1,
            [K("test", "x")]: 2,
            [K("test", "y")]: 1,
            [K("quorum", TRAIN_ID)]: 1,
            [K("lint_attempts", TRAIN_ID)]: 1,
            [K("audit", TRAIN_ID)]: 1,
          });
          // history_matches_effects: every task run of the train has its attempts, its origin and its effect.
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
          const taskOrigins = new Map<string, H.Origin>();

          const recordTask = (
            key: string,
            run: invariants.AnyTaskRunRef,
            origin: H.Origin,
          ): void => {
            taskRuns.set(key, run);
            taskOrigins.set(key, origin);
          };

          for (const spec of [
            { childName: "build_a", nodeId: "work", task: prog.buildTask, key: K("build", "a") },
            { childName: "build_b", nodeId: "work", task: prog.buildTask, key: K("build", "b") },
          ]) {
            const graph = childOf(children, spec.childName);

            const made = endedTaskRun(
              await readStep(app, graph, spec.nodeId, spec.task),
              spec.task,
              `${spec.childName} ${spec.nodeId}`,
            );

            recordTask(spec.key, made.run, { kind: "SENT_BY_RUN", runId: graph.id, step: made.number });
          }

          const buildC = childOf(children, "build_c");

          const breakMade = endedTaskRun(
            await readStep(app, buildC, "broken", prog.breakTask),
            prog.breakTask,
            "build_c broken",
          );

          const breakRun = breakMade.run;

          recordTask(K("break", "c"), breakRun, {
            kind: "SENT_BY_RUN",
            runId: buildC.id,
            step: breakMade.number,
          });

          const innerStepMade = endedTaskRun(
            await readStep(app, inner as invariants.AnyWorkflowRunRef, "broken", prog.innerBreakTask),
            prog.innerBreakTask,
            "deep inner broken",
          );

          recordTask(K("inner_break", "deep-inner"), innerStepMade.run, {
            kind: "SENT_BY_RUN",
            runId: inner.id,
            step: innerStepMade.number,
          });

          for (const spec of [
            { nodeId: "first_build", task: prog.noteTask, key: K("note", TRAIN_ID) },
            { nodeId: "quorum", task: prog.quorumTask, key: K("quorum", TRAIN_ID) },
            { nodeId: "audit", task: prog.auditTask, key: K("audit", TRAIN_ID) },
          ]) {
            const made = endedTaskRun(
              await readStep(app, root, spec.nodeId, spec.task),
              spec.task,
              spec.nodeId,
            );

            recordTask(spec.key, made.run, { kind: "SENT_BY_RUN", runId: root.id, step: made.number });
          }

          const lintMade = endedTaskRun(
            await readStep(app, root, "lint", prog.lintTask),
            prog.lintTask,
            "lint",
          );

          const lintRun = lintMade.run;
          const lintAttempts = await invariants.attempts(app, lintRun);

          assert.equal(lintAttempts.length, 1, JSON.stringify(lintAttempts));
          const lintAttempt = lintAttempts[0];

          assert.ok(lintAttempt !== undefined && lintAttempt.kind === "ENDED", JSON.stringify(lintAttempts));

          if (lintAttempt === undefined || lintAttempt.kind !== "ENDED") {
            throw new Error(JSON.stringify(lintAttempts));
          }

          assert.equal(lintAttempt.end.kind, "ATTEMPT_FAILED", JSON.stringify(lintAttempt));

          if (lintAttempt.end.kind === "ATTEMPT_FAILED") {
            assert.equal(lintAttempt.end.error.code, "LINT_FAILED", JSON.stringify(lintAttempt));
          }

          await invariants.checkOrigin(app, lintRun, {
            kind: "SENT_BY_RUN",
            runId: root.id,
            step: lintMade.number,
          });
          const testX = childOf(children, "test_x");
          const testY = childOf(children, "test_y");

          const xStep = await helpers.childRun(app, testX, 1, prog.testGatedStep, {
            what: "the step of test_x",
          });

          recordTask(K("test", "x"), xStep as invariants.AnyTaskRunRef, {
            kind: "SENT_BY_RUN",
            runId: testX.id,
            step: endedTaskRun(
              await readStep(app, testX, 1, prog.testGatedStep),
              prog.testGatedStep,
              "test_x step",
            ).number,
          });

          const yStep = await helpers.childRun(app, testY, 1, prog.testOkStep, {
            what: "the step of test_y",
          });

          recordTask(K("test", "y"), yStep as invariants.AnyTaskRunRef, {
            kind: "SENT_BY_RUN",
            runId: testY.id,
            step: endedTaskRun(
              await readStep(app, testY, 1, prog.testOkStep),
              prog.testOkStep,
              "test_y step",
            ).number,
          });
          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);

          for (const [key, taskRun] of taskRuns) {
            const origin = taskOrigins.get(key);

            assert.ok(origin !== undefined, `missing origin of ${key}`);

            if (origin === undefined) {
              throw new Error(`missing origin of ${key}`);
            }

            await invariants.checkOrigin(app, taskRun, origin);
          }

          await invariants.checkTokensGrow(url, "break", {
            attemptsByKey: { c: await invariants.attempts(app, breakRun) },
          });
          await invariants.checkTokensGrow(url, "test", {
            attemptsByKey: { x: await invariants.attempts(app, xStep as invariants.AnyTaskRunRef) },
          });

          // crash_traceable: the two gated tasks lost one attempt on the killed worker; no wake-up read a loss elsewhere.
          const lostBreak = invariants.checkLostThenRetried(
            await invariants.attempts(app, breakRun),
            { worker: killedWorker, subject: "build_c broken", lastCompleted: false },
          );

          assert.equal(lostBreak, 1);

          const lostTest = invariants.checkLostThenRetried(
            await invariants.attempts(app, xStep as invariants.AnyTaskRunRef),
            { worker: killedWorker, subject: "test_x step" },
          );

          assert.equal(lostTest, 1);

          for (const run of [root, ...children.values()]) {
            await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });
          }

          // signals_once, lineage, no_stuck_run.
          await invariants.checkSignalsOnce(
            app,
            childOf(children, "build_b"),
            [["DELIVERED", invariants.SignalResolution.CONSUMED]],
          );
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

          for (const [node, child] of children) {
            const step = await app.step(root, node, definitionOf(prog, node));

            assert.equal(step.kind, "FOUND", `${node}: ${JSON.stringify(step)}`);

            if (step.kind !== "FOUND") {
              continue;
            }

            await invariants.checkOrigin(app, child, {
              kind: "SENT_BY_RUN",
              runId: root.id,
              step: step.value.facts.number,
            });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }

  test("cmp_08_bug_a_node_behind_an_any_of_join_reads_a_member_that_has_not_ended", async () => {
    // Smallest reproduction of the cell `x:any_of_not_ended_member`: `fast` completes, `held` waits for a signal, and
    // the node `first` (AnyOf(fast, held)) starts and reads `held` as not ended.
    await harness.withScenario("cmp08_any_probe", async ({ url, workers }) => {
      const prog = program("isolated");
      const worker = workers.start("release_train:isolated", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.anyProbe, { trainId: TRAIN_ID }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const root = started.run;

        const outcome = await harness.waitUntil(
          async () => {
            const read = await app.step(root, "first", prog.probeNoteTask);

            if (read.kind === "FOUND" && read.value.facts.state === "ENDED") {
              return read.value.outcome;
            }

            return undefined;
          },
          { bound: harness.STEP_BOUND, what: "the node first ended" },
        );

        assert.deepEqual(outcome, {
          kind: "COMPLETED",
          value: { trainId: TRAIN_ID, ends: [["fast", "COMPLETED"], ["held", "NOT_ENDED"]] },
        });
        const held = await helpers.childRun(app, root, "held", prog.buildHold, { what: "the run of held" });
        const sent = await app.signal(held as invariants.AnyWorkflowRunRef, Go, { build: "held" });

        assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
        const ended = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        assert.equal((ended as { readonly kind: string }).kind, "COMPLETED", JSON.stringify(ended));
      });
    });
  });
});
