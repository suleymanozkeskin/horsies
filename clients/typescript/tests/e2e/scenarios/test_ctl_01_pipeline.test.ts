// CTL-01: pipeline graphs with child graphs and a child durable function under every run command.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import type { Mode } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import { STAGES, program, type Program } from "./programs/pipeline.ts";

const MODES: readonly Mode[] = ["isolated", "shared_async"];
const P5_DEADLINE = H.Duration.seconds(15);

interface Tree {
  readonly label: string;
  readonly root: invariants.AnyGraphRunRef;
  readonly transform: invariants.AnyGraphRunRef;
  readonly normalize: invariants.AnyGraphRunRef;
  readonly load: invariants.AnyDurableRunRef;
}

async function startPipeline(
  app: H.Perennial,
  prog: Program,
  url: string,
  label: string,
  deadline?: H.Duration,
): Promise<Tree> {
  const started = await harness.whenRangeOpen(() =>
    deadline === undefined
      ? app.start(prog.pipeline, { label })
      : app.start(prog.pipeline, { label }, { deadline })
  );

  // guarantee: W3
  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(JSON.stringify(started));
  }

  const root = started.run;

  await harness.waitUntil(
    async () => {
      const standing = new Set(
        (await ledger.bodyStarts(url)).filter((start) => start.key === label).map((start) => start.body),
      );

      return STAGES.every((stage) => standing.has(stage)) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: `${label}: the four gated bodies standing at their gates` },
  );

  const transform = await helpers.childRun(app, root, "transform", prog.transform, {
    what: `${label}: the run of node transform`,
  });

  const normalize = await helpers.childRun(app, transform, "normalize", prog.normalize, {
    what: `${label}: the run of node normalize`,
  });

  const load = await helpers.childRun(app, root, "load", prog.load, {
    what: `${label}: the run of node load`,
  });

  return { label, root, transform, normalize, load };
}

async function openStageGates(url: string, label: string): Promise<void> {
  for (const stage of STAGES) {
    await ledger.openGate(url, gateName(stage, label));
  }
}

async function waitState(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  wanted: (state: H.WorkflowRunState) => boolean,
  what: string,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const read = await app.state(run);

      // guarantee: W4
      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      return read.kind === "FOUND" && wanted(read.value.state) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

async function checkChildrenCancelled(app: H.Perennial, tree: Tree): Promise<void> {
  for (const child of [tree.transform, tree.normalize, tree.load]) {
    await invariants.checkWorkflowNotCompleted(app, child, "CANCELLED", "CANCELLED", "CANCELLED_BY_PARENT");
  }
}

async function checkPublishNeverRan(app: H.Perennial, prog: Program, tree: Tree): Promise<void> {
  const skipped = (await invariants.steps(app, tree.root)).filter((step) => step.node === "publish");

  // guarantee: G6
  assert.equal(skipped.length, 1, `${tree.label}: publish node ${JSON.stringify(skipped)}`);
  // guarantee: G7
  assert.equal(skipped[0]?.state, "SKIPPED", `${tree.label}: publish node ${JSON.stringify(skipped)}`);
  // guarantee: G9
  assert.equal(
    await invariants.stepRunId(app, tree.root, "publish", prog.publish),
    undefined,
    `${tree.label}: publish made a run`,
  );
  const found = await app.step(tree.root, "publish", prog.publish);

  // guarantee: G20
  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind === "FOUND") {
    const outcome = found.value.outcome as
      | { readonly kind?: string; readonly reason?: { readonly kind?: string } }
      | undefined;

    // guarantee: G21
    assert.equal(outcome?.kind, "NOT_COMPLETED", JSON.stringify(found));
    // guarantee: R31p
    assert.equal(outcome?.reason?.kind, "NODE_SKIPPED", JSON.stringify(found));
  }
}

async function checkLineage(app: H.Perennial, url: string, prog: Program, tree: Tree): Promise<void> {
  const pairs: [invariants.AnyWorkflowRunRef, invariants.AnyWorkflowRunRef, string, unknown][] = [
    [tree.root, tree.transform, "transform", prog.transform],
    [tree.root, tree.load, "load", prog.load],
    [tree.transform, tree.normalize, "normalize", prog.normalize],
  ];

  for (const [parent, child, node, definition] of pairs) {
    const step = await (app.step as any).call(app, parent, node, definition);

    // guarantee: R42p
    assert.equal(step.kind, "FOUND", JSON.stringify(step));
    await invariants.checkOrigin(app, child, {
      kind: "SENT_BY_RUN",
      runId: parent.id,
      step: step.value.facts.number,
    });
  }

  const taskSpecs: [
    invariants.AnyWorkflowRunRef,
    number | string,
    unknown,
    string,
  ][] = [
    [tree.root, "extract", prog.extract, "extract"],
    [tree.transform, "clean", prog.clean, "clean"],
    [tree.normalize, "normalize_task", prog.normalizeTask, "normalize"],
    [tree.load, 1, prog.loadStep, "load"],
    [tree.root, "publish", prog.publish, "publish"],
  ];

  const taskRuns = new Map<string, invariants.AnyTaskRunRef>();

  for (const [parent, nodeId, definition, body] of taskSpecs) {
    const step = await (app.step as any).call(app, parent, nodeId, definition);

    // guarantee: R36p
    assert.equal(step.kind, "FOUND", `${tree.label} ${String(nodeId)}: ${JSON.stringify(step)}`);
    const facts = step.value.facts as H.StepFacts;

    if (facts.state === "SKIPPED") {
      // guarantee: G4
      assert.equal(
        await invariants.stepRunId(app, parent, nodeId, definition),
        undefined,
        `${tree.label} ${String(nodeId)}`,
      );
      continue;
    }

    // guarantee: G8
    assert.ok(
      facts.state === "ENDED" && facts.run.kind === "RUN",
      `${tree.label} ${String(nodeId)}: ${JSON.stringify(facts)}`,
    );

    if (!(facts.state === "ENDED" && facts.run.kind === "RUN")) {
      continue;
    }

    const taskRun = (definition as { ref(id: never): invariants.AnyTaskRunRef }).ref(facts.run.runId as never);

    await invariants.checkOrigin(app, taskRun, {
      kind: "SENT_BY_RUN",
      runId: parent.id,
      step: facts.number,
    });
    taskRuns.set(invariants.pairKey(body, tree.label), taskRun);
  }

  if (taskRuns.size > 0) {
    await helpers.checkAttemptsMatchLedger(app, url, taskRuns);
  }
}

async function checkStepsMatchEffects(app: H.Perennial, prog: Program, url: string, tree: Tree): Promise<void> {
  const entries: [invariants.AnyWorkflowRunRef, number | string, unknown, string][] = [
    [tree.root, "extract", prog.extract, "extract"],
    [tree.transform, "clean", prog.clean, "clean"],
    [tree.normalize, "normalize_task", prog.normalizeTask, "normalize"],
    [tree.load, 1, prog.loadStep, "load"],
  ];

  for (const [run, step, definition, effect] of entries) {
    await invariants.checkCompletedIffEffect(app, url, run, step, definition, { effect, key: tree.label });
  }
}

async function stoppedRun(
  app: H.Perennial,
  prog: Program,
  url: string,
  label: string,
  command: "cancel_stop" | "fail" | "deadline",
  deadline?: H.Duration,
): Promise<Tree> {
  const tree = await startPipeline(app, prog, url, label, deadline);

  if (command === "cancel_stop") {
    const applied = await (app.cancel as any).call(app, tree.root, {
      runningSteps: "STOP_RUNNING_STEPS",
      reason: "stop",
    });

    // guarantee: R38p
    assert.equal(applied.kind, "APPLIED", `${label}: cancel ${JSON.stringify(applied)}`);
  } else if (command === "fail") {
    const applied = await app.fail(tree.root, { runningSteps: "STOP_RUNNING_STEPS", reason: "fail" });

    // guarantee: X01p
    assert.equal(applied.kind, "APPLIED", `${label}: fail ${JSON.stringify(applied)}`);
  }

  await helpers.waitForEnd(app, tree.root, { bound: harness.STEP_BOUND });
  await openStageGates(url, label);

  return tree;
}

async function letFinishRun(app: H.Perennial, prog: Program, url: string, tree: Tree): Promise<Tree> {
  const applied = await (app.cancel as any).call(app, tree.root, {
    runningSteps: "LET_RUNNING_STEPS_FINISH",
    reason: "let finish",
  });

  // guarantee: X06p
  assert.equal(applied.kind, "APPLIED", `${tree.label}: cancel ${JSON.stringify(applied)}`);
  await waitState(
    app,
    tree.root,
    (state) => state.kind === "OPEN" && state.code === "ENDING",
    `${tree.label}: ENDING while steps run`,
  );

  for (const child of [tree.transform, tree.normalize, tree.load]) {
    await waitState(
      app,
      child,
      (state) => state.kind === "OPEN" && state.code === "ENDING",
      `${tree.label}: ENDING by parent before its gate opens`,
    );
  }

  const pausedEnding = await app.pause(tree.root, { reason: "pause of an ending run" });

  // guarantee: G7
  assert.ok(
    pausedEnding.kind === "NOT_APPLIED" && pausedEnding.reason.kind === "COMMAND_NOT_ALLOWED_IN_STATE",
    `${tree.label}: pause ending ${JSON.stringify(pausedEnding)}`,
  );
  const resumedEnding = await app.resume(tree.root, { reason: "resume of an ending run" });

  // guarantee: G7
  assert.ok(
    resumedEnding.kind === "NOT_APPLIED" && resumedEnding.reason.kind === "COMMAND_NOT_ALLOWED_IN_STATE",
    `${tree.label}: resume ending ${JSON.stringify(resumedEnding)}`,
  );

  const failedEnding = await app.fail(tree.root, {
    runningSteps: "STOP_RUNNING_STEPS",
    reason: "fail of an ending run",
  });

  // guarantee: R42p
  assert.ok(
    failedEnding.kind === "NOT_APPLIED" && failedEnding.reason.kind === "COMMAND_NOT_ALLOWED_IN_STATE",
    `${tree.label}: fail ending ${JSON.stringify(failedEnding)}`,
  );

  await openStageGates(url, tree.label);
  await helpers.waitForEnd(app, tree.root, { bound: harness.STEP_BOUND });

  return tree;
}

async function letFinishFailRun(app: H.Perennial, prog: Program, url: string, label: string): Promise<Tree> {
  const tree = await startPipeline(app, prog, url, label);

  const applied = await app.fail(tree.root, {
    runningSteps: "LET_RUNNING_STEPS_FINISH",
    reason: "let finish fail",
  });

  // guarantee: R42p
  assert.equal(applied.kind, "APPLIED", `${label}: fail ${JSON.stringify(applied)}`);
  const seen = await app.state(tree.root);

  // guarantee: R42p
  assert.ok(
    seen.kind === "FOUND" && seen.value.state.kind === "OPEN" && seen.value.state.code === "ENDING",
    `${label}: not ENDING while steps run: ${JSON.stringify(seen)}`,
  );
  const causesWhileEnding = await invariants.stateCauses(app, tree.root);

  // guarantee: R42p
  assert.ok(
    causesWhileEnding.includes("ENDING_BY_OPERATOR_FAIL"),
    `${label}: ${JSON.stringify(causesWhileEnding)}`,
  );

  // The end reaches each child after the root: a child whose gate opens before that completes.
  for (const child of [tree.transform, tree.normalize, tree.load]) {
    await waitState(
      app,
      child,
      (state) => state.kind === "OPEN" && state.code === "ENDING",
      `${label}: ENDING by parent before its gate opens`,
    );
  }

  await openStageGates(url, label);
  await helpers.waitForEnd(app, tree.root, { bound: harness.STEP_BOUND });

  return tree;
}

async function failPausedRun(app: H.Perennial, prog: Program, url: string, label: string): Promise<Tree> {
  const tree = await startPipeline(app, prog, url, label);
  const paused = await app.pause(tree.root, { reason: "pause before fail" });

  assert.equal(paused.kind, "APPLIED", `${label}: pause ${JSON.stringify(paused)}`);
  await waitState(
    app,
    tree.root,
    (state) => state.kind === "PAUSED" && state.pauseReason === "OPERATOR",
    `${label}: paused`,
  );

  const failed = await app.fail(tree.root, {
    runningSteps: "STOP_RUNNING_STEPS",
    reason: "fail paused run",
  });

  // guarantee: R42p
  assert.equal(failed.kind, "APPLIED", `${label}: fail ${JSON.stringify(failed)}`);
  await helpers.waitForEnd(app, tree.root, { bound: harness.STEP_BOUND });
  await openStageGates(url, label);

  return tree;
}

async function pausedRun(app: H.Perennial, prog: Program, url: string, label: string): Promise<Tree> {
  const tree = await startPipeline(app, prog, url, label);
  const already = await app.resume(tree.root, { reason: "resume of an active run" });

  assert.equal(already.kind, "ALREADY_IN_TARGET_STATE", `${label}: resume of an active run: ${JSON.stringify(already)}`);
  const paused = await app.pause(tree.root, { reason: "pause" });

  assert.equal(paused.kind, "APPLIED", `${label}: pause ${JSON.stringify(paused)}`);
  await waitState(
    app,
    tree.root,
    (state) => state.kind === "PAUSED" && state.pauseReason === "OPERATOR",
    `${label}: paused`,
  );
  const again = await app.pause(tree.root, { reason: "pause again" });

  assert.equal(again.kind, "ALREADY_IN_TARGET_STATE", `${label}: second pause ${JSON.stringify(again)}`);

  for (const child of [tree.transform, tree.load]) {
    await waitState(
      app,
      child,
      (state) => state.kind === "PAUSED" && state.pauseReason === "PARENT",
      `${label}: child paused by parent`,
    );
  }

  await openStageGates(url, label);
  await harness.waitUntil(
    async () => {
      const found = await app.step(tree.root, "extract", prog.extract);

      assert.equal(found.kind, "FOUND", JSON.stringify(found));

      return found.kind === "FOUND" && found.value.facts.state === "ENDED" ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: `${label}: the running step finished while paused` },
  );
  const state = await app.state(tree.root);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.ok(
      state.value.state.kind === "PAUSED" && state.value.state.pauseReason === "OPERATOR",
      JSON.stringify(state),
    );
  }

  const publish = (await invariants.steps(app, tree.root)).filter((step) => step.node === "publish");

  assert.equal(publish.length, 1, `${label}: publish while paused: ${JSON.stringify(publish)}`);
  assert.notEqual(publish[0]?.state, "ENDED", `${label}: publish while paused: ${JSON.stringify(publish)}`);
  assert.ok(
    !(await ledger.bodyStarts(url)).some((start) => start.body === "publish"),
    `${label}: publish started while paused`,
  );
  const resumed = await app.resume(tree.root, { reason: "resume" });

  assert.equal(resumed.kind, "APPLIED", `${label}: resume ${JSON.stringify(resumed)}`);

  return tree;
}

describe("CTL-01 pipeline graphs with child graphs and a child durable function under every run command", () => {
  for (const mode of MODES) {
    test(`ctl_01_pipeline_graphs_with_child_graphs_and_a_child_durable_function_under_every_run_command [${mode}]`, async () => {
      await harness.withScenario("ctl01_pipeline", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`pipeline:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const p2 = await stoppedRun(app, prog, url, "P2", "cancel_stop");
          const p3 = await letFinishRun(app, prog, url, await startPipeline(app, prog, url, "P3"));
          const p4 = await stoppedRun(app, prog, url, "P4", "fail");
          const p5 = await stoppedRun(app, prog, url, "P5", "deadline", P5_DEADLINE);
          const p6 = await letFinishFailRun(app, prog, url, "P6");
          const p7 = await failPausedRun(app, prog, url, "P7");
          const p1 = await pausedRun(app, prog, url, "P1");
          const end = await helpers.waitForEnd(app, p1.root, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { label: "P1" } }, JSON.stringify(end));
          await invariants.checkWorkflowEnd(app, p1.root, "COMPLETED", end);
          const p1Children: [invariants.AnyWorkflowRunRef, unknown][] = [[p1.root, end]];

          for (const [child, stage] of [[p1.transform, "clean"], [p1.normalize, "normalize"], [p1.load, "load"]] as const) {
            const done = await invariants.waitWorkflow(app, child, H.Duration.microseconds(0));

            assert.deepEqual(done, { kind: "COMPLETED", value: { stage, label: "P1" } }, JSON.stringify(done));
            await invariants.checkWorkflowEnd(app, child, "COMPLETED", done);
            p1Children.push([child, done]);
          }

          await helpers.checkFreshAppReads(prog.definitions, url, p1Children);

          for (const tree of [p2, p3]) {
            await invariants.checkWorkflowNotCompleted(app, tree.root, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");
          }

          await invariants.checkWorkflowNotCompleted(app, p4.root, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
          await invariants.checkWorkflowNotCompleted(app, p6.root, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
          await invariants.checkWorkflowNotCompleted(app, p7.root, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
          await invariants.checkWorkflowNotCompleted(app, p5.root, "DEADLINE_PASSED", "DEADLINE_PASSED", "WORKFLOW_RUN_DEADLINE_PASSED");

          for (const tree of [p2, p3, p4, p5, p6, p7]) {
            await checkChildrenCancelled(app, tree);
            await checkPublishNeverRan(app, prog, tree);
          }

          for (const tree of [p2, p4, p5, p7]) {
            for (const [run, step, definition] of [
              [tree.root, "extract", prog.extract],
              [tree.transform, "clean", prog.clean],
              [tree.normalize, "normalize_task", prog.normalizeTask],
              [tree.load, 1, prog.loadStep],
            ] as const) {
              const found = await (app.step as any).call(app, run, step, definition);

              assert.equal(found.kind, "FOUND", JSON.stringify(found));
              assert.equal(found.value.facts.state, "ENDED", JSON.stringify(found.value.facts));
              assert.equal(found.value.facts.end, "CANCELLED", `${tree.label} ${String(step)}: ${JSON.stringify(found.value.facts)}`);
            }
          }

          for (const [run, step, definition] of [p3, p6].flatMap((tree) => [
            [tree.root, "extract", prog.extract],
            [tree.transform, "clean", prog.clean],
            [tree.normalize, "normalize_task", prog.normalizeTask],
            [tree.load, 1, prog.loadStep],
          ] as const)) {
            const found = await (app.step as any).call(app, run, step, definition);

            assert.equal(found.kind, "FOUND", JSON.stringify(found));
            assert.equal(found.value.facts.state, "ENDED", JSON.stringify(found.value.facts));
            // guarantee: R42p
            assert.equal(found.value.facts.end, "COMPLETED", `${JSON.stringify(run)} ${String(step)}: ${JSON.stringify(found.value.facts)}`);
          }

          const pauseCycle = ["PAUSED_BY_OPERATOR", "RESUMED_BY_OPERATOR"];
          const causes = await invariants.stateCauses(app, p1.root);

          assert.deepEqual(
            causes.filter((cause) => pauseCycle.includes(cause)),
            pauseCycle,
            `P1 root state changes: ${JSON.stringify(causes)}`,
          );

          for (const child of [p1.transform, p1.normalize, p1.load]) {
            const childCauses = await invariants.stateCauses(app, child);
            const wanted = ["PAUSED_BY_PARENT", "RESUMED_BY_PARENT"];

            assert.deepEqual(
              childCauses.filter((cause) => wanted.includes(cause) || pauseCycle.includes(cause)),
              wanted,
              `P1 child state changes: ${JSON.stringify(childCauses)}`,
            );
          }

          for (const tree of [p2, p3, p4, p5]) {
            const rootCauses = await invariants.stateCauses(app, tree.root);

            assert.ok(
              !rootCauses.some((cause) => pauseCycle.includes(cause)),
              `${tree.label}: paused without a command: ${JSON.stringify(rootCauses)}`,
            );
          }

          // Pause and resume change state: no CommandAppliedEvent is written for a state-changing command.
          assert.deepEqual(
            invariants.eventsOf(await invariants.history(app, p1.root), "COMMAND_APPLIED_EVENT"),
            [],
            "P1 command events",
          );

          const publishStep = await app.step(p1.root, "publish", prog.publish);

          assert.equal(publishStep.kind, "FOUND", JSON.stringify(publishStep));

          if (publishStep.kind === "FOUND") {
            const number = publishStep.value.facts.number;
            const events = await invariants.history(app, p1.root);

            const resumedAt = events.findIndex(
              (entry) =>
                entry.event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT"
                && entry.event.cause === "RESUMED_BY_OPERATOR",
            );

            assert.ok(resumedAt >= 0, "no resume state change");
            events.forEach((entry, index) => {
              if (
                entry.event.kind === "STEP_RECORDED_EVENT"
                && entry.event.step === number
                && entry.event.state === "STARTED"
              ) {
                assert.ok(index > resumedAt, `P1: publish started at event ${String(index)}, before the resume at ${String(resumedAt)}`);
              }
            });
          }

          const p1History = await invariants.history(app, p1.root);
          const p1EndedEntry = p1History.find((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT");

          assert.ok(p1EndedEntry !== undefined, "no WorkflowRunEndedEvent in P1 history");

          const late = await (app.cancel as any).call(app, p1.root, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "after the end",
          });

          assert.equal(late.kind, "NOT_APPLIED", JSON.stringify(late));
          assert.equal(late.reason?.kind, "RUN_ALREADY_ENDED", JSON.stringify(late));
          // guarantee: W3
          assert.equal(late.reason?.end, "COMPLETED", JSON.stringify(late));
          // guarantee: R31p
          // guarantee: W3
          assert.equal(late.reason?.endedAt?.epochMicroseconds, p1EndedEntry.at.epochMicroseconds, JSON.stringify(late));

          const latePause = await app.pause(p1.root, { reason: "pause after end" });

          // guarantee: G7
          assert.ok(
            latePause.kind === "NOT_APPLIED"
              && latePause.reason.kind === "RUN_ALREADY_ENDED"
              && latePause.reason.end === "COMPLETED",
            JSON.stringify(latePause),
          );
          const lateResume = await app.resume(p1.root, { reason: "resume after end" });

          // guarantee: G7
          assert.ok(
            lateResume.kind === "NOT_APPLIED"
              && lateResume.reason.kind === "RUN_ALREADY_ENDED"
              && lateResume.reason.end === "COMPLETED",
            JSON.stringify(lateResume),
          );

          const lateCancelFailed = await app.cancel(p4.root, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "cancel failed run",
          });

          // guarantee: W3
          assert.ok(
            lateCancelFailed.kind === "NOT_APPLIED"
              && lateCancelFailed.reason.kind === "RUN_ALREADY_ENDED"
              && lateCancelFailed.reason.end === "FAILED",
            JSON.stringify(lateCancelFailed),
          );

          const lateCancelDeadline = await app.cancel(p5.root, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "cancel deadline run",
          });

          // guarantee: W3
          assert.ok(
            lateCancelDeadline.kind === "NOT_APPLIED"
              && lateCancelDeadline.reason.kind === "RUN_ALREADY_ENDED"
              && lateCancelDeadline.reason.end === "DEADLINE_PASSED",
            JSON.stringify(lateCancelDeadline),
          );

          const lateCancelCancelled = await app.cancel(p2.root, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "cancel cancelled run",
          });

          // guarantee: W3
          assert.ok(
            lateCancelCancelled.kind === "NOT_APPLIED"
              && lateCancelCancelled.reason.kind === "RUN_ALREADY_ENDED"
              && lateCancelCancelled.reason.end === "CANCELLED",
            JSON.stringify(lateCancelCancelled),
          );

          await invariants.checkEffectsOnce(url, {
            extract: new Set(["P1", "P3", "P6"]),
            clean: new Set(["P1", "P3", "P6"]),
            normalize: new Set(["P1", "P3", "P6"]),
            load: new Set(["P1", "P3", "P6"]),
            publish: new Set(["P1"]),
          });

          const expectedStarts: Record<string, number> = {};

          for (const stage of STAGES) {
            for (const label of ["P1", "P2", "P3", "P4", "P5", "P6", "P7"]) {
              expectedStarts[invariants.pairKey(stage, label)] = 1;
            }
          }

          expectedStarts[invariants.pairKey("publish", "P1")] = 1;
          await invariants.checkBodyStarts(url, expectedStarts);

          for (const tree of [p1, p2, p3, p4, p5, p6, p7]) {
            await checkStepsMatchEffects(app, prog, url, tree);
            await checkLineage(app, url, prog, tree);
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 360_000);
  }
});
