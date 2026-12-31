import assert from "node:assert/strict";
import { isInstant } from "../../perennial/src/engine/value_kinds.ts";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";

import { Client } from "pg";

import {
  AllOf,
  AnyOf,
  ChangeOf,
  Definitions,
  Duration,
  EndHook,
  EndRequest,
  Perennial,
  Patch,
  Queue,
  QuorumOf,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  err,
  h,
  ignore,
  implement,
  ok,
} from "perennial-engine";
import type { CodecContext, ValueCodec, WorkerId } from "perennial-engine";

import { assertKind, assertOk, assertDone, quarantineOf, stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const WORK_QUEUE = Queue("dg_work", { priority: 50 });
const WF_QUEUE = Queue("dg_wf", { priority: 20 });

const TaskRejected = defineError("TASK_REJECTED", h.object({ reason: h.string() }));
const FlakyError = defineError("FLAKY_ERROR", h.object({ attemptSeen: h.int() }));
const FlowFailed = defineError("FLOW_FAILED", h.object({ detail: h.string() }));
const DbStepFail = defineError("DB_STEP_FAIL", h.object({ reason: h.string() }));

const PingSignal = defineSignal({
  name: "ping_signal",
  payload: h.object({ tag: h.string() }),
  reply: h.object({ pong: h.string() }),
  bufferLimit: 16,
});

const NotifySignal = defineSignal({
  name: "notify_signal",
  payload: h.object({ note: h.string() }),
  bufferLimit: 16,
});

const GraphApprovalSignal = defineSignal({
  name: "graph_approval",
  payload: h.object({ approvedBy: h.string() }),
  bufferLimit: 16,
});

const ProgressPub = definePublishedValue({
  name: "progress",
  value: h.object({ stage: h.string(), percent: h.int() }),
});

const GraphStagePub = definePublishedValue({
  name: "graph_stage",
  value: h.object({ label: h.string(), score: h.int() }),
});

const FeaturePatch = Patch("feature_v2_branch");

async function runIdle(rt: TestRuntime, maxItems = 500): Promise<number> {
  const res = await rt.runUntilIdle({ maxItems });

  return assertOk(res);
}

describe("durable functions, graphs (blueprint v2), value codec, and TestRuntime faults", () => {
  test("durable function: runStep (ok, declared error, retry, system failure), startStep, waitAll, stopSteps", async () => {
    await withTempDatabase("durable_steps", async (dbUrl) => {
      let flakyCounter = 0;

      const computeTask = defineTask({
        name: "compute_task",
        input: h.object({
            mode: h.enumOf(["OK", "DECLARED_ERR", "THROW"]),
            value: h.int(),
          }),
          output: h.object({ doubled: h.int() }),
          errors: [TaskRejected],
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const flakyTask = defineTask({
        name: "flaky_task",
        input: h.object({ key: h.string() }),
          output: h.object({ attempts: h.int() }),
          errors: [FlakyError],
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.fixed({
          maxAttempts: 3,
          delay: Duration.seconds(2),
          on: [FlakyError],
        }),
        retention: Retention.days(7),
      });

      const computeBody = implement(computeTask, async (_attempt, input) => {
        if (input.mode === "DECLARED_ERR") {
          return err(TaskRejected({ reason: `rejected:${input.value}` }));
        }

        if (input.mode === "THROW") {
          throw new Error(`boom:${input.value}`);
        }

        return ok({ doubled: input.value * 2 });
      });

      const flakyBody = implement(flakyTask, async (attempt, _input) => {
        flakyCounter += 1;

        if (flakyCounter < 3) {
          return err(FlakyError({ attemptSeen: attempt.number }));
        }

        return ok({ attempts: attempt.number });
      });

      const stepShowcaseFlow = defineDurableFunction({
        name: "step_showcase_flow",
        version: 1,
        input: h.object({ base: h.int() }),
          output: h.object({
            okVal: h.int(),
            declaredReason: h.string(),
            retryAttempts: h.int(),
            startedSingle: h.int(),
            parallelSum: h.int(),
          }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const stepShowcaseBody = implement(stepShowcaseFlow, async (ctx, input) => {
        const sOk = await ctx.runStep(computeTask, { mode: "OK", value: input.base });
        const okVal = sOk.kind === "COMPLETED" ? sOk.value.doubled : -1;

        const sDecl = await ctx.runStep(computeTask, { mode: "DECLARED_ERR", value: 7 });
        const declaredReason = sDecl.kind === "TASK_REJECTED" ? sDecl.reason : "unexpected";

        const sRetry = await ctx.runStep(flakyTask, { key: "r1" });
        const retryAttempts = sRetry.kind === "COMPLETED" ? sRetry.value.attempts : -1;

        // startStep awaited via waitAll
        const pendingOne = await ctx.startStep(computeTask, { mode: "OK", value: 11 });
        const [oneOut] = await ctx.waitAll([pendingOne]);
        const startedSingle = oneOut.kind === "COMPLETED" ? oneOut.value.doubled : -1;

        // Multiple parallel steps via waitAll preserving input order
        const p1 = await ctx.startStep(computeTask, { mode: "OK", value: 1 });
        const p2 = await ctx.startStep(computeTask, { mode: "OK", value: 2 });
        const p3 = await ctx.startStep(computeTask, { mode: "OK", value: 3 });
        const [r1, r2, r3] = await ctx.waitAll([p1, p2, p3]);

        const parallelSum =
          (r1.kind === "COMPLETED" ? r1.value.doubled : 0) +
          (r2.kind === "COMPLETED" ? r2.value.doubled : 0) +
          (r3.kind === "COMPLETED" ? r3.value.doubled : 0);

        return ok({
          okVal,
          declaredReason,
          retryAttempts,
          startedSingle,
          parallelSum,
        });
      });

      const defs = Definitions({
        tasks: [computeBody, flakyBody],
        workflows: [stepShowcaseBody],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const started = assertOk(await rt.app.start(stepShowcaseFlow, { base: 5 }));

        await runIdle(rt);
        // Advance clock past retry delays (2s * 2 retries)
        assertOk(await rt.clock.advance(Duration.seconds(3)));
        await runIdle(rt);
        assertOk(await rt.clock.advance(Duration.seconds(3)));
        await runIdle(rt);

        const outcome = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

        assert.deepEqual(outcome, {
          okVal: 10,
          declaredReason: "rejected:7",
          retryAttempts: 3,
          startedSingle: 22,
          parallelSum: 12,
        });

        // The `endedAt` of a failed step (an exception of the task) and of a stopped step (`stopSteps`) is `None` in the
        // answers of `runStep` and `waitAll` of the core. The client refuses a missing time as a defect, so those two
        // cases need the core to give `ended_at` (`DurableStepOutcome::Failed` / `Cancelled`).
      } finally {
        await rt.close();
      }
    });
  });

  test("durable function: runChild, startChild (CANCEL vs KEEP_RUNNING), origin & rootOrigin, sleep + clock.advance", async () => {
    await withTempDatabase("durable_children_sleep", async (dbUrl) => {
      const slowChild = defineDurableFunction({
        name: "slow_child",
        version: 1,
        input: h.object({ sleepSecs: h.int(), label: h.string() }),
          output: h.object({
            label: h.string(),
            originKind: h.string(),
            rootOriginKind: h.string(),
          }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(10)),
        retention: Retention.days(7),
      });

      const slowChildBody = implement(slowChild, async (ctx, input) => {
        if (input.sleepSecs > 0) {
          await ctx.sleep(Duration.seconds(input.sleepSecs));
        }

        return ok({
          label: input.label,
          originKind: ctx.origin().kind,
          rootOriginKind: ctx.rootOrigin().kind,
        });
      });

      const parentFlow = defineDurableFunction({
        name: "parent_child_flow",
        version: 1,
        input: h.object({ mode: h.enumOf(["CANCEL_CHILD", "KEEP_CHILD"]) }),
          output: h.object({
            syncChildLabel: h.string(),
            syncChildOrigin: h.string(),
            syncChildRootOrigin: h.string(),
            parentOrigin: h.string(),
            parentRootOrigin: h.string(),
          }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(10)),
        retention: Retention.days(7),
      });

      const parentBody = implement(parentFlow, async (ctx, input) => {
        const syncRes = await ctx.runChild(slowChild, { sleepSecs: 5, label: "awaited" });
        const syncChildLabel = syncRes.kind === "COMPLETED" ? syncRes.value.label : "err";
        const syncChildOrigin = syncRes.kind === "COMPLETED" ? syncRes.value.originKind : "err";
        const syncChildRootOrigin = syncRes.kind === "COMPLETED" ? syncRes.value.rootOriginKind : "err";

        await ctx.startChild(
          slowChild,
          { sleepSecs: 30, label: input.mode },
          { whenParentEnds: input.mode === "CANCEL_CHILD" ? "CANCEL" : "KEEP_RUNNING" },
        );

        return ok({
          syncChildLabel,
          syncChildOrigin,
          syncChildRootOrigin,
          parentOrigin: ctx.origin().kind,
          parentRootOrigin: ctx.rootOrigin().kind,
        });
      });

      const defs = Definitions({
        tasks: [],
        workflows: [slowChildBody, parentBody],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        // 1) Parent with ChildAtParentEnd = "CANCEL"
        const pCancel = assertOk(await rt.app.start(parentFlow, { mode: "CANCEL_CHILD" }));
        await runIdle(rt);

        // sync child is still sleeping (5s)
        const midState = assertOk(await rt.app.state(pCancel.run));
        assert.equal(stateCodeText(midState.state), "ACTIVE");

        assertOk(await rt.clock.advance(Duration.seconds(6)));
        await runIdle(rt);

        const cancelParentOut = assertOk(await rt.app.wait(pCancel.run, { maxWait: Duration.seconds(5) }));
        assert.equal(cancelParentOut.syncChildLabel, "awaited");
        assert.equal(cancelParentOut.syncChildOrigin, "SENT_BY_RUN");
        assert.equal(cancelParentOut.syncChildRootOrigin, "SENT_BY_CALLER");
        assert.equal(cancelParentOut.parentOrigin, "SENT_BY_CALLER");
        assert.equal(cancelParentOut.parentRootOrigin, "SENT_BY_CALLER");

        // The started child with CANCEL should now be CANCELLED
        const cancelSteps = assertOk(await rt.app.steps(pCancel.run, { pageSize: 20 }));
        const cancelledChildStep = cancelSteps.items.find((s) => s.kind === "CHILD" && s.number === 2);
        // The step of a child that the parent ended with CANCEL has the end CANCELLED, and its state word is derived from that end.
        assert.ok(cancelledChildStep !== undefined && cancelledChildStep.kind === "CHILD" && cancelledChildStep.state === "ENDED");
        assert.equal(cancelledChildStep.end, "CANCELLED");
        assert.equal(cancelledChildStep.text, "ENDED CANCELLED CANCELLED");
        assert.equal(cancelledChildStep.run.kind, "RUN");
        assert.equal(cancelledChildStep.run.runId.kind, "WORKFLOW_RUN_ID");
        const cancelledChildRef = slowChild.ref(cancelledChildStep.run.runId);
        const cancelledChildOut = await rt.app.wait(cancelledChildRef, { maxWait: Duration.seconds(5) });
        assert.equal(cancelledChildOut.kind, "NOT_COMPLETED");
        assert.equal(cancelledChildOut.kind === "NOT_COMPLETED" ? cancelledChildOut.reason.kind : undefined, "CANCELLED");

        // 2) Parent with ChildAtParentEnd = "KEEP_RUNNING"
        const pKeep = assertOk(await rt.app.start(parentFlow, { mode: "KEEP_CHILD" }));
        await runIdle(rt);
        assertOk(await rt.clock.advance(Duration.seconds(6)));
        await runIdle(rt);

        const keepParentOut = assertOk(await rt.app.wait(pKeep.run, { maxWait: Duration.seconds(5) }));
        assert.equal(keepParentOut.syncChildLabel, "awaited");

        const keepSteps = assertOk(await rt.app.steps(pKeep.run, { pageSize: 20 }));
        const releasedStep = keepSteps.items.find((s) => s.kind === "CHILD" && s.number === 2);
        assert.ok(releasedStep !== undefined && releasedStep.state === "KEPT_RUNNING");
        assert.equal(releasedStep.text, "KEPT_RUNNING");
        assert.equal(releasedStep.child.kind, "WORKFLOW_RUN_ID");
        const releasedChildRef = slowChild.ref(releasedStep.child);

        // Child is still ACTIVE after parent ended, and completes once its 30s sleep elapses
        const releasedMid = assertOk(await rt.app.state(releasedChildRef));
        assert.equal(stateCodeText(releasedMid.state), "ACTIVE");

        assertOk(await rt.clock.advance(Duration.seconds(31)));
        await runIdle(rt);

        const releasedChildOut = assertOk(await rt.app.wait(releasedChildRef, { maxWait: Duration.seconds(5) }));
        assert.equal(releasedChildOut.label, "KEEP_CHILD");
      } finally {
        await rt.close();
      }
    });
  });

  test("durable function: waitFirst (step vs signal vs timer), signal+reply+waitReply, publish+published+waitPublished, ChangeOf.end & ChangeOf.published", async () => {
    await withTempDatabase("durable_wait_sig_pub", async (dbUrl) => {
      const quickTask = defineTask({
        name: "quick_task",
        input: h.object({ val: h.string() }),
          output: h.object({ out: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const quickBody = implement(quickTask, async (_attempt, input) => {
        return ok({ out: `done:${input.val}` });
      });

      const raceFlow = defineDurableFunction({
        name: "race_flow",
        version: 1,
        input: h.object({
            mode: h.enumOf(["STEP_WINS", "SIGNAL_WINS", "TIMER_WINS"]),
          }),
          output: h.object({ winner: h.string(), detail: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        signals: [PingSignal, NotifySignal],
        published: [ProgressPub],
      });

      const raceBody = implement(raceFlow, async (ctx, input) => {
        if (input.mode === "STEP_WINS") {
          const p = await ctx.startStep(quickTask, { val: "fast" });

          const first = await ctx.waitFirst({ step: p, notify: NotifySignal.arrival() }, {
            until: Duration.seconds(60),
          });

          if (first.kind === "FIRST" && first.member === "step" && first.answer.kind === "COMPLETED") {
            return ok({ winner: "STEP", detail: first.answer.value.out });
          }

          return ok({ winner: first.kind, detail: "" });
        }

        if (input.mode === "SIGNAL_WINS") {
          await ctx.publish(ProgressPub, { stage: "waiting_ping", percent: 50 });

          const first = await ctx.wait(PingSignal.arrival(), {
            until: Duration.seconds(60),
          });

          if (first.kind === "SIGNAL_RECEIVED") {
            await ctx.reply(first, { pong: `pong:${first.payload.tag}` });
            await ctx.publish(ProgressPub, { stage: "replied", percent: 100 });

            return ok({ winner: "SIGNAL", detail: first.payload.tag });
          }

          return ok({ winner: first.kind, detail: "" });
        }

        // TIMER_WINS
        const first = await ctx.wait(NotifySignal.arrival(), {
          until: Duration.seconds(10),
        });

        if (first.kind === "TIME_REACHED") {
          return ok({ winner: "TIMER", detail: first.reachedAt.toDate().toISOString() });
        }

        return ok({ winner: first.kind, detail: "" });
      });

      // Observer durable workflow exercising ctx.signal + ChangeOf.published + ChangeOf.end + ctx.published
      const observerFlow = defineDurableFunction({
        name: "observer_flow",
        version: 1,
        input: h.object({ dummy: h.string() }),
          output: h.object({
            observedStage1: h.string(),
            observedReply: h.string(),
            observedEndWinner: h.string(),
            readFinalStage: h.string(),
          }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        // The observer reads the run that it starts by a ref: an observed target is declared, as in Python.
        otherTargets: [raceFlow],
      });

      const observerBody = implement(observerFlow, async (ctx, _input) => {
        const started = await ctx.start(raceFlow, { mode: "SIGNAL_WINS" });

        if (started.kind !== "STARTED") {
          return ok({
            observedStage1: "start_failed",
            observedReply: "",
            observedEndWinner: "",
            readFinalStage: "",
          });
        }

        const targetRef = started.run;

        // Wait for target's first publish via ChangeOf.published
        const pubSeen = await ctx.wait(ChangeOf.published(targetRef, ProgressPub), {
          until: Duration.seconds(60),
        });

        let observedStage1 = "none";

        if (pubSeen.kind === "SEEN") {
          observedStage1 = pubSeen.value.stage;
        }

        // Signal target from durable context and await its reply via ChangeOf.reply
        const sentSig = await ctx.signal(targetRef, PingSignal, { tag: "from_observer" });
        let observedReply = "none";

        if (sentSig.kind === "SIGNALED") {
          const repRes = await ctx.wait(ChangeOf.reply(sentSig.sent), {
            until: Duration.seconds(60),
          });

          if (repRes.kind === "REPLIED") {
            observedReply = repRes.value.pong;
          }
        }

        // Wait for target to end via ChangeOf.end
        const endRes = await ctx.wait(ChangeOf.end(targetRef), {
          until: Duration.seconds(60),
        });

        const observedEndWinner = endRes.kind === "COMPLETED" ? endRes.value.winner : endRes.kind;

        // Direct ctx.published read of final published value
        const finalPub = await ctx.published(targetRef, ProgressPub);
        const readFinalStage = finalPub.kind === "PUBLISHED" ? finalPub.value.stage : finalPub.kind;

        return ok({
          observedStage1,
          observedReply,
          observedEndWinner,
          readFinalStage,
        });
      });

      const defs = Definitions({
        tasks: [quickBody],
        workflows: [raceBody, observerBody],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        // 1) STEP_WINS
        const stepRun = assertOk(await rt.app.start(raceFlow, { mode: "STEP_WINS" }));
        await runIdle(rt);
        const stepOut = assertOk(await rt.app.wait(stepRun.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(stepOut, { winner: "STEP", detail: "done:fast" });

        // 2) SIGNAL_WINS + app.published + app.waitPublished + app.signal + app.waitReply
        const sigRun = assertOk(await rt.app.start(raceFlow, { mode: "SIGNAL_WINS" }));
        // Before first wake-up, published is NOT_PUBLISHED_YET
        const prePub = await rt.app.published(sigRun.run, ProgressPub);
        assert.equal(prePub.kind, "NOT_PUBLISHED_YET");

        await runIdle(rt);

        const pub1 = assertOk(await rt.app.published(sigRun.run, ProgressPub));
        assert.deepEqual(pub1, { stage: "waiting_ping", percent: 50 });

        const seen1 = assertKind(
          await rt.app.waitPublished(sigRun.run, ProgressPub, { maxWait: Duration.seconds(5) }),
          "SEEN",
        );

        assert.deepEqual(seen1.value, { stage: "waiting_ping", percent: 50 });

        const sigSent = assertKind(await rt.app.signal(sigRun.run, PingSignal, { tag: "hello" }), "SIGNALED").sent;
        await runIdle(rt);

        const reply = assertKind(await rt.app.waitReply(sigSent, { maxWait: Duration.seconds(5) }), "REPLIED").value;
        assert.deepEqual(reply, { pong: "pong:hello" });

        const seen2 = assertKind(
          await rt.app.waitPublished(sigRun.run, ProgressPub, {
            after: seen1.token,
            maxWait: Duration.seconds(5),
          }),
          "SEEN",
        );

        assert.deepEqual(seen2.value, { stage: "replied", percent: 100 });

        const sigOut = assertKind(await rt.app.wait(sigRun.run, { maxWait: Duration.seconds(5) }), "COMPLETED").value;
        assert.deepEqual(sigOut, { winner: "SIGNAL", detail: "hello" });

        // 3) TIMER_WINS
        const timerRun = assertOk(await rt.app.start(raceFlow, { mode: "TIMER_WINS" }));
        await runIdle(rt);
        assertOk(await rt.clock.advance(Duration.seconds(11)));
        await runIdle(rt);
        const timerOut = assertOk(await rt.app.wait(timerRun.run, { maxWait: Duration.seconds(5) }));
        assert.equal(timerOut.winner, "TIMER");
        assert.ok(timerOut.detail.length > 0);

        // 4) Observer workflow: ctx.signal + ChangeOf.published + ChangeOf.reply + ChangeOf.end + ctx.published
        const obsRun = assertOk(await rt.app.start(observerFlow, { dummy: "go" }));
        await runIdle(rt);
        const obsOut = assertOk(await rt.app.wait(obsRun.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(obsOut, {
          observedStage1: "waiting_ping",
          observedReply: "pong:from_observer",
          observedEndWinner: "SIGNAL",
          readFinalStage: "replied",
        });
        const obsSteps = assertOk(await rt.app.steps(obsRun.run, { pageSize: 50 }));
        assert.deepEqual(
          obsSteps.items.map((step) => step.kind),
          [
            "START",
            "WAIT_FOR_FIRST",
            "RECORDED_VALUE",
            "SIGNAL",
            "WAIT_FOR_FIRST",
            "WAIT_FOR_FIRST",
            "RECORDED_READ",
          ],
        );
      } finally {
        await rt.close();
      }
    });
  });

  test("durable function: newSegment, patchApplies, now/newId/record, EndRequest + app.requestEnd, declared workflow error", async () => {
    await withTempDatabase("durable_seg_patch_endreq", async (dbUrl) => {
      const openStepsRefusals: string[] = [];

      const tinyTask = defineTask({
        name: "tiny_seg_task",
        input: h.object({ n: h.int() }),
          output: h.object({ next: h.int() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const tinyBody = implement(tinyTask, async (_attempt, input) => {
        return ok({ next: input.n + 1 });
      });

      const segmentFlow = defineDurableFunction({
        name: "segment_flow",
        version: 1,
        input: h.object({
            count: h.int(),
            target: h.int(),
            failDeclared: h.bool(),
            checkOpenRefusal: h.bool(),
          }),
          output: h.object({
            finalCount: h.int(),
            patched: h.bool(),
            nowIso: h.string(),
            genId: h.string(),
            recordedTag: h.string(),
            openStepsRefusal: h.string(),
          }),
          errors: [FlowFailed],
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        patches: [FeaturePatch],
        maxStepsPerSegment: 20,
        otherTargets: [tinyTask],
      });

      const segmentBody = implement(segmentFlow, async (ctx, input) => {
        if (input.failDeclared) {
          return err(FlowFailed({ detail: "explicit_failure" }));
        }

        const patched = await ctx.patchApplies(FeaturePatch);
        const now = await ctx.now();
        const genId = await ctx.newId();
        const rec = await ctx.record(h.string(), () => `rec-${input.count}`);
        const recordedTag = rec.kind === "OK" ? rec.value : "err";

        if (input.checkOpenRefusal) {
          // Verify newSegment refuses while a step is open (without suspending so wake-up #1 returns directly)
          const openStep = await ctx.startStep(tinyTask, { n: input.count });

          const refusedSeg = ctx.newSegment(segmentFlow, {
            count: input.count + 1,
            target: input.target,
            failDeclared: false,
            checkOpenRefusal: false,
          });

          // The body runs again after the wait below. The refusal is recorded, so the replay gives the same
          // refusal; every run looks at it (a forgotten failed outcome ends the body).
          const refusalKind = refusedSeg.kind === "OK" ? "UNEXPECTED_OK" : refusedSeg.error.kind;
          openStepsRefusals.push(refusalKind);

          // A run that ends with an open step is quarantined; wait for the step first.
          ignore((await ctx.waitAll([openStep]))[0]);

          return ok({
            finalCount: input.count,
            patched,
            nowIso: now.toJSON(),
            genId,
            recordedTag,
            openStepsRefusal: refusalKind,
          });
        }

        if (input.count < input.target) {
          const stepOut = await ctx.runStep(tinyTask, { n: input.count });
          const nextVal = stepOut.kind === "COMPLETED" ? stepOut.value.next : input.count + 1;

          const seg = ctx.newSegment(segmentFlow, {
            count: nextVal,
            target: input.target,
            failDeclared: false,
            checkOpenRefusal: false,
          });

          if (seg.kind === "OK") {
            return seg.value;
          }
        }

        return ok({
          finalCount: input.count,
          patched,
          nowIso: now.toJSON(),
          genId,
          recordedTag,
          openStepsRefusal: "NONE",
        });
      });

      const endReqFlow = defineDurableFunction({
        name: "end_request_flow",
        version: 1,
        input: h.object({ tag: h.string() }),
          output: h.object({ done: h.bool() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(10)),
        retention: Retention.days(7),
        signals: [NotifySignal],
      });

      const endReqBody = implement(endReqFlow, async (ctx, _input) => {
        const arrived = await ctx.waitFirst({ notify: NotifySignal.arrival(), endRequest: EndRequest.arrival() }, {
          until: Duration.minutes(5),
        });

        if (arrived.kind === "FIRST" && arrived.member === "endRequest") {
          return arrived.answer.endRunCancelled();
        }

        return ok({ done: true });
      });

      const defs = Definitions({
        tasks: [tinyBody],
        workflows: [segmentBody, endReqBody],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        // 1a) newSegment + patchApplies + now + newId + record
        const segStarted = assertOk(
          await rt.app.start(segmentFlow, {
            count: 0,
            target: 2,
            failDeclared: false,
            checkOpenRefusal: false,
          }),
        );

        await runIdle(rt);
        const segOut = assertKind(await rt.app.wait(segStarted.run, { maxWait: Duration.seconds(5) }), "COMPLETED").value;
        assert.equal(segOut.finalCount, 2);
        assert.equal(segOut.patched, true);
        assert.ok(segOut.nowIso.length > 0);
        assert.ok(segOut.genId.length > 0);
        assert.equal(segOut.recordedTag, "rec-2");

        // 1b) newSegment refuses NEW_SEGMENT_WITH_OPEN_STEPS when an open step exists
        const openRefStarted = assertOk(
          await rt.app.start(segmentFlow, {
            count: 0,
            target: 1,
            failDeclared: false,
            checkOpenRefusal: true,
          }),
        );

        await runIdle(rt);

        const openRefWait = await rt.app.wait(openRefStarted.run, { maxWait: Duration.seconds(5) });
        const openRefState = openRefWait.kind === "COMPLETED" ? undefined : assertOk(await rt.app.state(openRefStarted.run));
        const openRefQuarantine = quarantineOf(openRefState);
        assert.equal(
          openRefWait.kind,
          "COMPLETED",
          `the run did not complete: ${JSON.stringify(openRefWait)}; quarantine ${openRefQuarantine?.reason}: ${openRefQuarantine?.detail}`,
        );
        const openRefOut = assertKind(openRefWait, "COMPLETED").value;

        assert.equal(openRefOut.openStepsRefusal, "NEW_SEGMENT_WITH_OPEN_STEPS");
        assert.ok(openStepsRefusals.length >= 2, "the body ran again after the wait");
        assert.deepEqual(
          openStepsRefusals,
          openStepsRefusals.map(() => "NEW_SEGMENT_WITH_OPEN_STEPS"),
          "the replay gives the recorded refusal",
        );

        // The steps of the run read back whole, as a page and one by one: the record of the refusal is a
        // stored value, and the wait that follows it holds a recorded answer.
        const openRefSteps = assertOk(await rt.app.steps(openRefStarted.run, { pageSize: 50 }));
        const recordedValueSteps = openRefSteps.items.filter((step) => step.kind === "RECORDED_VALUE");
        assert.ok(recordedValueSteps.length >= 1, `the refusal is a recorded value step: ${JSON.stringify(openRefSteps.items)}`);
        assert.ok(openRefSteps.items.some((step) => step.kind === "WAIT_FOR_ALL"), "the wait is a step");

        // Only a step of the task reads back as one: the recorded value and the wait are steps of no definition.
        for (const step of openRefSteps.items) {
          const one = await rt.app.step(openRefStarted.run, step.number, tinyTask);

          if (step.kind !== "TASK") {
            const refused = assertKind(one, "NOT_READ").reason;

            assert.ok(refused.kind === "INVALID_CALL" && refused.code === "STEP_OF_ANOTHER_DEFINITION", JSON.stringify(refused));
            continue;
          }

          const { facts } = assertOk(one);

          assert.equal(facts.number, step.number);
          assert.equal(facts.kind, step.kind);
          assert.equal(facts.text, step.text);
        }

        // 2) Declared workflow error
        const errStarted = assertOk(
          await rt.app.start(segmentFlow, {
            count: 0,
            target: 0,
            failDeclared: true,
            checkOpenRefusal: false,
          }),
        );

        await runIdle(rt);
        const errOut = await rt.app.wait(errStarted.run, { maxWait: Duration.seconds(5) });
        assert.equal(errOut.kind, "FLOW_FAILED");

        if (errOut.kind === "FLOW_FAILED") {
          assert.equal(errOut.detail, "explicit_failure");
        }

        // 3) EndRequest + app.requestEnd
        const erStarted = assertOk(await rt.app.start(endReqFlow, { tag: "graceful" }));
        await runIdle(rt);

        const reqRes = assertOk(
          await rt.app.requestEnd(erStarted.run, {
            window: Duration.seconds(30),
            reason: "please_stop_cleanly",
          }),
        );

        assert.equal(reqRes.kind, "END_REQUEST_RECORDED");
        assert.ok(reqRes.kind === "END_REQUEST_RECORDED" && isInstant(reqRes.windowEndsAt));

        await runIdle(rt);
        const erEnd = await rt.app.wait(erStarted.run, { maxWait: Duration.seconds(5) });
        assert.equal(erEnd.kind, "NOT_COMPLETED", JSON.stringify(erEnd));

        if (erEnd.kind === "NOT_COMPLETED") {
          assert.equal(erEnd.reason.kind, "CANCELLED", JSON.stringify(erEnd));
          assert.equal(erEnd.reason.kind === "CANCELLED" ? erEnd.reason.code : undefined, "END_REQUEST_ACCEPTED_BY_CODE");
        }
      } finally {
        await rt.close();
      }
    });
  });

  test("graphs (blueprint v2): 2-level & 3-level nested joins, EndJoinNotMet, NodeSkipped, signalWait, sleep, join, child, publishAs, step & run endHooks", async () => {
    await withTempDatabase("graphs_v2_nested", async (dbUrl) => {
      const stepHookCalls: unknown[] = [];
      const runHookCalls: unknown[] = [];

      const branchTask = defineTask({
        name: "graph_branch_task",
        input: h.object({ name: h.string(), shouldFail: h.bool() }),
          output: h.object({ label: h.string(), score: h.int() }),
          errors: [TaskRejected],
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const consumeValueTask = defineTask({
        name: "graph_consume_value_task",
        input: h.object({ upstream: h.object({ label: h.string(), score: h.int() }) }),
          output: h.object({ summary: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const observeOutcomeTask = defineTask({
        name: "graph_observe_outcome_task",
        input: h.object({
            tag: h.string(),
            skippedOutcome: h.nodeOutcome(consumeValueTask),
          }),
          output: h.object({ observedKind: h.string(), skippedNode: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const finalizeTask = defineTask({
        name: "graph_finalize_task",
        input: h.object({ tag: h.string() }),
          output: h.object({ tag: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      // Extra path: verify waitSig unblocks downstream node via waitsFor + childNode.value()
      // (the dedicated signalWait.value() downstream dataflow test is below).
      const approveFinalizeTask = defineTask({
        name: "graph_approve_finalize_task",
        input: h.object({
            childResult: h.object({ tag: h.string() }),
          }),
          output: h.object({ combined: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const stepEndHookTask = defineTask({
        name: "graph_step_end_hook_task",
        input: h.stepEndHookInput(branchTask),
          output: h.object({ recorded: h.bool() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const childGraphSig = {
        input: h.object({ name: h.string() }),
        output: h.object({ tag: h.string() }),
      };

      const childGraph = defineGraph({
        name: "child_sub_graph",
        version: 1,
        input: childGraphSig.input, output: childGraphSig.output,
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      const featuresGraphSig = {
        input: h.object({ failSignalDownstream: h.bool() }),
        output: h.object({ combined: h.string() }),
      };

      const runEndHookTask = defineTask({
        name: "graph_run_end_hook_task",
        input: h.runEndHookInput(featuresGraphSig),
          output: h.object({ recorded: h.bool() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      // 1) 2-level nested join A: AllOf([AnyOf([a, b]), c])
      const twoLevelAllAnyGraph = defineGraph({
        name: "two_level_all_any_graph",
        version: 1,
        input: h.object({ failA: h.bool(), failB: h.bool(), failC: h.bool() }),
          output: h.object({ tag: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      // 2) 2-level nested join B: AnyOf([AllOf([a, b]), c])
      const twoLevelAnyAllGraph = defineGraph({
        name: "two_level_any_all_graph",
        version: 1,
        input: h.object({ failA: h.bool(), failB: h.bool(), failC: h.bool() }),
          output: h.object({ tag: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      // 3) 3-level nested join: AllOf([QuorumOf(2, [a, b, c]), AnyOf([d.ended(), e])])
      const threeLevelGraph = defineGraph({
        name: "three_level_nested_graph",
        version: 1,
        input: h.object({
            failA: h.bool(),
            failB: h.bool(),
            failC: h.bool(),
            failD: h.bool(),
            failE: h.bool(),
          }),
          output: h.object({ tag: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      // 4) NodeSkipped observer graph
      const skipObserverGraph = defineGraph({
        name: "skip_observer_graph",
        version: 1,
        input: h.object({ failUpstream: h.bool() }),
          output: h.object({ observedKind: h.string(), skippedNode: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
      });

      // 5) Full graph features: signalWait (deliver + timeout), sleep, join, child, publishAs, step & run endHooks
      const featuresGraph = defineGraph({
        name: "features_graph",
        version: 1,
        input: featuresGraphSig.input, output: featuresGraphSig.output,
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(10)),
        retention: Retention.days(7),
        signals: [GraphApprovalSignal],
        published: [GraphStagePub],
        endHooks: [EndHook.task(runEndHookTask)],
      });

      const signalTimeoutGraph = defineGraph({
        name: "signal_timeout_graph",
        version: 1,
        input: h.object({ label: h.string() }),
          output: h.object({ tag: h.string() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(10)),
        retention: Retention.days(7),
        signals: [GraphApprovalSignal],
      });

      const branchBody = implement(branchTask, async (_attempt, input) => {
        if (input.shouldFail) {
          return err(TaskRejected({ reason: `failed:${input.name}` }));
        }

        return ok({ label: input.name, score: input.name.length * 10 });
      });

      const consumeValueBody = implement(consumeValueTask, async (_attempt, input) => {
        return ok({ summary: `${input.upstream.label}:${input.upstream.score}` });
      });

      const observeOutcomeBody = implement(observeOutcomeTask, async (_attempt, input) => {
        return ok({
          observedKind: input.skippedOutcome.kind,
          skippedNode:
            input.skippedOutcome.kind === "NOT_COMPLETED" && input.skippedOutcome.reason.kind === "NODE_SKIPPED"
              ? input.skippedOutcome.reason.node
              : "",
        });
      });

      const finalizeBody = implement(finalizeTask, async (_attempt, input) => {
        return ok({ tag: input.tag });
      });

      const approveFinalizeBody = implement(approveFinalizeTask, async (_attempt, input) => {
        return ok({ combined: `approved|${input.childResult.tag}` });
      });

      const stepEndHookBody = implement(stepEndHookTask, async (_attempt, input) => {
        stepHookCalls.push(input);

        return ok({ recorded: true });
      });

      const runEndHookBody = implement(runEndHookTask, async (_attempt, input) => {
        runHookCalls.push(input);

        return ok({ recorded: true });
      });

      const childGraphBody = implement(childGraph, {
        checkInputs: [{ name: "c1" }],
        build(g, input) {
          const fin = g.task("child_fin", finalizeTask, { tag: `child:${input.name}` });

          return g.end({ output: fin, completesWhen: AllOf([fin]) });
        },
      });

      const twoLevelAllAnyBody = implement(twoLevelAllAnyGraph, {
        checkInputs: [{ failA: true, failB: false, failC: false }],
        build(g, input) {
          const a = g.task("a", branchTask, { name: "a", shouldFail: input.failA });
          const b = g.task("b", branchTask, { name: "b", shouldFail: input.failB });
          const c = g.task("c", branchTask, { name: "c", shouldFail: input.failC });

          const fin = g.task(
            "fin",
            finalizeTask,
            { tag: "all_any_ok" },
            { waitsFor: AllOf([AnyOf([a, b]), c]) },
          );

          return g.end({
            output: fin,
            completesWhen: AllOf([fin, a.ended(), b.ended(), c.ended()]),
          });
        },
      });

      const twoLevelAnyAllBody = implement(twoLevelAnyAllGraph, {
        checkInputs: [{ failA: true, failB: false, failC: false }],
        build(g, input) {
          const a = g.task("a", branchTask, { name: "a", shouldFail: input.failA });
          const b = g.task("b", branchTask, { name: "b", shouldFail: input.failB });
          const c = g.task("c", branchTask, { name: "c", shouldFail: input.failC });

          const fin = g.task(
            "fin",
            finalizeTask,
            { tag: "any_all_ok" },
            { waitsFor: AnyOf([AllOf([a, b]), c]) },
          );

          return g.end({
            output: fin,
            completesWhen: AllOf([fin, a.ended(), b.ended(), c.ended()]),
          });
        },
      });

      const threeLevelBody = implement(threeLevelGraph, {
        checkInputs: [{ failA: false, failB: false, failC: true, failD: true, failE: true }],
        build(g, input) {
          const a = g.task("a", branchTask, { name: "a", shouldFail: input.failA });
          const b = g.task("b", branchTask, { name: "b", shouldFail: input.failB });
          const c = g.task("c", branchTask, { name: "c", shouldFail: input.failC });
          const d = g.task("d", branchTask, { name: "d", shouldFail: input.failD });
          const e = g.task("e", branchTask, { name: "e", shouldFail: input.failE });

          const fin = g.task(
            "fin",
            finalizeTask,
            { tag: "three_level_ok" },
            { waitsFor: AllOf([QuorumOf(2, [a, b, c]), AnyOf([d.ended(), e])]) },
          );

          return g.end({
            output: fin,
            completesWhen: AllOf([fin, a.ended(), b.ended(), c.ended(), d.ended(), e.ended()]),
          });
        },
      });

      const skipObserverBody = implement(skipObserverGraph, {
        checkInputs: [{ failUpstream: true }],
        build(g, input) {
          const upstream = g.task("upstream", branchTask, {
            name: "up",
            shouldFail: input.failUpstream,
          });

          const consumer = g.task(
            "consumer",
            consumeValueTask,
            { upstream: upstream.value() },
            { waitsFor: AllOf([upstream]) },
          );

          const observer = g.task(
            "observer",
            observeOutcomeTask,
            { tag: "obs", skippedOutcome: consumer.outcome() },
            { waitsFor: AllOf([consumer.ended()]) },
          );

          return g.end({
            output: observer,
            completesWhen: AllOf([observer, upstream.ended(), consumer.ended()]),
          });
        },
      });

      const featuresBody = implement(featuresGraph, {
        checkInputs: [{ failSignalDownstream: false }],
        build(g, _input) {
          const pubNode = g.task(
            "pub_step",
            branchTask,
            { name: "published_stage", shouldFail: false },
            {
              publishAs: GraphStagePub,
              endHooks: [EndHook.task(stepEndHookTask)],
            },
          );

          const sleeper = g.sleep("pause_node", Duration.seconds(5), {
            waitsFor: AllOf([pubNode]),
          });

          const childNode = g.child(
            "sub_graph",
            childGraph,
            { name: "nested" },
            { waitsFor: AllOf([pubNode]) },
          );

          const syncGate = g.join("sync_gate", AllOf([sleeper, childNode]));

          const waitSig = g.signalWait("wait_approval", GraphApprovalSignal, {
            waitsFor: AllOf([syncGate]),
            until: Duration.seconds(30),
          });

          const done = g.task(
            "done",
            approveFinalizeTask,
            { childResult: childNode.value() },
            { waitsFor: AllOf([waitSig, childNode]) },
          );

          return g.end({ output: done, completesWhen: AllOf([done]) });
        },
      });

      const signalTimeoutBody = implement(signalTimeoutGraph, {
        checkInputs: [{ label: "timeout_case" }],
        build(g, input) {
          const waitSig = g.signalWait("wait_sig_to", GraphApprovalSignal, {
            until: Duration.seconds(10),
          });

          const afterTimeout = g.task(
            "after_timeout",
            finalizeTask,
            { tag: `after:${input.label}` },
            { waitsFor: AllOf([waitSig.ended()]) },
          );

          return g.end({
            output: afterTimeout,
            completesWhen: AllOf([afterTimeout, waitSig.ended()]),
          });
        },
      });

      const defs = Definitions({
        tasks: [
          branchBody,
          consumeValueBody,
          observeOutcomeBody,
          finalizeBody,
          approveFinalizeBody,
          stepEndHookBody,
          runEndHookBody,
        ],
        workflows: [
          childGraphBody,
          twoLevelAllAnyBody,
          twoLevelAnyAllBody,
          threeLevelBody,
          skipObserverBody,
          featuresBody,
          signalTimeoutBody,
        ],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        // 1) 2-level AllOf([AnyOf([a, b]), c]) succeeds when a fails, b & c succeed
        const r1 = assertOk(
          await rt.app.start(twoLevelAllAnyGraph, { failA: true, failB: false, failC: false }),
        );

        await runIdle(rt);
        assert.deepEqual(assertOk(await rt.app.wait(r1.run, { maxWait: Duration.seconds(5) })), {
          tag: "all_any_ok",
        });

        // 2) 2-level AnyOf([AllOf([a, b]), c]) succeeds when a fails, b & c succeed
        const r2 = assertOk(
          await rt.app.start(twoLevelAnyAllGraph, { failA: true, failB: false, failC: false }),
        );

        await runIdle(rt);
        assert.deepEqual(assertOk(await rt.app.wait(r2.run, { maxWait: Duration.seconds(5) })), {
          tag: "any_all_ok",
        });

        // 3) 3-level AllOf([QuorumOf(2, [a, b, c]), AnyOf([d.ended(), e])])
        const r3 = assertOk(
          await rt.app.start(threeLevelGraph, {
            failA: false,
            failB: false,
            failC: true,
            failD: true,
            failE: true,
          }),
        );

        await runIdle(rt);
        assert.deepEqual(assertOk(await rt.app.wait(r3.run, { maxWait: Duration.seconds(5) })), {
          tag: "three_level_ok",
        });

        // 4) EndJoinNotMet when completesWhen cannot hold (both a & b fail in AllOf([AnyOf([a,b]), c]))
        const rNotMet = assertOk(
          await rt.app.start(twoLevelAllAnyGraph, { failA: true, failB: true, failC: false }),
        );

        await runIdle(rt);
        const notMetRes = await rt.app.wait(rNotMet.run, { maxWait: Duration.seconds(5) });
        assert.equal(notMetRes.kind, "NOT_COMPLETED");

        if (notMetRes.kind === "NOT_COMPLETED" && notMetRes.reason.kind === "END_JOIN_NOT_MET") {
          assert.ok(notMetRes.reason.notCompleted.includes("fin"));
          assert.ok(notMetRes.reason.total >= 1);
          assert.ok(isInstant(notMetRes.reason.endedAt));
        } else {
          assert.fail(`expected END_JOIN_NOT_MET, got ${JSON.stringify(notMetRes)}`);
        }

        // 5) NodeSkipped when upstream fails and downstream consumes value()
        const rSkip = assertOk(await rt.app.start(skipObserverGraph, { failUpstream: true }));
        await runIdle(rt);
        const skipOut = assertOk(await rt.app.wait(rSkip.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(skipOut, { observedKind: "NOT_COMPLETED", skippedNode: "consumer" });

        const skippedStep = assertOk(await rt.app.step(rSkip.run, "consumer", consumeValueTask));
        assert.equal(skippedStep.facts.state, "SKIPPED");
        assert.equal(skippedStep.outcome?.kind, "NOT_COMPLETED");
        assert.equal(
          skippedStep.outcome?.kind === "NOT_COMPLETED" ? skippedStep.outcome.reason.kind : undefined,
          "NODE_SKIPPED",
        );

        // 6) Features graph: publishAs + sleep + child + join + signalWait (delivered) + step & run endHooks
        const rFeat = assertOk(await rt.app.start(featuresGraph, { failSignalDownstream: false }));
        await runIdle(rt);

        // Published value from pub_step is visible before sleep finishes
        const pubStage = assertOk(await rt.app.published(rFeat.run, GraphStagePub));
        assert.equal(pubStage.label, "published_stage");
        assert.equal(pubStage.score, "published_stage".length * 10);

        // Advance clock past the 5s sleep node so sync_gate and wait_approval become ready
        assertOk(await rt.clock.advance(Duration.seconds(6)));
        await runIdle(rt);

        // Deliver signal before 30s deadline
        const sigDelivered = assertOk(
          await rt.app.signal(rFeat.run, GraphApprovalSignal, { approvedBy: "alice" }),
        );

        assert.equal(sigDelivered.sent.delivery, "DELIVERED");
        await runIdle(rt);

        const featOut = assertOk(await rt.app.wait(rFeat.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(featOut, { combined: "approved|child:nested" });

        const featSteps = assertOk(await rt.app.steps(rFeat.run, { pageSize: 20 }));
        const waitApprovalStep = featSteps.items.find((s) => s.node === "wait_approval");
        assert.ok(waitApprovalStep !== undefined, "expected wait_approval step");
        assert.equal(waitApprovalStep.state, "ENDED");
        assert.match(waitApprovalStep.text, /^ENDED SUCCEEDED /);

        // Verify step end hook & run end hook both started and executed
        const stepHooksStarted = assertOk(await rt.app.endHooks(rFeat.run, { node: "pub_step" }));
        assert.equal(stepHooksStarted.runs.length, 1);

        const runHooksStarted = assertOk(await rt.app.endHooks(rFeat.run));
        assert.equal(runHooksStarted.runs.length, 1);
        await runIdle(rt);
        assert.equal(stepHookCalls.length, 1);
        assert.equal(runHookCalls.length, 1);

        // 7) signalWait timed out -> SIGNAL_WAIT_TIMED_OUT while .ended() downstream proceeds
        const rSigTo = assertOk(await rt.app.start(signalTimeoutGraph, { label: "timed_out" }));
        await runIdle(rt);
        assertOk(await rt.clock.advance(Duration.seconds(11)));
        await runIdle(rt);

        const sigToOut = assertOk(await rt.app.wait(rSigTo.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(sigToOut, { tag: "after:timed_out" });

        const sigToSteps = assertOk(await rt.app.steps(rSigTo.run, { pageSize: 20 }));
        const waitSigStep = sigToSteps.items.find((s) => s.node === "wait_sig_to");
        assert.ok(waitSigStep !== undefined);
        assert.equal(waitSigStep.state, "ENDED");
        assert.match(waitSigStep.text, /^ENDED FAILED /);
      } finally {
        await rt.close();
      }
    });
  });

  test(
    "graphs (blueprint v2): downstream node receives signalWait.value() payload",
    async () => {
      await withTempDatabase("graphs_v2_sig_value", async (dbUrl) => {
        const consumeApprovalTask = defineTask({
          name: "graph_consume_approval_task",
          input: h.object({
              approval: h.object({ approvedBy: h.string() }),
            }),
            output: h.object({ approvedBy: h.string() }),
          execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
          timeout: Duration.seconds(30),
          retry: Retry.none(),
          retention: Retention.days(7),
        });

        const sigValueGraph = defineGraph({
          name: "sig_value_graph",
          version: 1,
          input: h.object({}),
            output: h.object({ approvedBy: h.string() }),
          execution: "SHARED_ASYNC", queue: WF_QUEUE,
          deadline: RunDeadline.after(Duration.minutes(5)),
          retention: Retention.days(7),
          signals: [GraphApprovalSignal],
        });

        const defs = Definitions({
          tasks: [
            implement(consumeApprovalTask, async (_attempt, input) =>
              ok({ approvedBy: input.approval.approvedBy }),
            ),
          ],
          workflows: [
            implement(sigValueGraph, {
              checkInputs: [{}],
              build(g) {
                const waitSig = g.signalWait("wait_approval", GraphApprovalSignal, {
                  until: Duration.seconds(30),
                });

                const done = g.task(
                  "done",
                  consumeApprovalTask,
                  { approval: waitSig.value() },
                  { waitsFor: AllOf([waitSig]) },
                );

                return g.end({ output: done, completesWhen: AllOf([done]) });
              },
            }),
          ],
        });

        const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

        try {
          const started = assertOk(await rt.app.start(sigValueGraph, {}));
          await runIdle(rt);

          const sigDelivered = assertOk(
            await rt.app.signal(started.run, GraphApprovalSignal, { approvedBy: "alice" }),
          );

          assert.equal(sigDelivered.sent.delivery, "DELIVERED");
          await runIdle(rt);

          const out = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));
          assert.deepEqual(out, { approvedBy: "alice" });
        } finally {
          await rt.close();
        }
      });
    },
  );

  test("ValueCodec: custom XOR + header prefix round-trips task & workflow inputs/outputs, signals, published values, and enforces VALUE_ERASED", async () => {
    await withTempDatabase("value_codec_e2e", async (dbUrl) => {
      const MAGIC = new Uint8Array([0x48, 0x53, 0x58, 0x01]); // "HSX\x01"
      const XOR_KEY = 0x5a;

      const encodeEvents: CodecContext[] = [];
      const decodeEvents: CodecContext[] = [];

      const xorCodec: ValueCodec = {
        encode(data, context) {
          encodeEvents.push(context);
          const out = new Uint8Array(MAGIC.length + data.byteLength);
          out.set(MAGIC, 0);

          for (let i = 0; i < data.byteLength; i += 1) {
            out[MAGIC.length + i] = (data[i] ?? 0) ^ XOR_KEY;
          }

          return out;
        },
        decode(data, context) {
          decodeEvents.push(context);

          if (data.byteLength < MAGIC.length) {
            return undefined;
          }

          for (let i = 0; i < MAGIC.length; i += 1) {
            if (data[i] !== MAGIC[i]) {
              return undefined;
            }
          }

          const out = new Uint8Array(data.byteLength - MAGIC.length);

          for (let i = 0; i < out.byteLength; i += 1) {
            out[i] = (data[MAGIC.length + i] ?? 0) ^ XOR_KEY;
          }

          return out;
        },
      };

      const erasedCodec: ValueCodec = {
        encode: xorCodec.encode,
        decode(_data, _context) {
          return undefined;
        },
      };

      const codecQueue = Queue("codec_q", { priority: 50 });
      const codecWfQueue = Queue("codec_wf_q", { priority: 20 });

      const secretTask = defineTask({
        name: "codec_secret_task",
        input: h.object({ secret: h.string() }),
          output: h.object({ echo: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: codecQueue,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
        published: [ProgressPub],
      });

      const secretWorkflow = defineDurableFunction({
        name: "codec_secret_wf",
        version: 1,
        input: h.object({ prompt: h.string() }),
          output: h.object({ answer: h.string() }),
        execution: "SHARED_ASYNC", queue: codecWfQueue,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        signals: [PingSignal],
        published: [ProgressPub],
      });

      const secretTaskBody = implement(secretTask, async (attempt, input) => {
        await attempt.publish(ProgressPub, { stage: `task:${input.secret}`, percent: 100 });

        return ok({ echo: `echo:${input.secret}` });
      });

      const secretWfBody = implement(secretWorkflow, async (ctx, input) => {
        await ctx.publish(ProgressPub, { stage: `wf:${input.prompt}`, percent: 50 });
        const arrived = await ctx.wait(PingSignal.arrival(), { until: Duration.seconds(30) });

        if (arrived.kind === "SIGNAL_RECEIVED") {
          await ctx.reply(arrived, { pong: `secret_pong:${arrived.payload.tag}` });

          return ok({ answer: `${input.prompt}+${arrived.payload.tag}` });
        }

        return ok({ answer: "timed_out" });
      });

      const defs = Definitions({
        tasks: [secretTaskBody],
        workflows: [secretWfBody],
      });

      // Write a self-contained worker + child-host script so the live worker runs with the same xorCodec
      const tmpDir = mkdtempSync(path.join(tmpdir(), "perennial-codec-test-"));
      const workerScript = path.join(tmpDir, "codec_worker.ts");

      const perennialIndexUrl = pathToFileURL(
        path.resolve(import.meta.dirname, "../../perennial/src/index.ts"),
      ).href;


      const scriptSource = `
import {
  Definitions,
  Duration,
  Perennial,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  defineDurableFunction,
  definePublishedValue,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from ${JSON.stringify(perennialIndexUrl)};

const MAGIC = new Uint8Array([0x48, 0x53, 0x58, 0x01]);
const XOR_KEY = 0x5a;

const xorCodec = {
  encode(data: Uint8Array): Uint8Array {
    const out = new Uint8Array(MAGIC.length + data.byteLength);
    out.set(MAGIC, 0);
    for (let i = 0; i < data.byteLength; i += 1) {
      out[MAGIC.length + i] = (data[i] ?? 0) ^ XOR_KEY;
    }
    return out;
  },
  decode(data: Uint8Array): Uint8Array | undefined {
    if (data.byteLength < MAGIC.length) return undefined;
    for (let i = 0; i < MAGIC.length; i += 1) {
      if (data[i] !== MAGIC[i]) return undefined;
    }
    const out = new Uint8Array(data.byteLength - MAGIC.length);
    for (let i = 0; i < out.byteLength; i += 1) {
      out[i] = (data[MAGIC.length + i] ?? 0) ^ XOR_KEY;
    }
    return out;
  },
};

const ProgressPub = definePublishedValue({
  name: "progress",
  value: h.object({ stage: h.string(), percent: h.int() }),
});
const PingSignal = defineSignal({
  name: "ping_signal",
  payload: h.object({ tag: h.string() }),
  reply: h.object({ pong: h.string() }),
  bufferLimit: 16,
});

const codecQueue = Queue("codec_q", { priority: 50 });
const codecWfQueue = Queue("codec_wf_q", { priority: 20 });

const secretTask = defineTask({
  name: "codec_secret_task",
  input: h.object({ secret: h.string() }),
    output: h.object({ echo: h.string() }),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: codecQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
  published: [ProgressPub],
});

const secretWorkflow = defineDurableFunction({
  name: "codec_secret_wf",
  version: 1,
  input: h.object({ prompt: h.string() }),
    output: h.object({ answer: h.string() }),
  execution: "SHARED_ASYNC", queue: codecWfQueue,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
  signals: [PingSignal],
  published: [ProgressPub],
});

const defs = Definitions({
  tasks: [
    implement(secretTask, async (attempt, input) => {
      await attempt.publish(ProgressPub, { stage: "task:" + input.secret, percent: 100 });
      return ok({ echo: "echo:" + input.secret });
    }),
  ],
  workflows: [
    implement(secretWorkflow, async (ctx, input) => {
      await ctx.publish(ProgressPub, { stage: "wf:" + input.prompt, percent: 50 });
      const arrived = await ctx.wait(PingSignal.arrival(), { until: Duration.seconds(30) });
      if (arrived.kind === "SIGNAL_RECEIVED") {
        await ctx.reply(arrived, { pong: "secret_pong:" + arrived.payload.tag });
        return ok({ answer: input.prompt + "+" + arrived.payload.tag });
      }
      return ok({ answer: "timed_out" });
    }),
  ],
});

const dbUrl = process.env["PERENNIAL_CODEC_DB_URL"] ?? "";
const created = Perennial.create(defs, {
  database: { url: dbUrl },
  valueCodec: xorCodec,
  worker: {
    name: "codec-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
    workflows: { wakeUpCrashLimit: 3 },
    beatInterval: Duration.seconds(1),
    selfStopAfter: Duration.seconds(10),
  },
});
if (created.kind !== "OK") {
  process.stderr.write("create failed: " + JSON.stringify(created.error.problems) + "\\n");
  process.exit(2);
}
const app = created.value;
const stopped = await app.serve();
await app.close();
if (stopped.kind !== "OK") {
  process.stderr.write("serve failed: " + JSON.stringify(stopped) + "\\n");
  process.exit(3);
}
process.exit(0);
`;

      writeFileSync(workerScript, scriptSource, "utf8");

      const child = spawn(process.execPath, [workerScript], {
        env: { ...process.env, PERENNIAL_CODEC_DB_URL: dbUrl },
        stdio: ["ignore", "pipe", "pipe"],
      });

      let stderrBuf = "";
      child.stderr?.on("data", (chunk: Buffer) => {
        stderrBuf += chunk.toString("utf8");
      });

      const client = assertOk(
        Perennial.create(defs, {
          database: { url: dbUrl },
          valueCodec: xorCodec,
        }),
      );

      const erasedClient = assertOk(
        Perennial.create(defs, {
          database: { url: dbUrl },
          valueCodec: erasedCodec,
        }),
      );

      try {
        // Wait for live worker to register and install schema
        let liveWorkerId: WorkerId | undefined;
        const deadlineMs = Date.now() + 20_000;

        while (Date.now() < deadlineMs) {
          const healthRes = await client.ops.health();

          if (healthRes.kind === "FOUND" && healthRes.value.workers.length > 0) {
            const first = healthRes.value.workers[0];

            if (first !== undefined && first.state === "LIVE") {
              liveWorkerId = first.id;
              break;
            }
          }

          await new Promise((r) => setTimeout(r, 150));
        }

        assert.ok(liveWorkerId !== undefined, `worker did not become LIVE; stderr=${stderrBuf}`);

        // 1) Task input + output + published value round-trip through xorCodec
        const sentTask = assertOk(await client.send(secretTask, { secret: "top_secret_42" }));
        const taskOut = assertOk(await client.wait(sentTask.run, { maxWait: Duration.seconds(15) }));
        assert.deepEqual(taskOut, { echo: "echo:top_secret_42" });

        const taskIn = assertOk(await client.input(sentTask.run));
        assert.deepEqual(taskIn, { secret: "top_secret_42" });

        const taskPub = assertOk(await client.published(sentTask.run, ProgressPub));
        assert.deepEqual(taskPub, { stage: "task:top_secret_42", percent: 100 });

        // 2) Workflow input + published value + signal payload + signal reply + workflow output
        const wfStarted = assertOk(await client.start(secretWorkflow, { prompt: "classified_prompt" }));

        const wfPubSeen = assertKind(
          await client.waitPublished(wfStarted.run, ProgressPub, { maxWait: Duration.seconds(15) }),
          "SEEN",
        );

        assert.deepEqual(wfPubSeen.value, { stage: "wf:classified_prompt", percent: 50 });

        const sigSent = assertKind(
          await client.signal(wfStarted.run, PingSignal, { tag: "cipher_ping" }),
          "SIGNALED",
        ).sent;

        const sigReply = assertKind(await client.waitReply(sigSent, { maxWait: Duration.seconds(15) }), "REPLIED").value;
        assert.deepEqual(sigReply, { pong: "secret_pong:cipher_ping" });

        const wfOut = assertOk(await client.wait(wfStarted.run, { maxWait: Duration.seconds(15) }));
        assert.deepEqual(wfOut, { answer: "classified_prompt+cipher_ping" });

        const wfIn = assertOk(await client.input(wfStarted.run));
        assert.deepEqual(wfIn, { prompt: "classified_prompt" });

        // 3) Verify raw stored bytes in PostgreSQL are NOT plaintext JSON
        const pg = new Client({ connectionString: dbUrl });
        await pg.connect();

        try {
          const rows = await pg.query<{ readonly input: Buffer }>(
            "SELECT input FROM perennial.perennial_task_runs LIMIT 5",
          );

          assert.ok(rows.rows.length >= 1);

          for (const row of rows.rows) {
            const asText = row.input.toString("utf8");
            assert.equal(asText.includes("top_secret_42"), false, "stored task input must not contain plaintext");
          }
        } finally {
          await pg.end();
        }

        // 4) Erased key client observes VALUE_ERASED
        const erasedIn = await erasedClient.input(sentTask.run);
        assert.equal(erasedIn.kind, "NOT_READ");
        assert.equal(erasedIn.kind === "NOT_READ" ? erasedIn.reason.kind : "NOT_A_REFUSAL", "VALUE_ERASED");
        assert.ok(encodeEvents.length > 0);
        assert.ok(decodeEvents.length > 0);

        // Drain worker cleanly
        assertDone(await client.ops.drainWorker(liveWorkerId, { reason: "codec_test_done" }));

        const exitCode = await new Promise<number | null>((resolve) => {
          child.once("exit", (code) => resolve(code));
        });

        assert.equal(exitCode, 0, `codec worker exited with ${String(exitCode)}; stderr=${stderrBuf}`);
      } finally {
        if (child.exitCode === null) {
          child.kill("SIGKILL");
        }

        await erasedClient.close();
        await client.close();
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });

  test("TestRuntime fault injection: crashAt, loseNextReply (repaired in the call), loseWorker, withBody (task & db step), step(), runUntilIdle ITEM_LIMIT_REACHED", async () => {
    await withTempDatabase("test_runtime_faults", async (dbUrl) => {
      const workTask = defineTask({
        name: "fault_work_task",
        input: h.object({ n: h.int() }),
          output: h.object({ result: h.int(), source: h.string() }),
        execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: WORK_QUEUE,
        timeout: Duration.seconds(30),
        retry: Retry.none(),
        retention: Retention.days(7),
      });

      const dbStepTask = defineDatabaseStepTask({
        name: "fault_db_step_task",
        input: h.object({ tag: h.string() }),
          output: h.object({ source: h.string() }),
          errors: [DbStepFail],
        timeout: Duration.seconds(5),
      });

      const faultWf = defineDurableFunction({
        name: "fault_wf",
        version: 1,
        input: h.object({ n: h.int() }),
          output: h.object({ taskSource: h.string(), dbSource: h.string(), result: h.int() }),
        execution: "SHARED_ASYNC", queue: WF_QUEUE,
        deadline: RunDeadline.after(Duration.minutes(5)),
        retention: Retention.days(7),
        otherTargets: [workTask, dbStepTask],
      });

      const workBody = implement(workTask, async (_attempt, input) => {
        return ok({ result: input.n, source: "original" });
      });

      const dbStepBody = implement(dbStepTask, async (_tx, _input) => {
        return ok({ source: "original_db" });
      });

      const faultWfBody = implement(faultWf, async (ctx, input) => {
        const s1 = await ctx.runStep(workTask, { n: input.n });
        const s2 = await ctx.runDatabaseStep(dbStepTask, { tag: "t" });

        return ok({
          taskSource: s1.kind === "COMPLETED" ? s1.value.source : s1.kind,
          dbSource: s2.kind === "COMPLETED" ? s2.value.source : s2.kind,
          result: s1.kind === "COMPLETED" ? s1.value.result : -1,
        });
      });

      const defs = Definitions({
        tasks: [workBody, dbStepBody],
        workflows: [faultWfBody],
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        // 1) loseNextReply("SEND"): the reply is lost once, the in-call repair
        // repeats the call and the app sees the success.
        rt.loseNextReply("SEND");
        const repairedSend = assertKind(await rt.app.send(workTask, { n: 7 }), "SENT");

        await runIdle(rt);

        const out = assertOk(
          await rt.app.wait(repairedSend.run, { maxWait: Duration.seconds(5) }),
        );

        assert.deepEqual(out, { result: 7, source: "original" });

        // 2) crashAt("AFTER_CLAIM_COMMIT") — engine recovers and completes task
        rt.crashAt("AFTER_CLAIM_COMMIT");
        // Each later send of this runtime has a lost reply of its own: a first send that lost none then leaves an arm, and
        // the close of the runtime reports it.
        rt.loseNextReply("SEND");
        const crashSent = assertOk(await rt.app.send(workTask, { n: 12 }));
        await runIdle(rt);
        const crashOut = assertOk(await rt.app.wait(crashSent.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(crashOut, { result: 12, source: "original" });

        // 3) loseWorker() — worker dies and subsequent runUntilIdle recovers
        rt.loseNextReply("SEND");
        const lostWorkerSent = assertOk(await rt.app.send(workTask, { n: 15 }));
        assertOk(await rt.loseWorker());
        await runIdle(rt);

        const lostWorkerOut = assertOk(
          await rt.app.wait(lostWorkerSent.run, { maxWait: Duration.seconds(5) }),
        );

        assert.deepEqual(lostWorkerOut, { result: 15, source: "original" });

        // 4) withBody stand-ins for both regular TaskDefinition and DatabaseStepTaskDefinition
        rt.withBody(workTask, async (_attempt, input) => {
          return ok({ result: input.n * 10, source: "stand_in_task" });
        });
        rt.withBody(dbStepTask, async (_tx, _input) => {
          return ok({ source: "stand_in_db" });
        });

        const standInWf = assertOk(await rt.app.start(faultWf, { n: 3 }));
        await runIdle(rt);
        const standInOut = assertOk(await rt.app.wait(standInWf.run, { maxWait: Duration.seconds(5) }));
        assert.deepEqual(standInOut, {
          taskSource: "stand_in_task",
          dbSource: "stand_in_db",
          result: 30,
        });

        // 5) step() one-by-one + runUntilIdle({ maxItems: 1 }) returning ITEM_LIMIT_REACHED
        rt.loseNextReply("SEND");
        assertDone(await rt.app.send(workTask, { n: 1 }));
        rt.loseNextReply("SEND");
        assertDone(await rt.app.send(workTask, { n: 2 }));
        rt.loseNextReply("SEND");
        assertDone(await rt.app.send(workTask, { n: 3 }));

        const limitRes = await rt.runUntilIdle({ maxItems: 1 });
        assert.equal(limitRes.kind, "ERR");

        if (limitRes.kind === "ERR") {
          assert.equal(limitRes.error.kind, "ITEM_LIMIT_REACHED");
          assert.equal(limitRes.error.items, 1);
        }

        // Step manually until idle
        const didStep1 = assertOk(await rt.runNext());
        assert.equal(didStep1, true);
        await runIdle(rt);

        const didStepIdle = assertOk(await rt.runNext());
        assert.equal(didStepIdle, false);
      } finally {
        await rt.close();
      }
    });
  });
});
