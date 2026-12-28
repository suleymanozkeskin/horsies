// Scenario CTL-05 parked steps: a claimed step, a waiting step and a retry-due step across a pause and resume.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as ps from "./programs/parked_step.ts";

const STEP_BOUND = harness.STEP_BOUND;

async function waitStepTaskRef<E>(
  app: H.Perennial,
  run: H.DurableRunRef<ps.ClaimIn, ps.StepDone, never>,
  definition: H.TaskDefinition<ps.ClaimIn, ps.StepDone, E>,
  what: string,
): Promise<H.TaskRunRef<ps.ClaimIn, ps.StepDone, E>> {
  return await harness.waitUntil(
    async () => {
      for (const step of await invariants.steps(app, run)) {
        if (step.kind === "TASK") {
          const made = await invariants.stepRunId(app, run, step.number, definition);

          if (made !== undefined) {
            return definition.ref(made as H.TaskRunId);
          }
        }
      }

      return undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

async function waitTaskCode<E>(
  app: H.Perennial,
  run: H.TaskRunRef<ps.ClaimIn, ps.StepDone, E>,
  code: string,
  what: string,
): Promise<void> {
  let last: unknown;

  try {
    await harness.waitUntil(
      async () => {
        const found = await app.state(run);

        if (found.kind !== "FOUND") {
          return undefined;
        }

        last = found.value.state;

        return found.value.state.kind === "OPEN" && found.value.state.code === code ? true : undefined;
      },
      { bound: STEP_BOUND, what },
    );
  } catch (failure) {
    throw new Error(`${failure instanceof Error ? failure.message : String(failure)}; last state ${JSON.stringify(last)}`);
  }
}

async function waitRunState(
  app: H.Perennial,
  run: H.DurableRunRef<ps.ClaimIn, ps.StepDone, never>,
  predicate: (status: H.WorkflowRunState) => boolean,
  what: string,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const found = await app.state(run);

      return found.kind === "FOUND" && predicate(found.value.state) ? true : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

describe("CTL-05 parked steps stay parked during a pause and run after resume", () => {
  test("ctl_05_a_claimed_step_is_parked_during_a_pause_and_the_same_task_run_starts_after_resume", async () => {
    await harness.withScenario("ctl05_parked_claimed", async ({ url, workers }) => {
      const prog = ps.program();
      const worker = workers.start("parked_prefetch:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const blocker = await harness.whenRangeOpen(() => app.send(prog.blocker, { key: "b" }));

        assert.equal(blocker.kind, "SENT", JSON.stringify(blocker));

        await harness.waitUntil(
          async () =>
            (await ledger.bodyStarts(url, "blocker")).some((start) => start.key === "b") ? true : undefined,
          { bound: STEP_BOUND, what: "the blocker holding the only isolated child" },
        );
        const started = await harness.whenRangeOpen(() => app.start(prog.parked, { key: "P1" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;
        const stepRef = await waitStepTaskRef(app, run, prog.step, "the parked step task run exists");

        await waitTaskCode(app, stepRef, "CLAIMED", "the step task run claimed ahead behind the blocker");
        const paused = await app.pause(run, { reason: "park the claimed step" });

        // guarantee: R35p
        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        await waitRunState(
          app,
          run,
          (status) => status.kind === "PAUSED" && status.pauseReason === "OPERATOR",
          "the parked run paused",
        );
        await waitTaskCode(app, stepRef, "CLAIMED", "the claimed step stays claimed during the pause");
        assert.ok(
          !(await ledger.bodyStarts(url, "step")).some((start) => start.key === "P1"),
          "the claimed step started while its run was paused",
        );
        await ledger.openGate(url, ps.BLOCKER_GATE);
        const blockerEnd = await helpers.waitForEnd(app, blocker.run, { bound: STEP_BOUND });

        assert.deepEqual(blockerEnd, { kind: "COMPLETED", value: { key: "b" } }, JSON.stringify(blockerEnd));
        await harness.sleepMs(500);
        // guarantee: G6
        // guarantee: R35p
        assert.ok(
          !(await ledger.bodyStarts(url, "step")).some((start) => start.key === "P1"),
          "the claimed step started while its run stayed paused",
        );
        await waitTaskCode(
          app,
          stepRef,
          "WAITS_FOR_WORKFLOW_RUN",
          "the released claimed step parked by the pause",
        );
        await waitTaskCode(
          app,
          stepRef,
          "WAITS_FOR_WORKFLOW_RUN",
          "the step still parked after the seat freed",
        );
        const resumed = await app.resume(run, { reason: "unpark the claimed step" });

        assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
        const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { key: "P1" } }, JSON.stringify(end));
        const state = await app.state(stepRef);

        // guarantee: R35p
        assert.ok(
          state.kind === "FOUND" && state.value.state.kind === "ENDED" && state.value.state.end === "COMPLETED",
          JSON.stringify(state),
        );
        const facts = await invariants.attempts(app, stepRef);

        // guarantee: R35p
        assert.equal(facts.length, 1, JSON.stringify(facts));
        const only = facts[0];

        // guarantee: R35p
        assert.ok(
          only !== undefined
            && only.kind === "ENDED"
            && only.number === 1
            // One claim before the pause and one after the resume: the park left the count as it was.
            && only.claims === 2
            && only.end.kind === "ATTEMPT_COMPLETED",
          JSON.stringify(facts),
        );
        const stepStarts = (await ledger.bodyStarts(url, "step")).filter((start) => start.key === "P1");

        // guarantee: R35p
        assert.equal(stepStarts.length, 1, JSON.stringify(stepStarts));
        assert.equal(stepStarts[0]?.attempt, 1, JSON.stringify(stepStarts));
        await invariants.checkEffectsOnce(url, { blocker: new Set(["b"]), step: new Set(["P1"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("blocker", "b")]: 1,
          [invariants.pairKey("step", "P1")]: 1,
        });
        await worker.terminate();
      });
    });
  }, 180_000);

  test("ctl_05_a_waiting_step_is_parked_during_a_pause_and_the_same_task_run_begins_after_resume", async () => {
    await harness.withScenario("ctl05_parked_waiting", async ({ url, workers }) => {
      const prog = ps.program();
      const worker = workers.start("parked_no_prefetch:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const blocker = await harness.whenRangeOpen(() => app.send(prog.blocker, { key: "b" }));

        assert.equal(blocker.kind, "SENT", JSON.stringify(blocker));

        await harness.waitUntil(
          async () =>
            (await ledger.bodyStarts(url, "blocker")).some((start) => start.key === "b") ? true : undefined,
          { bound: STEP_BOUND, what: "the blocker holding the only isolated child" },
        );
        const started = await harness.whenRangeOpen(() => app.start(prog.parked, { key: "P2" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;
        const stepRef = await waitStepTaskRef(app, run, prog.step, "the waiting step task run exists");

        await waitTaskCode(app, stepRef, "WAITING", "the step task run waits for the only seat");
        const paused = await app.pause(run, { reason: "park the waiting step" });

        // guarantee: G6
        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        await waitRunState(
          app,
          run,
          (status) => status.kind === "PAUSED" && status.pauseReason === "OPERATOR",
          "the parked run paused",
        );
        await waitTaskCode(
          app,
          stepRef,
          "WAITS_FOR_WORKFLOW_RUN",
          "the waiting step parked by the pause",
        );
        assert.ok(
          !(await ledger.bodyStarts(url, "step")).some((start) => start.key === "P2"),
          "the waiting step started while its run was paused",
        );
        await ledger.openGate(url, ps.BLOCKER_GATE);
        const blockerEnd = await helpers.waitForEnd(app, blocker.run, { bound: STEP_BOUND });

        assert.deepEqual(blockerEnd, { kind: "COMPLETED", value: { key: "b" } }, JSON.stringify(blockerEnd));
        await harness.sleepMs(500);
        // guarantee: R35p
        assert.ok(
          !(await ledger.bodyStarts(url, "step")).some((start) => start.key === "P2"),
          "the parked step began while its run stayed paused",
        );
        await waitTaskCode(
          app,
          stepRef,
          "WAITS_FOR_WORKFLOW_RUN",
          "the step still parked after the seat freed",
        );
        const resumed = await app.resume(run, { reason: "unpark the waiting step" });

        assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
        const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { key: "P2" } }, JSON.stringify(end));
        const state = await app.state(stepRef);

        assert.ok(
          state.kind === "FOUND" && state.value.state.kind === "ENDED" && state.value.state.end === "COMPLETED",
          `end of the parked step task run: ${JSON.stringify(state)}`,
        );
        await invariants.checkEffectsOnce(url, { blocker: new Set(["b"]), step: new Set(["P2"]) });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("blocker", "b")]: 1,
          [invariants.pairKey("step", "P2")]: 1,
        });
        await worker.terminate();
      });
    });
  }, 180_000);

  test("ctl_05_a_retry_due_during_a_pause_starts_after_resume", async () => {
    await harness.withScenario("ctl05_parked_retry", async ({ url, workers }) => {
      const prog = ps.program();
      const worker = workers.start("parked_prefetch:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.dueRetry, { key: "R1" }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;
        const stepRef = await waitStepTaskRef(app, run, prog.retryStep, "the retry step task run exists");

        await harness.waitUntil(
          async () => {
            const facts = await invariants.attempts(app, stepRef);

            if (facts.length !== 1) {
              return undefined;
            }

            const first = facts[0];

            if (first === undefined || first.kind !== "ENDED") {
              return undefined;
            }

            return first.end.kind === "ATTEMPT_FAILED" && first.end.error.code === "PARKED_BUSY" ? true : undefined;
          },
          { bound: STEP_BOUND, what: "the first attempt failed and its retry is due later" },
        );
        const paused = await app.pause(run, { reason: "pause before the retry is due" });

        // guarantee: R35p
        assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
        await waitRunState(
          app,
          run,
          (status) => status.kind === "PAUSED" && status.pauseReason === "OPERATOR",
          "the retry run paused",
        );
        await waitTaskCode(app, stepRef, "WAITS_FOR_WORKFLOW_RUN", "the retry-due task run parked");
        await harness.sleepMs(ps.RETRY_DELAY.microseconds / 1000 + 1000);
        const starts = (await ledger.bodyStarts(url, "retry_step")).filter((start) => start.key === "R1");

        assert.equal(starts.length, 1, `the due retry started while the run was paused: ${JSON.stringify(starts)}`);
        const resumed = await app.resume(run, { reason: "let the due retry start" });

        assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));

        const end = await helpers.waitForEnd(app, run, {
          bound: H.Duration.milliseconds(harness.durationMs(STEP_BOUND) + harness.durationMs(ps.RETRY_DELAY)),
        });

        assert.deepEqual(end, { kind: "COMPLETED", value: { key: "R1" } }, JSON.stringify(end));
        const after = (await ledger.bodyStarts(url, "retry_step")).filter((start) => start.key === "R1");

        assert.equal(after.length, 2, JSON.stringify(after));
        const facts = await invariants.attempts(app, stepRef);
        const last = facts.at(-1);

        assert.equal(facts.length, 2, JSON.stringify(facts));
        assert.ok(last !== undefined && last.kind === "ENDED" && last.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(facts));
        await invariants.checkEffectsOnce(url, { retry_step: new Set(["R1"]) });
        await invariants.checkBodyStarts(url, { [invariants.pairKey("retry_step", "R1")]: 2 });
        await worker.terminate();
      });
    });
  }, 180_000);
});
