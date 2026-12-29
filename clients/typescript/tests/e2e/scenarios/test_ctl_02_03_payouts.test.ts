// CTL-02 and CTL-03: batch payouts. Durable parents with every kind of child, paused and resumed, cancelled with each
// running-steps policy, failed by the operator or ended by the deadline.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { ofKind } from "./helpers_o.ts";
import * as invariants from "./invariants.ts";
import { microsOf } from "./time.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import {
  CHILD_STEP_NUMBER,
  ROLES,
  childLabel,
  program,
  type ChildForm,
  type Paid,
  type Program,
} from "./programs/payouts.ts";

const DEADLINE_OF_THE_DEADLINE_PARENTS = H.Duration.seconds(20);
const FORMS: readonly (readonly [string, ChildForm])[] = [["D", "durable"], ["G", "graph"]];

interface Batch {
  readonly label: string;
  readonly form: ChildForm;
  readonly root: invariants.AnyDurableRunRef;
  readonly children: Record<string, invariants.AnyWorkflowRunRef>;
}

async function startBatch(
  app: H.Perennial,
  prog: Program,
  url: string,
  label: string,
  form: ChildForm,
  deadline?: H.Duration,
): Promise<Batch> {
  const started = await harness.whenRangeOpen(() =>
    deadline === undefined
      ? app.start(prog.batch, { label, childForm: form })
      : app.start(prog.batch, { label, childForm: form }, { deadline })
  );

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(JSON.stringify(started));
  }

  const root = started.run;

  await helpers.waitBodyKeys(url, "payout", new Set(ROLES.map((role) => childLabel(label, role))));
  const definition = prog.childDefinition(form);
  const children: Record<string, invariants.AnyWorkflowRunRef> = {};

  for (const role of ROLES) {
    const number = CHILD_STEP_NUMBER[role];

    assert.ok(number !== undefined, `no step number of ${role}`);
    children[role] = await helpers.childRun(app, root, number, definition as { ref(id: never): any }, {
      what: `${label}: the ${role} child`,
    });
  }

  return { label, form, root, children };
}

async function openPayoutGates(url: string, batch: Batch): Promise<void> {
  for (const role of ROLES) {
    await ledger.openGate(url, gateName("payout", childLabel(batch.label, role)));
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

      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      return read.kind === "FOUND" && wanted(read.value.state) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

function payoutStep(batch: Batch): number | string {
  return batch.form === "durable" ? 1 : "payout";
}

async function payoutStepEnded(app: H.Perennial, prog: Program, batch: Batch, role: string): Promise<boolean> {
  const child = batch.children[role];

  assert.ok(child !== undefined, `no ${batch.label}/${role}`);
  const found = await (app.step as any).call(app, child, payoutStep(batch), prog.payout);

  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  return (found as any).value.facts.state === "ENDED";
}

async function waitPayoutStepsEnded(app: H.Perennial, prog: Program, batch: Batch): Promise<void> {
  await harness.waitUntil(
    async () => {
      for (const role of ROLES) {
        if (!await payoutStepEnded(app, prog, batch, role)) {
          return undefined;
        }
      }

      return true;
    },
    { bound: harness.STEP_BOUND, what: `${batch.label}: the payout steps ended while paused` },
  );
}

async function pausedBatch(
  app: H.Perennial,
  prog: Program,
  url: string,
  label: string,
  form: ChildForm,
): Promise<Batch> {
  const batch = await startBatch(app, prog, url, label, form);
  const paused = await app.pause(batch.root, { reason: `${label}: pause` });

  assert.equal(paused.kind, "APPLIED", `${label}: pause ${JSON.stringify(paused)}`);
  await waitState(
    app,
    batch.root,
    (state) => state.kind === "PAUSED" && state.pauseReason === "OPERATOR",
    `${label}: paused`,
  );

  for (const [role, child] of Object.entries(batch.children)) {
    await waitState(
      app,
      child,
      (state) => state.kind === "PAUSED" && state.pauseReason === "PARENT",
      `${label}: the ${role} child paused by its parent`,
    );
  }

  await openPayoutGates(url, batch);
  await helpers.waitEffectKeys(url, "payout", ROLES.map((role) => childLabel(label, role)));
  await waitPayoutStepsEnded(app, prog, batch);
  const state = await app.state(batch.root);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.ok(
      state.value.state.kind === "PAUSED" && state.value.state.pauseReason === "OPERATOR",
      `${label}: ${JSON.stringify(state)}`,
    );
  }

  const closeStarts = await ledger.bodyStarts(url, "close");

  for (const role of ROLES) {
    assert.ok(
      !closeStarts.some((start) => start.key === childLabel(label, role)),
      `${label}: the close of the ${role} child started while its parent was paused`,
    );
  }

  const resumed = await app.resume(batch.root, { reason: `${label}: resume` });

  assert.equal(resumed.kind, "APPLIED", `${label}: resume ${JSON.stringify(resumed)}`);

  return batch;
}

async function cancelledBatch(
  app: H.Perennial,
  prog: Program,
  url: string,
  label: string,
  form: ChildForm,
  runningSteps: "STOP_RUNNING_STEPS" | "LET_RUNNING_STEPS_FINISH",
): Promise<Batch> {
  const batch = await startBatch(app, prog, url, label, form);

  const cancelled = await (app.cancel as any).call(app, batch.root, {
    runningSteps,
    reason: `${label}: cancel`,
  });

  assert.equal(cancelled.kind, "APPLIED", `${label}: cancel ${JSON.stringify(cancelled)}`);

  if (runningSteps === "STOP_RUNNING_STEPS") {
    await helpers.waitForEnd(app, batch.root, { bound: harness.STEP_BOUND });

    for (const role of ["cancel", "waited"] as const) {
      const child = batch.children[role];

      assert.ok(child !== undefined, `no ${label}/${role}`);
      await helpers.waitForEnd(app, child, { bound: harness.STEP_BOUND });
    }

    await openPayoutGates(url, batch);
  } else {
    await waitState(
      app,
      batch.root,
      (state) => state.kind === "OPEN" && state.code === "ENDING",
      `${label}: ENDING while the steps run`,
    );
    await openPayoutGates(url, batch);
    await helpers.waitForEnd(app, batch.root, { bound: harness.STEP_BOUND });
  }

  const keep = batch.children["keep"];

  assert.ok(keep !== undefined, `no ${label}/keep`);
  await helpers.waitForEnd(app, keep, { bound: harness.STEP_BOUND });

  return batch;
}

async function checkCancelledChildren(app: H.Perennial, prog: Program, batch: Batch): Promise<void> {
  const definition = prog.childDefinition(batch.form);

  for (const role of ["cancel", "waited"] as const) {
    const child = batch.children[role];

    assert.ok(child !== undefined, `no ${batch.label}/${role}`);
    await invariants.checkWorkflowNotCompleted(app, child, "CANCELLED", "CANCELLED", "CANCELLED_BY_PARENT");
    const number = CHILD_STEP_NUMBER[role];

    assert.ok(number !== undefined, `no step number of ${role}`);
    const step = await (app.step as any).call(app, batch.root, number, definition);

    assert.equal(step.kind, "FOUND", JSON.stringify(step));
    assert.equal(step.value.facts.state, "ENDED", `${batch.label} ${role}: ${JSON.stringify(step.value.facts)}`);
    assert.equal(step.value.facts.end, "CANCELLED", `${batch.label} ${role}: ${JSON.stringify(step.value.facts)}`);
  }

  const keep = batch.children["keep"]

  assert.ok(keep !== undefined, `no ${batch.label}/keep`);
  const done = await invariants.waitWorkflow(app, keep, H.Duration.microseconds(0));

  assert.deepEqual(done, {
    kind: "COMPLETED",
    value: { stage: "close", label: childLabel(batch.label, "keep") },
  });
  await invariants.checkWorkflowEnd(app, keep, "COMPLETED", done);
  const keepNumber = CHILD_STEP_NUMBER["keep"];

  assert.ok(keepNumber !== undefined, "no keep step number");
  const step = await (app.step as any).call(app, batch.root, keepNumber, definition);

  assert.equal(step.kind, "FOUND", JSON.stringify(step));
  assert.equal(step.value.facts.state, "KEPT_RUNNING", JSON.stringify(step.value.facts));
  assert.equal(step.value.facts.child.toText(), keep.id.toText());
  const events = await invariants.history(app, batch.root);
  const releaseEvents = invariants.eventsOf(events, "CHILD_STEP_KEPT_RUNNING_EVENT");

  assert.deepEqual(
    releaseEvents.map((event) => [event.step, event.child.toText()] as const),
    [[keepNumber, keep.id.toText()]],
    `${batch.label}: release events ${JSON.stringify(releaseEvents)}`,
  );

  for (const role of ["cancel", "waited"] as const) {
    const child = batch.children[role];

    assert.ok(child !== undefined, `no ${batch.label}/${role}`);
    const causes = await invariants.stateCauses(app, child);

    assert.ok(causes.includes("ENDING_BY_PARENT_CANCEL"), `${batch.label} ${role}: ${JSON.stringify(causes)}`);
  }

  const keepCauses = await invariants.stateCauses(app, keep);

  assert.ok(!keepCauses.includes("ENDING_BY_PARENT_CANCEL"), `${batch.label} keep: ${JSON.stringify(keepCauses)}`);
}

async function checkPausedBatch(app: H.Perennial, url: string, batch: Batch): Promise<void> {
  const end = await helpers.waitForEnd(app, batch.root, { bound: harness.STEP_BOUND });

  assert.deepEqual(end, { kind: "COMPLETED", value: { label: batch.label } } satisfies { kind: string; value: Paid });
  await invariants.checkWorkflowEnd(app, batch.root, "COMPLETED", end);
  const pauseCycle = ["PAUSED_BY_OPERATOR", "RESUMED_BY_OPERATOR"];
  const causes = await invariants.stateCauses(app, batch.root);

  assert.deepEqual(causes.filter((cause) => pauseCycle.includes(cause)), pauseCycle, `${batch.label}: ${JSON.stringify(causes)}`);
  assert.deepEqual(invariants.eventsOf(await invariants.history(app, batch.root), "CHILD_STEP_KEPT_RUNNING_EVENT"), []);
  const closeStarts = await ledger.startTimes(url, "close");

  for (const [role, child] of Object.entries(batch.children)) {
    const done = await helpers.waitForEnd(app, child, { bound: harness.STEP_BOUND });

    assert.deepEqual(done, {
      kind: "COMPLETED",
      value: { stage: "close", label: childLabel(batch.label, role) },
    });
    await invariants.checkWorkflowEnd(app, child, "COMPLETED", done);
    const wanted = ["PAUSED_BY_PARENT", "RESUMED_BY_PARENT"];
    const childCauses = await invariants.stateCauses(app, child);

    assert.deepEqual(childCauses.filter((cause) => wanted.includes(cause)), wanted, `${batch.label} ${role}: ${JSON.stringify(childCauses)}`);

    const resumedAt = (await invariants.history(app, child))
      .filter(
        (entry): entry is invariants.HistoryEntry & { readonly event: H.WorkflowRunStateChangedEvent } =>
          entry.event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT" && entry.event.cause === "RESUMED_BY_PARENT",
      )
      .map((entry) => entry.at);

    const started = closeStarts.get(childLabel(batch.label, role)) ?? [];

    assert.equal(resumedAt.length, 1, JSON.stringify(resumedAt));
    assert.equal(started.length, 1, JSON.stringify(started));
    const resumed = resumedAt[0];

    assert.ok(resumed !== undefined, `${batch.label} ${role}: no resume event`);
    assert.ok(
      (started[0] ?? 0) > microsOf(resumed),
      `${batch.label} ${role}: close started before resume`,
    );
  }
}

async function checkLineage(app: H.Perennial, prog: Program, batch: Batch): Promise<void> {
  await invariants.checkOrigin(app, batch.root, { kind: "SENT_BY_CALLER" });
  const definition = prog.childDefinition(batch.form);

  for (const [role, child] of Object.entries(batch.children)) {
    const number = CHILD_STEP_NUMBER[role];

    assert.ok(number !== undefined, `no step number of ${role}`);
    const found = await (app.step as any).call(app, batch.root, number, definition);

    assert.equal(found.kind, "FOUND", JSON.stringify(found));
    await invariants.checkOrigin(app, child, {
      kind: "SENT_BY_RUN",
      runId: batch.root.id,
      step: found.value.facts.number,
    });
  }
}

async function checkPayoutStepsMatchEffects(app: H.Perennial, prog: Program, url: string, batch: Batch): Promise<void> {
  for (const [role, child] of Object.entries(batch.children)) {
    await invariants.checkCompletedIffEffect(app, url, child, payoutStep(batch), prog.payout, {
      effect: "payout",
      key: childLabel(batch.label, role),
    });
  }
}

async function failedBatch(app: H.Perennial, prog: Program, url: string, label: string, form: ChildForm): Promise<Batch> {
  const batch = await startBatch(app, prog, url, label, form);
  const failed = await app.fail(batch.root, { runningSteps: "STOP_RUNNING_STEPS", reason: `${label}: fail` });

  assert.equal(failed.kind, "APPLIED", `${label}: fail ${JSON.stringify(failed)}`);
  await helpers.waitForEnd(app, batch.root, { bound: harness.STEP_BOUND });

  for (const role of ["cancel", "waited"] as const) {
    const child = batch.children[role];

    assert.ok(child !== undefined, `no ${label}/${role}`);
    await helpers.waitForEnd(app, child, { bound: harness.STEP_BOUND });
  }

  await openPayoutGates(url, batch);
  const keep = batch.children["keep"];

  assert.ok(keep !== undefined, `no ${label}/keep`);
  await helpers.waitForEnd(app, keep, { bound: harness.STEP_BOUND });

  return batch;
}

async function deadlineBatch(app: H.Perennial, prog: Program, url: string, label: string, form: ChildForm): Promise<Batch> {
  const batch = await startBatch(app, prog, url, label, form, DEADLINE_OF_THE_DEADLINE_PARENTS);

  await helpers.waitForEnd(app, batch.root, { bound: harness.STEP_BOUND });

  for (const role of ["cancel", "waited"] as const) {
    const child = batch.children[role];

    assert.ok(child !== undefined, `no ${label}/${role}`);
    await helpers.waitForEnd(app, child, { bound: harness.STEP_BOUND });
  }

  await openPayoutGates(url, batch);
  const keep = batch.children["keep"];

  assert.ok(keep !== undefined, `no ${label}/keep`);
  await helpers.waitForEnd(app, keep, { bound: harness.STEP_BOUND });

  return batch;
}

describe("CTL-02 durable parents under pause and both cancel policies", () => {
  for (const mode of MODES) {
    test(`ctl_02_durable_parents_with_every_kind_of_child_under_pause_and_both_cancel_policies [${mode}]`, async () => {
      await harness.withScenario("ctl02_payouts", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`payouts:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const paused: Batch[] = [];
          const stopped: Batch[] = [];
          const letFinish: Batch[] = [];

          for (const [letter, form] of FORMS) {
            paused.push(await pausedBatch(app, prog, url, `P${letter}`, form));
          }

          for (const [letter, form] of FORMS) {
            stopped.push(await cancelledBatch(app, prog, url, `S${letter}`, form, "STOP_RUNNING_STEPS"));
          }

          for (const [letter, form] of FORMS) {
            letFinish.push(await cancelledBatch(app, prog, url, `L${letter}`, form, "LET_RUNNING_STEPS_FINISH"));
          }

          for (const batch of paused) {
            await checkPausedBatch(app, url, batch);
          }

          for (const batch of [...stopped, ...letFinish]) {
            await invariants.checkWorkflowNotCompleted(app, batch.root, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");
            await checkCancelledChildren(app, prog, batch);
            const causes = await invariants.stateCauses(app, batch.root);

            // guarantee: W3
            assert.ok(causes.includes("ENDING_BY_OPERATOR_CANCEL"), `${batch.label}: ${JSON.stringify(causes)}`);
          }

          await harness.openApp(prog.definitions, url, async (fresh) => {
            for (const batch of [...stopped, ...letFinish]) {
              await invariants.checkWorkflowNotCompleted(fresh, batch.root, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");
            }
          });

          const allBatches = [...paused, ...stopped, ...letFinish];
          const payouts = new Set<string>();
          const closes = new Set<string>();

          for (const batch of [...paused, ...letFinish]) {
            for (const role of ROLES) {
              payouts.add(childLabel(batch.label, role));
            }
          }

          for (const batch of stopped) {
            payouts.add(childLabel(batch.label, "keep"));
          }

          for (const batch of paused) {
            for (const role of ROLES) {
              closes.add(childLabel(batch.label, role));
            }
          }

          for (const batch of [...stopped, ...letFinish]) {
            closes.add(childLabel(batch.label, "keep"));
          }

          await invariants.checkEffectsOnce(url, { payout: payouts, close: closes });

          const expectedStarts: Record<string, number> = {};

          for (const batch of allBatches) {
            for (const role of ROLES) {
              expectedStarts[invariants.pairKey("payout", childLabel(batch.label, role))] = 1;
            }
          }

          for (const key of closes) {
            expectedStarts[invariants.pairKey("close", key)] = 1;
          }

          await invariants.checkBodyStarts(url, expectedStarts);

          for (const batch of allBatches) {
            await checkPayoutStepsMatchEffects(app, prog, url, batch);
            await checkLineage(app, prog, batch);
          }

          for (const batch of stopped) {
            for (const role of ["cancel", "waited"] as const) {
              const child = batch.children[role];

              // guarantee: W4
              assert.ok(child !== undefined, `no ${batch.label}/${role}`);
              const found = await (app.step as any).call(app, child, payoutStep(batch), prog.payout);

              // guarantee: R31p
              assert.equal(found.kind, "FOUND", JSON.stringify(found));
              // guarantee: R32p
              assert.equal((found as any).value.facts.state, "ENDED", JSON.stringify((found as any).value.facts));
              // guarantee: D18p
              assert.equal((found as any).value.facts.end, "CANCELLED", `${batch.label} ${role}`);
            }
          }

          for (const batch of letFinish) {
            for (const role of ROLES) {
              const child = batch.children[role];

              // guarantee: D66p
              assert.ok(child !== undefined, `no ${batch.label}/${role}`);
              const found = await (app.step as any).call(app, child, payoutStep(batch), prog.payout);

              // guarantee: G20
              assert.equal(found.kind, "FOUND", JSON.stringify(found));
              assert.equal((found as any).value.facts.state, "ENDED", JSON.stringify((found as any).value.facts));
              assert.equal((found as any).value.facts.end, "COMPLETED", `${batch.label} ${role}`);

              const endedAt = (await invariants.history(app, child)).find(
                (entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT",
              )?.at;

              assert.ok(endedAt !== undefined, `${batch.label} ${role}: no end event`);
              // SAFETY: the step was found above; the read of its recorded time throws when it is absent.
              assert.ok(microsOf((found as any).value.facts.recordedAt) <= microsOf(endedAt), `${batch.label} ${role}`);
            }
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});

describe("CTL-03 durable parents failed by the operator or ended by the deadline", () => {
  for (const mode of ["isolated", "shared_async"] as const) {
    test(`ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline [${mode}]`, async () => {
      await harness.withScenario("ctl03_payouts", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`payouts:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const failed: Batch[] = [];
          const late: Batch[] = [];

          for (const [letter, form] of FORMS) {
            failed.push(await failedBatch(app, prog, url, `F${letter}`, form));
          }

          for (const [letter, form] of FORMS) {
            late.push(await deadlineBatch(app, prog, url, `T${letter}`, form));
          }

          for (const batch of failed) {
            await invariants.checkWorkflowNotCompleted(app, batch.root, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
            const event = await invariants.endEvent(app, batch.root);

            // guarantee: R42p
            assert.equal(event.ended.end, "FAILED", JSON.stringify(event));

            if (event.ended.end === "FAILED") {
              // guarantee: R52p
              assert.equal(event.ended.cause, "FAILED_BY_OPERATOR", JSON.stringify(event));
            }

            const causes = await invariants.stateCauses(app, batch.root);

            // guarantee: R32p
            assert.ok(causes.includes("ENDING_BY_OPERATOR_FAIL"), `${batch.label}: ${JSON.stringify(causes)}`);
          }

          for (const batch of late) {
            await invariants.checkWorkflowNotCompleted(app, batch.root, "DEADLINE_PASSED", "DEADLINE_PASSED", "WORKFLOW_RUN_DEADLINE_PASSED");
            const event = await invariants.endEvent(app, batch.root);

            // guarantee: W3
            assert.equal(event.ended.end, "DEADLINE_PASSED", JSON.stringify(event));

            if (event.ended.end === "DEADLINE_PASSED") {
              // guarantee: D18p
              assert.equal(event.ended.cause, "WORKFLOW_RUN_DEADLINE_PASSED", JSON.stringify(event));
            }

            const causes = await invariants.stateCauses(app, batch.root);

            assert.ok(causes.includes("ENDING_BY_DEADLINE"), `${batch.label}: ${JSON.stringify(causes)}`);
          }

          for (const batch of [...failed, ...late]) {
            const events = await invariants.history(app, batch.root);
            const ending: number[] = [];
            const ended: number[] = [];

            events.forEach((entry, index) => {
              if (
                entry.event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT"
                && invariants.isSameId(entry.event.runId, batch.root.id)
                && (entry.event.cause === "ENDING_BY_OPERATOR_FAIL" || entry.event.cause === "ENDING_BY_DEADLINE")
              ) {
                ending.push(index);
              }

              if (entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT") {
                ended.push(index);
              }
            });

            assert.equal(ending.length, 1, `${batch.label}: ${JSON.stringify(ending)}`);
            assert.equal(ended.length, 1, `${batch.label}: ${JSON.stringify(ended)}`);
            assert.ok((ending[0] ?? 0) < (ended[0] ?? 0), `${batch.label}: ending after end`);
            await checkCancelledChildren(app, prog, batch);
            await checkPayoutStepsMatchEffects(app, prog, url, batch);
            await checkLineage(app, prog, batch);

            for (const role of ["cancel", "waited"] as const) {
              const child = batch.children[role];

              assert.ok(child !== undefined, `no ${batch.label}/${role}`);
              const found = await (app.step as any).call(app, child, payoutStep(batch), prog.payout);

              assert.equal(found.kind, "FOUND", JSON.stringify(found));
              assert.equal((found as any).value.facts.state, "ENDED", JSON.stringify((found as any).value.facts));
              assert.equal((found as any).value.facts.end, "CANCELLED", `${batch.label} ${role}`);
            }
          }

          await harness.openApp(prog.definitions, url, async (fresh) => {
            for (const batch of failed) {
              await invariants.checkWorkflowNotCompleted(fresh, batch.root, "FAILED", "BUILT_IN_FAILURE", "FAILED_BY_OPERATOR");
            }

            for (const batch of late) {
              await invariants.checkWorkflowNotCompleted(fresh, batch.root, "DEADLINE_PASSED", "DEADLINE_PASSED", "WORKFLOW_RUN_DEADLINE_PASSED");
            }
          });

          const keeps = new Set([...failed, ...late].map((batch) => childLabel(batch.label, "keep")));

          await invariants.checkEffectsOnce(url, { payout: keeps, close: keeps });

          const expectedStarts: Record<string, number> = {};

          for (const batch of [...failed, ...late]) {
            for (const role of ROLES) {
              expectedStarts[invariants.pairKey("payout", childLabel(batch.label, role))] = 1;
            }
          }

          for (const key of keeps) {
            expectedStarts[invariants.pairKey("close", key)] = 1;
          }

          await invariants.checkBodyStarts(url, expectedStarts);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});

const START_DELAY = H.Duration.seconds(3);
/** How far a deadline that counts from the start is before the right one. */

const DEADLINE_OF_THE_DELAYED_RUN = H.Duration.seconds(12);
/** Time for the step to stand at its gate before the deadline: a due run and a new step can each wait for one claim poll of
 * 5 s. It is above `START_DELAY` too: the run table takes no deadline at or before the due time, so a longer delay would
 * hide a deadline that counts from the start behind a refused start. */

// The run is due three seconds after its start. Its step stands at a gate, so the run ends at its deadline: the due time
// and the time that the start gave, and not the start time and that time.
test("ctl_03_the_deadline_of_a_delayed_start_counts_from_its_due_time", async () => {
  await harness.withScenario("ctl03_delayed_deadline", async ({ url, workers }) => {
    const prog = program("shared_async");

    workers.start("payouts:shared_async", { name: "w1" });
    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.waitForWorkers(app, 1);

      const run = await helpersH.startWorkflow(app, prog.childDurable, { label: "delayed" }, {
        delay: START_DELAY,
        deadline: DEADLINE_OF_THE_DELAYED_RUN,
      });

      const facts = ofKind(await app.state(run), "FOUND", "the delayed run").value;
      const startedAt = facts.startedAt.toDate().getTime();
      const dueAt = facts.dueAt.toDate().getTime();
      const deadlineMs = harness.durationMs(DEADLINE_OF_THE_DELAYED_RUN);

      // A run starts at the start of its transaction, and its delay counts from the time of the call, a moment later.
      assert.ok(dueAt >= startedAt + harness.durationMs(START_DELAY), JSON.stringify(facts));
      // guarantee: R52p
      assert.equal(facts.deadline?.toDate().getTime(), dueAt + deadlineMs, `the deadline of the delayed start: ${JSON.stringify(facts)}`);

      // The step stands at its gate from the due time on: only the deadline ends the run.
      await helpers.waitBodyKeys(url, "payout", ["delayed"]);
      const [began] = helpersH.must((await ledger.startTimes(url, "payout")).get("delayed"), "no start of payout");

      assert.ok(helpersH.must(began, "no start of payout") >= microsOf(facts.dueAt), JSON.stringify(facts));
      const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

      // guarantee: R52p
      assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
      await invariants.checkWorkflowNotCompleted(app, run, "DEADLINE_PASSED", "DEADLINE_PASSED", "WORKFLOW_RUN_DEADLINE_PASSED");
      const ended = (await invariants.history(app, run)).find((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT");

      // guarantee: R52p
      assert.ok(
        helpersH.must(ended, "no end event").at.toDate().getTime() >= dueAt + deadlineMs,
        `ended at ${JSON.stringify(ended)}, before the deadline of ${JSON.stringify(facts)}`,
      );
      await invariants.checkEffectsOnce(url, {});
      await invariants.checkBodyStarts(url, [{ body: "payout", key: "delayed", count: 1 }]);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 180_000);
