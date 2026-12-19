// Shared reads and drives of the control scenarios CTL-05 and HOK-01 and of test_bugs_b.

import assert from "node:assert/strict";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as helpersH from "./helpers_h.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { Evidence, type ClaimIn, type Program as ClaimsProgram, type Settled } from "./programs/claims_desk.ts";
import { gateName } from "./programs/gated.ts";

export const C1_SLEEP_SECONDS = 10;

/** The sleep of claim C1: C1 is paused while the sleep is open (the pause follows the start by a few seconds). */
export const SHORT_SLEEP_SECONDS = 1;
export const C2_DEADLINE = H.Duration.seconds(25);
/** The deadline of claim C2: above the time that two gated bodies and a one second sleep need to show their state
 * (a few seconds, longer on a loaded machine), far below the bound of any wait. */

export type ClaimRun = H.DurableRunRef<ClaimIn, Settled, never>;

export function isStepOpen(step: H.StepFacts): boolean {
  return step.state === "PENDING" || step.state === "READY" || step.state === "STARTED";
}

export async function stepFacts(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<H.StepFacts[]> {
  return (await invariants.steps(app, run)).filter((step) => step.kind === kind);
}

/** Wait until a step of `kind` is ended (`ended`) or open (not `ended`). */
export async function waitStep(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
  ended: boolean,
  what: string,
): Promise<void> {
  await helpersH.waitUntil(
    async () => {
      const facts = await stepFacts(app, run, kind);

      return facts.some((step) => (ended ? step.state === "ENDED" : isStepOpen(step))) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

export async function waitEnd(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
  options: { readonly bound?: H.Duration } = {},
): Promise<invariants.WaitLike> {
  return await invariants.waitWorkflow(app, run, options.bound ?? harness.STEP_BOUND);
}

export async function waitStatePausedOperator(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  what: string,
): Promise<void> {
  await helpersH.waitUntil(
    async () => {
      const read = await app.state(run);

      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      if (read.kind !== "FOUND") {
        throw new Error(JSON.stringify(read));
      }

      const held = read.value.state;

      return held.kind === "PAUSED" && held.pauseReason === "OPERATOR" ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

export async function waitWaitOpen(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  what: string,
): Promise<void> {
  await helpersH.waitUntil(
    async () => {
      const facts = await invariants.steps(app, run);

      return facts.some((step) => isStepOpen(step) && step.kind === "WAIT_FOR_FIRST") ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

/** Start one claim, open the gate of its settle step (settle is held back by the pause, not by its gate), and wait
 * until its two bodies (assess and verify) stand. */
export async function startClaim(
  app: H.Horsies,
  prog: ClaimsProgram,
  url: string,
  label: string,
  sleepSeconds: number,
  options: { readonly deadline?: H.Duration } = {},
): Promise<ClaimRun> {
  await ledger.openGate(url, gateName("settle", label));

  const started = await helpersH.whenRangeOpen(() =>
    app.start(
      prog.claim,
      { label, sleepSeconds },
      options.deadline === undefined ? undefined : { deadline: options.deadline },
    )
  );

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(JSON.stringify(started));
  }

  const run = started.run;

  await helpersH.waitUntil(
    async () => {
      const bodies = new Set(
        (await ledger.bodyStarts(url)).filter((start) => start.key === label).map((start) => start.body),
      );

      return bodies.has("assess") && bodies.has("verify") ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: `${label}: the assess body and the verify body standing` },
  );

  return run;
}

export async function pauseRun(app: H.Horsies, run: ClaimRun, label: string): Promise<void> {
  const paused = await app.pause(run, { reason: `${label}: pause` });

  assert.equal(paused.kind, "APPLIED", `${label}: pause ${JSON.stringify(paused)}`);
  await waitStatePausedOperator(app, run, `${label}: paused`);
}

export async function sendEvidence(
  app: H.Horsies,
  run: ClaimRun,
  label: string,
  matchKey: string,
  note: string,
): Promise<void> {
  const sent = await app.signal(run, Evidence, { note }, { matchKey });

  assert.equal(sent.kind, "SIGNALED", `${label}: signal ${JSON.stringify(sent)}`);
}

/** C1: paused while its sleep is open; the sleep and the pending step end while paused, the child (paused with its
 * parent) stays open, settle does not start; Evidence sent while paused; then resumed. */
export async function driveClaimOne(app: H.Horsies, prog: ClaimsProgram, url: string): Promise<ClaimRun> {
  const run = await startClaim(app, prog, url, "C1", C1_SLEEP_SECONDS);

  await waitStep(app, run, "SLEEP", false, "C1: the sleep open");
  await pauseRun(app, run, "C1");
  await sendEvidence(app, run, "C1", "C1", "c1-evidence");
  await ledger.openGate(url, gateName("assess", "C1"));
  await ledger.openGate(url, gateName("verify", "C1"));
  await waitStep(app, run, "SLEEP", true, "C1: the sleep ended while paused");
  await waitStep(app, run, "TASK", true, "C1: the pending step ended while paused");

  const childId = await invariants.stepRunId(app, run, 2, prog.verify);

  assert.ok(childId !== undefined, "C1: no verify child");

  if (childId === undefined) {
    throw new Error("C1: no verify child");
  }

  const childState = await app.state(prog.verify.ref(childId as H.WorkflowRunId));

  assert.equal(childState.kind, "FOUND", JSON.stringify(childState));

  if (childState.kind !== "FOUND") {
    throw new Error(JSON.stringify(childState));
  }

  const heldChild = childState.value.state;

  assert.equal(heldChild.kind, "PAUSED", JSON.stringify(heldChild));

  if (heldChild.kind === "PAUSED") {
    assert.equal(heldChild.pauseReason, "PARENT", JSON.stringify(heldChild));
  }

  const childSteps = await stepFacts(app, run, "CHILD");

  assert.equal(childSteps.length, 1, JSON.stringify(childSteps));
  assert.ok(
    childSteps[0] !== undefined && isStepOpen(childSteps[0]),
    `C1: child step while paused: ${JSON.stringify(childSteps)}`,
  );

  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind !== "FOUND") {
    throw new Error(JSON.stringify(state));
  }

  const held = state.value.state;

  assert.equal(held.kind, "PAUSED", JSON.stringify(held));

  if (held.kind === "PAUSED") {
    assert.equal(held.pauseReason, "OPERATOR", JSON.stringify(held));
  }

  assert.ok(
    !(await ledger.bodyStarts(url)).some((start) => start.body === "settle"),
    "C1: settle started while paused",
  );

  const resumed = await app.resume(run, { reason: "C1: resume" });

  assert.equal(resumed.kind, "APPLIED", `C1: resume ${JSON.stringify(resumed)}`);

  return run;
}

/** C2: paused while it waits for Evidence; Evidence is taken while paused; the deadline passes while paused. */
export async function driveClaimTwo(app: H.Horsies, prog: ClaimsProgram, url: string): Promise<ClaimRun> {
  const run = await startClaim(app, prog, url, "C2", SHORT_SLEEP_SECONDS, { deadline: C2_DEADLINE });

  await ledger.openGate(url, gateName("assess", "C2"));
  await waitStep(app, run, "WAIT_FOR_FIRST", false, "C2: the Evidence wait open");
  await pauseRun(app, run, "C2");
  await sendEvidence(app, run, "C2", "C2", "c2-evidence");
  await waitStep(app, run, "WAIT_FOR_FIRST", true, "C2: the Evidence wait ended while paused");

  return run;
}

/** C3: paused while it waits for Evidence; cancelled while paused. With `unmatchedEvidence`, an Evidence that no
 * wait matches is buffered first (the signal that the run never consumes). */
export async function driveClaimThree(
  app: H.Horsies,
  prog: ClaimsProgram,
  url: string,
  unmatchedEvidence = false,
): Promise<ClaimRun> {
  const run = await startClaim(app, prog, url, "C3", SHORT_SLEEP_SECONDS);

  await ledger.openGate(url, gateName("assess", "C3"));
  await waitStep(app, run, "WAIT_FOR_FIRST", false, "C3: the Evidence wait open");
  await pauseRun(app, run, "C3");

  if (unmatchedEvidence) {
    await sendEvidence(app, run, "C3", "C3-unmatched", "c3-evidence");
  }

  const cancelled = await app.cancel(run, {
    runningSteps: "STOP_RUNNING_STEPS",
    reason: "C3: cancel",
  });

  assert.equal(cancelled.kind, "APPLIED", `C3: cancel ${JSON.stringify(cancelled)}`);

  return run;
}

export interface ExpectedAttemptRun {
  readonly body: string;
  readonly key: string;
  readonly run: invariants.AnyTaskRunRef;
}

function countStart(starts: Map<string, Map<string, number>>, body: string, key: string): void {
  const byKey = starts.get(body) ?? new Map<string, number>();

  byKey.set(key, (byKey.get(key) ?? 0) + 1);
  starts.set(body, byKey);
}

function countOf(starts: Map<string, Map<string, number>>, body: string, key: string): number {
  return starts.get(body)?.get(key) ?? 0;
}

export async function checkAttemptsMatchLedger(
  app: H.Horsies,
  url: string,
  runs: readonly ExpectedAttemptRun[],
  effectOfBody?: ReadonlyMap<string, string>,
): Promise<void> {
  /** history_matches_effects, for task steps: for each `(body, key)` the attempts that `app.attempts` reads are as
   * many as the body starts of the ledger, and the completed attempts are as many as the effects of the body (the
   * effect has the name of the body unless `effectOfBody` names another). */
  const effects = new Map<string, Set<string>>();

  for (const effect of await ledger.effects(url)) {
    const keys = effects.get(effect.effect) ?? new Set<string>();

    keys.add(effect.key);
    effects.set(effect.effect, keys);
  }

  const starts = new Map<string, Map<string, number>>();

  for (const start of await ledger.bodyStarts(url)) {
    countStart(starts, start.body, start.key);
  }

  for (const item of runs) {
    const facts = await invariants.attempts(app, item.run);

    invariants.checkAttemptSequence(facts, { subject: `${item.body} ${item.key}` });

    const bodyStarts = countOf(starts, item.body, item.key);

    assert.equal(
      facts.length,
      bodyStarts,
      `${item.body} ${item.key}: ${String(facts.length)} attempts, ${String(bodyStarts)} body starts`,
    );

    const completed = facts.filter(
      (attempt) => attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
    ).length;

    const effect = effectOfBody?.get(item.body) ?? item.body;
    const applied = effects.get(effect)?.has(item.key) === true ? 1 : 0;

    assert.equal(
      completed,
      applied,
      `${item.body} ${item.key}: ${String(completed)} completed attempts, ${String(applied)} effects applied`,
    );
  }
}
