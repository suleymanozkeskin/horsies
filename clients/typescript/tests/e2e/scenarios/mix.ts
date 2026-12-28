// Helpers of the mode-mix scenarios: faults placed by the pid that a body recorded, the order of the events of a run
// that ends while a body runs, and the waits that bind them.

import assert from "node:assert/strict";

import * as H from "../../../perennial/src/index.ts";

import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  RECOVERY_BOOT_ALLOWANCE_MS,
  REAPER_PASS_INTERVAL_MS,
  STEP_BOUND,
  waitUntil,
  whenRangeOpen,
  type WorkerProcess,
} from "./harness.ts";
import { taskStatusWithin } from "./helpers.ts";
import { DEATH_SPAN_MS } from "./programs/common.ts";
import { microsOf, microsText, type Micros } from "./time.ts";

export const RECOVERY_BOUND = H.Duration.milliseconds(DEATH_SPAN_MS + 2 * REAPER_PASS_INTERVAL_MS + RECOVERY_BOOT_ALLOWANCE_MS);
/** From a worker kill to the end of the recovery: the 10 s death span (see harness.ts), two reaper passes, and the
 * boot of a worker. */

export const LOOP_BLOCK_BOUND = H.Duration.seconds(120);

export async function sendTask(
  app: H.Perennial,
  task: invariants.AnyTaskDefinition,
  value: unknown,
): Promise<invariants.AnyTaskRunRef> {
  const call = app.send as unknown as (
    task: invariants.AnyTaskDefinition,
    value: unknown,
  ) => Promise<{ readonly kind: string; readonly run?: invariants.AnyTaskRunRef }>;

  const sent = await whenRangeOpen(() =>
    call.call(app, task, value) as Promise<{ readonly kind: string; readonly run?: invariants.AnyTaskRunRef }>
  );

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  if (sent.kind !== "SENT" || sent.run === undefined) {
    throw new Error(`send did not give a run: ${JSON.stringify(sent)}`);
  }

  return sent.run;
}

export async function waitBodyStarts(
  url: string,
  body: string,
  key: string,
  count: number,
): Promise<ledger.BodyStart[]> {
  return await waitUntil(
    async () => {
      const starts = (await ledger.bodyStarts(url, body)).filter((start) => start.key === key);

      return starts.length >= count ? starts : undefined;
    },
    { bound: STEP_BOUND, what: `${String(count)} starts of ${body} ${key}` },
  );
}

export async function waitEffect(url: string, effect: string, key: string): Promise<void> {
  await waitUntil(
    async () => {
      const found = (await ledger.effects(url)).some((item) => item.effect === effect && item.key === key);

      return found ? true : undefined;
    },
    { bound: STEP_BOUND, what: `the effect ${effect} ${key}` },
  );
}

/** SIGKILL the child process `pid` of `worker` (a pid that a body recorded). It must be a child of this worker's tree,
 * and not the worker itself: the harness never signals a process that it did not start. */
export function killChild(worker: WorkerProcess, pid: number): void {
  const members = new Set(worker.descendants());

  assert.ok(
    members.has(pid),
    `pid ${String(pid)} is not a child of worker ${worker.name} (children ${JSON.stringify([...members].sort((a, b) => a - b))})`,
  );
  assert.notEqual(pid, worker.pid);
  process.kill(pid, "SIGKILL");
}

export async function taskStepRun(
  app: H.Perennial,
  root: invariants.AnyWorkflowRunRef,
  number: number,
  task: invariants.AnyTaskDefinition,
): Promise<invariants.AnyTaskRunRef> {
  const readRun = task.ref as unknown as (id: H.TaskRunId) => invariants.AnyTaskRunRef;

  const made = await waitUntil(
    async () => await invariants.stepRunId(app, root, number, task),
    { bound: STEP_BOUND, what: `the run of step ${String(number)} of ${root.id.toText()}` },
  );

  return readRun.call(task, made as H.TaskRunId);
}

export function attemptEndTime(attempt: H.AttemptFacts): Micros {
  assert.equal(attempt.kind, "ENDED", JSON.stringify(attempt));

  if (attempt.kind !== "ENDED") {
    throw new Error(`attempt is not ended: ${JSON.stringify(attempt)}`);
  }

  return microsOf(attempt.end.endedAt);
}

export function stateChangeTime(
  events: readonly invariants.HistoryEntry[],
  state: H.WorkflowRunStateCode,
  cause: H.StateChangeCause,
): H.Instant | undefined {
  for (const entry of events) {
    if (
      entry.event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT"
      && entry.event.state === state
      && entry.event.cause === cause
    ) {
      return entry.at;
    }
  }

  return undefined;
}

export async function waitStateChange(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  state: H.WorkflowRunStateCode,
  cause: H.StateChangeCause,
): Promise<H.Instant> {
  return await waitUntil(
    async () => stateChangeTime(await invariants.history(app, run), state, cause),
    { bound: STEP_BOUND, what: `${run.id.toText()} state ${state} by ${cause}` },
  );
}

export function endEventTime(events: readonly invariants.HistoryEntry[]): H.Instant {
  const ends = events
    .filter((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT")
    .map((entry) => entry.at);

  assert.equal(ends.length, 1, `${String(ends.length)} end events`);

  const first = ends[0];

  if (first === undefined) {
    throw new Error("no end event");
  }

  return first;
}

export async function effectTime(url: string, effect: string, key: string): Promise<Micros> {
  const times = await ledger.effectTimes(url, effect);
  const found = times.get(key);

  assert.ok(found !== undefined, `effect ${effect} ${key} was not applied: ${JSON.stringify([...times.keys()].sort())}`);

  if (found === undefined) {
    throw new Error(`effect ${effect} ${key} was not applied`);
  }

  return found;
}

export async function waitNotEnded(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<void> {
  const waited = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

  assert.equal(waited.kind, "STILL_OPEN", `${run.id.toText()} ended while a thread body still runs: ${JSON.stringify(waited)}`);
}


/** The common path of the cancel event and the deadline event of MIX-01 and MIX-02: each `(gate, effect)` of
 * `finished` opens and its effect is applied, then the run is stopped (an operator cancel, or its own deadline, which
 * the caller gave at the start) while the thread body stands at `threadGate`. The run is then ending and has not
 * ended, and the stop request reached `threadRun`; then the gate opens. Gives the time of the ENDING state change and
 * the end of the run.
 *
 * The next wake-up of the run writes the stop request, after the command wrote ENDING. A body that returns between the
 * two completes its step. */
export async function stopRunWhileThreadBodyRuns(
  app: H.Perennial,
  url: string,
  root: invariants.AnyWorkflowRunRef,
  key: string,
  options: {
    readonly byCancel: boolean;
    readonly finished: readonly (readonly [string, string])[];
    readonly threadRun: invariants.AnyTaskRunRef;
    readonly threadGate: string;
    readonly threadEffect: string;
  },
): Promise<{ readonly endingAt: H.Instant; readonly end: invariants.WaitLike }> {
  for (const [gate, effect] of options.finished) {
    await ledger.openGate(url, gate);
    await waitEffect(url, effect, key);
  }

  let cause: H.StateChangeCause;

  if (options.byCancel) {
    const cancelled = await app.cancel(root, {
      runningSteps: "STOP_RUNNING_STEPS",
      reason: "operator stops the run",
    });

    assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
    cause = "ENDING_BY_OPERATOR_CANCEL";
  } else {
    cause = "ENDING_BY_DEADLINE";
  }

  const endingAt = await waitStateChange(app, root, "ENDING", cause);
  const stopping = await taskStatusWithin(app, options.threadRun, "CANCELLING", { bound: STEP_BOUND });

  assert.ok(stopping.kind === "OPEN" && stopping.code === "CANCELLING", JSON.stringify(stopping));
  await waitNotEnded(app, root);

  const applied = (await ledger.effects(url)).some((effect) => effect.effect === options.threadEffect);

  assert.ok(!applied, "the thread body ended before its gate opened");
  await ledger.openGate(url, options.threadGate);

  return { endingAt, end: await invariants.waitWorkflow(app, root, STEP_BOUND) };
}

/** history_matches_effects: the thread body applied its effect after the run began to end; its attempt ended after
 * that and before the run's end event; the step ended cancelled by the workflow ending. */
export async function checkThreadStepEndedBetween(
  app: H.Perennial,
  url: string,
  root: invariants.AnyWorkflowRunRef,
  threadRun: invariants.AnyTaskRunRef,
  effect: string,
  key: string,
  endingAt: H.Instant,
): Promise<void> {
  const events = await invariants.history(app, root);
  const endedAt = microsOf(endEventTime(events));
  const appliedAt = await effectTime(url, effect, key);
  const attempts = await invariants.attempts(app, threadRun);

  assert.equal(attempts.length, 1, JSON.stringify(attempts));
  const attempt = attempts[0];

  assert.ok(attempt !== undefined, "the thread step has no attempt");
  const attemptEndedAt = attemptEndTime(attempt);
  const ending = microsOf(endingAt);

  assert.ok(
    ending <= appliedAt
      && appliedAt <= attemptEndedAt
      && attemptEndedAt <= endedAt,
    `order broken: ending ${microsText(ending)}, effect ${microsText(appliedAt)}, attempt end ${microsText(attemptEndedAt)}, run end ${microsText(endedAt)}`,
  );

  const outcome = await invariants.waitWorkflow(app, threadRun, H.Duration.microseconds(0));

  assert.equal(outcome.kind, "NOT_COMPLETED", JSON.stringify(outcome));
  const reason = outcome.reason as { readonly kind?: string; readonly code?: string };

  assert.equal(reason.kind, "CANCELLED", JSON.stringify(outcome));
  assert.equal(reason.code, "CANCELLED_BY_WORKFLOW_ENDING", JSON.stringify(outcome));
}

export function lostWakeUpCodes(events: readonly invariants.HistoryEntry[]): H.WakeUpEndCode[] {
  return invariants
    .eventsOf(events, "WAKE_UP_ENDED_EVENT")
    .map((event) => event.endedHow)
    .filter((code) => invariants.WAKE_UP_LOSS_CODES.has(code));
}
