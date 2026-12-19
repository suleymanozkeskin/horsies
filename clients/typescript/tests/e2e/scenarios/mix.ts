// Helpers of the mode-mix scenarios: faults placed by the pid that a body recorded, the order of the events of a run
// that ends while a body runs, and the waits that bind them.

import assert from "node:assert/strict";

import * as H from "../../../horsies/src/index.ts";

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
import { DEATH_SPAN_MS } from "./programs/common.ts";

export const RECOVERY_BOUND = H.Duration.milliseconds(DEATH_SPAN_MS + 2 * REAPER_PASS_INTERVAL_MS + RECOVERY_BOOT_ALLOWANCE_MS);
/** From a worker kill to the end of the recovery: the 10 s death span (see harness.ts), two reaper passes, and the
 * boot of a worker. */

export const LOOP_BLOCK_BOUND = H.Duration.seconds(120);

export async function startRun(
  app: H.Horsies,
  workflow: invariants.AnyWorkflowDefinition,
  value: unknown,
  options?: H.StartOptions,
): Promise<invariants.AnyWorkflowRunRef> {
  const call = app.start as unknown as (
    workflow: invariants.AnyWorkflowDefinition,
    value: unknown,
    options?: H.StartOptions,
  ) => Promise<{ readonly kind: string; readonly run?: invariants.AnyWorkflowRunRef }>;

  const started = await whenRangeOpen(() =>
    call.call(app, workflow, value, options) as Promise<{ readonly kind: string; readonly run?: invariants.AnyWorkflowRunRef }>
  );

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED" || started.run === undefined) {
    throw new Error(`start did not give a run: ${JSON.stringify(started)}`);
  }

  return started.run;
}

export async function sendTask(
  app: H.Horsies,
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
  app: H.Horsies,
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

export function attemptEndTime(attempt: H.AttemptFacts): Date {
  assert.equal(attempt.kind, "ENDED", JSON.stringify(attempt));

  if (attempt.kind !== "ENDED") {
    throw new Error(`attempt is not ended: ${JSON.stringify(attempt)}`);
  }

  return attempt.end.endedAt;
}

export function stateChangeTime(
  events: readonly invariants.HistoryEntry[],
  state: H.WorkflowRunStateCode,
  cause: H.StateChangeCause,
): Date | undefined {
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
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  state: H.WorkflowRunStateCode,
  cause: H.StateChangeCause,
): Promise<Date> {
  return await waitUntil(
    async () => stateChangeTime(await invariants.history(app, run), state, cause),
    { bound: STEP_BOUND, what: `${run.id.toText()} state ${state} by ${cause}` },
  );
}

export function endEventTime(events: readonly invariants.HistoryEntry[]): Date {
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

export async function effectTime(url: string, effect: string, key: string): Promise<Date> {
  const times = await ledger.effectTimes(url, effect);
  const found = times.get(key);

  assert.ok(found !== undefined, `effect ${effect} ${key} was not applied: ${JSON.stringify([...times.keys()].sort())}`);

  if (found === undefined) {
    throw new Error(`effect ${effect} ${key} was not applied`);
  }

  return found;
}

export async function waitNotEnded(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<void> {
  const waited = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

  assert.equal(waited.kind, "STILL_OPEN", `${run.id.toText()} ended while a thread body still runs: ${JSON.stringify(waited)}`);
}

const LOST_WAKE_UP_CODES: ReadonlySet<H.WakeUpEndCode> = new Set([
  "WORKER_LOST",
  "LOST_WITH_SHARED_CHILD_PROCESS",
  "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP",
  "BLOCKED_SHARED_EVENT_LOOP",
  "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS",
  "STUCK_CHILD_KILLED",
]);

export function lostWakeUpCodes(events: readonly invariants.HistoryEntry[]): H.WakeUpEndCode[] {
  return invariants
    .eventsOf(events, "WAKE_UP_ENDED_EVENT")
    .map((event) => event.endedHow)
    .filter((code) => LOST_WAKE_UP_CODES.has(code));
}
