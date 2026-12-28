// Shared reads and waits of the ported scenarios (the Python helpers_a and helpers_e pieces that they call).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";

import * as H from "../../../perennial/src/index.ts";

import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  POLL_MS,
  STEP_BOUND,
  durationMs,
  monotonicMs,
  openApp,
  parseProcessTable,
  sleepMs,
  waitUntil,
} from "./harness.ts";
import { microsOf, type Micros } from "./time.ts";

export { RECOVERY_BOUND, STEP_BOUND } from "./harness.ts";

/** True while the process `pid` exists and is not a zombie. A failure of `ps` is an error, not "process gone". */
export function processAlive(pid: number): boolean {
  const listing = spawnSync("ps", ["-ax", "-o", "pid=,ppid=,stat="], { encoding: "utf8" });
  const table = parseProcessTable(listing);
  const row = table.get(pid);

  return row !== undefined && !row.stat.startsWith("Z");
}

/** Check that a run id that a step made has the kind of `definition`: a task id for a task, a workflow id for a
 * durable function or a graph. */
export function assertRunKind(
  definition: { readonly kind?: string },
  made: { readonly kind: string },
  subject: string,
): void {
  const expected = definition.kind === "TASK"
    ? "TASK_RUN_ID"
    : definition.kind === "DURABLE_FUNCTION" || definition.kind === "GRAPH"
      ? "WORKFLOW_RUN_ID"
      : undefined;

  assert.ok(expected !== undefined, `${subject}: definition ${JSON.stringify(definition.kind)} makes no run`);
  assert.equal(made.kind, expected, `${subject}: run id ${JSON.stringify(made)} is not of kind ${expected}`);
}

/** The ref of `definition` for the run id `made`, once the step made it; the id must have the kind of the
 * definition (a task run id for a task, a workflow run id for a durable function or a graph). */
export type AnyRunDefinition<T> =
  | { readonly kind?: string; ref(id: H.TaskRunId): T }
  | { readonly kind?: string; ref(id: H.WorkflowRunId): T };

export function refOfDefinition<T>(
  definition: AnyRunDefinition<T>,
  made: H.TaskRunId | H.WorkflowRunId,
  subject: string,
): T {
  assertRunKind(definition, made, subject);

  switch (definition.kind) {
    case "TASK":
      assert.equal(made.kind, "TASK_RUN_ID", `${subject}: ${JSON.stringify(made)} is not a task run id`);

      return (definition as { ref(id: H.TaskRunId): T }).ref(made as H.TaskRunId);
    case "DURABLE_FUNCTION":
    case "GRAPH":
      assert.equal(made.kind, "WORKFLOW_RUN_ID", `${subject}: ${JSON.stringify(made)} is not a workflow run id`);

      return (definition as { ref(id: H.WorkflowRunId): T }).ref(made as H.WorkflowRunId);
    case undefined:
      assert.fail(`${subject}: definition without a kind makes no run`);
    default:
      assert.fail(`${subject}: definition ${JSON.stringify(definition.kind)} makes no run`);
  }
}

export async function childRun<T>(
  app: H.Perennial,
  parent: invariants.AnyWorkflowRunRef,
  step: number | string,
  definition: AnyRunDefinition<T>,
  options: { readonly what: string },
): Promise<T> {
  const made = await waitUntil(
    async () => await invariants.stepRunId(app, parent, step, definition),
    { bound: STEP_BOUND, what: options.what },
  );

  return refOfDefinition(definition, made, options.what);
}

/** The ref of the run that the send or the start step `step` of `parent` made, once the step is recorded. The step runs
 * no definition, so `app.step` refuses it: the list of the steps gives its run. */
export async function sentRun<T>(
  app: H.Perennial,
  parent: invariants.AnyWorkflowRunRef,
  step: number,
  definition: AnyRunDefinition<T>,
  options: { readonly what: string },
): Promise<T> {
  const facts = await waitUntil(
    async () => (await invariants.steps(app, parent)).find((candidate) => candidate.number === step),
    { bound: STEP_BOUND, what: options.what },
  );

  return refOfDefinition(definition, invariants.stepHasRun(facts).runId, options.what);
}

export async function waitBodyKeys(
  url: string,
  body: string,
  keys: Iterable<string>,
  options: { readonly count?: number } = {},
): Promise<void> {
  const count = options.count ?? 1;
  const wanted = [...keys].sort();

  try {
    await waitUntil(
      async () => {
        const started = new Map<string, number>();

        for (const start of await ledger.bodyStarts(url, body)) {
          started.set(start.key, (started.get(start.key) ?? 0) + 1);
        }

        return wanted.every((key) => (started.get(key) ?? 0) >= count) ? true : undefined;
      },
      { bound: STEP_BOUND, what: `${String(count)} start(s) of ${body} for ${JSON.stringify(wanted)}` },
    );
  } catch (error) {
    const seen = (await ledger.bodyStarts(url)).map((start) => [start.body, start.key]);

    throw new Error(`${error instanceof Error ? error.message : String(error)}; the ledger holds the starts ${JSON.stringify(seen)}`, {
      cause: error,
    });
  }
}

export async function waitEffectKeys(url: string, effect: string, keys: Iterable<string>): Promise<void> {
  const wanted = [...keys];

  await waitUntil(
    async () => {
      const applied = new Set((await ledger.effects(url)).filter((item) => item.effect === effect).map((item) => item.key));

      return wanted.every((key) => applied.has(key)) ? true : undefined;
    },
    { bound: STEP_BOUND, what: `the effect ${effect} for ${JSON.stringify(wanted)}` },
  );
}

export function openGateFor(url: string, gate: string): Promise<void> {
  return ledger.openGate(url, gate);
}

/** The status of `run` once it is open with `code`; a run that is not so when `bound` ends gives the status that it has
 * then, for the assertion of the caller. */
export async function taskStatusWithin(
  app: H.Perennial,
  run: invariants.AnyTaskRunRef,
  code: H.TaskRunStateCode,
  options: { readonly bound: H.Duration },
): Promise<H.TaskRunState> {
  const deadline = monotonicMs() + durationMs(options.bound);

  for (;;) {
    const found = await app.state(run);

    if (found.kind !== "FOUND") {
      throw new Error(`state of ${run.id.toText()}: ${JSON.stringify(found)}`);
    }

    const status = found.value.state;

    if ((status.kind === "OPEN" && status.code === code) || monotonicMs() >= deadline) {
      return status;
    }

    await sleepMs(POLL_MS);
  }
}

export async function openStepOfKind(app: H.Perennial, run: invariants.AnyWorkflowRunRef, kind: H.StepKind): Promise<boolean> {
  return (await invariants.steps(app, run)).some(
    (step) => (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED") && step.kind === kind,
  );
}

export async function waitForOpenStep(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
  options: { readonly what: string },
): Promise<void> {
  await waitUntil(
    async () => ((await openStepOfKind(app, run, kind)) ? true : undefined),
    { bound: STEP_BOUND, what: options.what },
  );
}

/** The ends of a wake-up whose run waits: for an event only, or also for a time. */
export const WAITING_WAKE_UP_ENDS: ReadonlySet<string> = new Set(["SUSPENDED", "RE_ARMED"]);

export async function lastWakeUpSuspended(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<boolean> {
  const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
  const last = wakeUps[wakeUps.length - 1];

  return last !== undefined && WAITING_WAKE_UP_ENDS.has(last.endedHow) && await invariants.openWakeUpCount(app) === 0;
}

export async function suspendedInStepOfKind(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<boolean> {
  return (await openStepOfKind(app, run, kind)) && await lastWakeUpSuspended(app, run);
}

export async function stepRecordTimes(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<[Micros, H.StepStateCode][]> {
  return (await invariants.history(app, run))
    .filter(
      (entry): entry is invariants.HistoryEntry & { readonly event: H.StepRecordedEvent } =>
        entry.event.kind === "STEP_RECORDED_EVENT" && entry.event.stepKind === kind,
    )
    .map((entry) => [microsOf(entry.at), entry.event.state]);
}

export async function stepNumbersOfKind(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<number[]> {
  return (await invariants.steps(app, run)).filter((step) => step.kind === kind).map((step) => step.number);
}

/** One expected task run of a ledger body and key, as a list item (the map form keys the same run by
 * `invariants.pairKey(body, key)`). */
export interface ExpectedAttemptRun {
  readonly body: string;
  readonly key: string;
  readonly run: invariants.AnyTaskRunRef;
}

function attemptRunMap(expected: readonly ExpectedAttemptRun[]): Map<string, invariants.AnyTaskRunRef> {
  const runs = new Map<string, invariants.AnyTaskRunRef>();

  for (const item of expected) {
    const label = invariants.pairKey(item.body, item.key);

    assert.ok(!runs.has(label), `two expected runs for ${item.body} ${item.key}`);
    runs.set(label, item.run);
  }

  return runs;
}

export async function checkAttemptsMatchLedger(
  app: H.Perennial,
  url: string,
  expectedRuns: ReadonlyMap<string, invariants.AnyTaskRunRef> | readonly ExpectedAttemptRun[],
  effectOfBody?: ReadonlyMap<string, string>,
): Promise<void> {
  const runs = Array.isArray(expectedRuns)
    ? attemptRunMap(expectedRuns as readonly ExpectedAttemptRun[])
    : expectedRuns as ReadonlyMap<string, invariants.AnyTaskRunRef>;

  const effects = new Map((await ledger.effects(url)).map((effect) => [invariants.pairKey(effect.effect, effect.key), effect]));
  const allStarts = await ledger.bodyStarts(url);
  const starts = new Map<string, number>();

  for (const start of allStarts) {
    const label = invariants.pairKey(start.body, start.key);

    starts.set(label, (starts.get(label) ?? 0) + 1);
  }

  for (const [label, run] of runs) {
    const [body, key] = invariants.decodePairKey(label);
    const facts = await invariants.attempts(app, run);

    invariants.checkAttemptSequence(facts, { subject: `${body} ${key}` });
    const startsHere = allStarts.filter((start) => start.body === body && start.key === key);

    invariants.checkAttemptStarts(startsHere, facts, { subject: `${body} ${key}` });

    assert.equal(
      facts.length,
      starts.get(label) ?? 0,
      `${body} ${key}: ${String(facts.length)} attempts, ${String(starts.get(label) ?? 0)} body starts`,
    );

    const completed = facts.filter(
      (attempt): attempt is Extract<H.AttemptFacts, { readonly kind: "ENDED" }> =>
        attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
    );

    const effect = effectOfBody?.get(body) ?? body;
    const applied = effects.get(invariants.pairKey(effect, key));

    assert.equal(
      completed.length,
      applied === undefined ? 0 : 1,
      `${body} ${key}: ${String(completed.length)} completed attempts, ${applied === undefined ? 0 : 1} effects applied`,
    );

    if (applied !== undefined) {
      assert.deepEqual(
        completed.map((attempt) => attempt.number),
        [applied.attempt],
        `${body} ${key}: completed attempts ${JSON.stringify(completed.map((attempt) => attempt.number))}, but the effect was applied by attempt ${String(applied.attempt)}`,
      );
    }
  }
}

export async function checkFreshAppReads(
  definitions: H.Definitions,
  url: string,
  outcomes: readonly (readonly [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown])[],
): Promise<void> {
  await openApp(definitions, url, async (fresh) => {
    for (const [run, outcome] of outcomes) {
      const read = await invariants.waitWorkflow(fresh, run, H.Duration.microseconds(0));

      assert.deepEqual(read, outcome, `${run.id.toText()}: a fresh app read ${JSON.stringify(read)}, expected ${JSON.stringify(outcome)}`);
    }
  });
}

export async function waitForEnd(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
  options: { readonly bound: H.Duration },
): Promise<invariants.WaitLike> {
  const outcome = await invariants.waitWorkflow(app, run, options.bound);

  if (outcome.kind !== "STILL_OPEN") {
    return outcome;
  }

  const readState = app.state as unknown as (
    run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
  ) => Promise<{ readonly kind: string }>;

  const state = await readState.call(app, run);
  const kinds = (await invariants.history(app, run as invariants.AnyWorkflowRunRef)).map((entry) => entry.event.kind);
  const bound = durationMs(options.bound) / 1000;

  assert.fail(
    `run ${run.id.toText()} did not end within ${String(bound)} s: ${JSON.stringify(outcome)}; state ${JSON.stringify(state)}; history ${JSON.stringify(kinds)}`,
  );
}

/** The answer of a signal in one word: the delivery of an accepted signal, the reason of a refused one. */
export function signalAnswer(
  outcome:
    | { readonly kind: "SIGNALED"; readonly sent: { readonly delivery: string } }
    | { readonly kind: "NOT_SIGNALED"; readonly reason: { readonly kind: string } }
    | { readonly kind: "MAYBE_SIGNALED" | "MAYBE_KEYED_SIGNALED" },
): string {
  switch (outcome.kind) {
    case "SIGNALED":
      return outcome.sent.delivery;
    case "NOT_SIGNALED":
      return outcome.reason.kind;
    case "MAYBE_SIGNALED":
    case "MAYBE_KEYED_SIGNALED":
      return outcome.kind;
  }
}

export async function describeRun(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<string> {
  const state = await app.state(run);
  const stepFacts = await invariants.steps(app, run);
  const kinds = (await invariants.history(app, run)).map((entry) => entry.event.kind);

  return `state ${JSON.stringify(state)}; steps ${JSON.stringify(stepFacts)}; history ${JSON.stringify(kinds)}`;
}
