// Shared reads and waits of the ported scenarios (the Python helpers_a and helpers_e pieces that they call).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";

import * as H from "../../../horsies/src/index.ts";

import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  STEP_BOUND,
  durationMs,
  openApp,
  waitUntil,
} from "./harness.ts";

export { RECOVERY_BOUND, STEP_BOUND } from "./harness.ts";

/** True while the process `pid` exists and is not a zombie. */
export function processAlive(pid: number): boolean {
  const listing = spawnSync("ps", ["-o", "stat=", "-p", String(pid)], { encoding: "utf8" });

  if (listing.status !== 0) {
    return false;
  }

  const stat = listing.stdout.trim();

  return stat.length > 0 && !stat.startsWith("Z");
}

export async function childRun<T>(
  app: H.Horsies,
  parent: invariants.AnyWorkflowRunRef,
  step: number | string,
  definition: { ref(id: never): T },
  options: { readonly what: string },
): Promise<T> {
  const made = await waitUntil(
    async () => await invariants.stepRunId(app, parent, step, definition),
    { bound: STEP_BOUND, what: options.what },
  );

  return definition.ref(made as never);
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

export async function openStepOfKind(app: H.Horsies, run: invariants.AnyWorkflowRunRef, kind: H.StepKind): Promise<boolean> {
  return (await invariants.steps(app, run)).some(
    (step) => (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED") && step.kind === kind,
  );
}

export async function waitForOpenStep(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
  options: { readonly what: string },
): Promise<void> {
  await waitUntil(
    async () => ((await openStepOfKind(app, run, kind)) ? true : undefined),
    { bound: STEP_BOUND, what: options.what },
  );
}

export async function lastWakeUpSuspended(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<boolean> {
  const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
  const last = wakeUps[wakeUps.length - 1];

  return last !== undefined && last.endedHow === "SUSPENDED";
}

export async function suspendedInStepOfKind(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<boolean> {
  return (await openStepOfKind(app, run, kind)) && await lastWakeUpSuspended(app, run);
}

export async function stepRecordTimes(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<[Date, H.StepStateCode][]> {
  return (await invariants.history(app, run))
    .filter(
      (entry): entry is invariants.HistoryEntry & { readonly event: H.StepRecordedEvent } =>
        entry.event.kind === "STEP_RECORDED_EVENT" && entry.event.stepKind === kind,
    )
    .map((entry) => [entry.at, entry.event.state]);
}

export async function stepNumbersOfKind(
  app: H.Horsies,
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
  app: H.Horsies,
  url: string,
  expectedRuns: ReadonlyMap<string, invariants.AnyTaskRunRef> | readonly ExpectedAttemptRun[],
  effectOfBody?: ReadonlyMap<string, string>,
): Promise<void> {
  const runs = Array.isArray(expectedRuns)
    ? attemptRunMap(expectedRuns as readonly ExpectedAttemptRun[])
    : expectedRuns as ReadonlyMap<string, invariants.AnyTaskRunRef>;

  const effects = new Set((await ledger.effects(url)).map((effect) => invariants.pairKey(effect.effect, effect.key)));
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
      (attempt) => attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
    ).length;

    const effect = effectOfBody?.get(body) ?? body;
    const applied = effects.has(invariants.pairKey(effect, key)) ? 1 : 0;

    assert.equal(completed, applied, `${body} ${key}: ${String(completed)} completed attempts, ${String(applied)} effects applied`);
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
  app: H.Horsies,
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

export async function describeRun(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<string> {
  const state = await app.state(run);
  const stepFacts = await invariants.steps(app, run);
  const kinds = (await invariants.history(app, run)).map((entry) => entry.event.kind);

  return `state ${JSON.stringify(state)}; steps ${JSON.stringify(stepFacts)}; history ${JSON.stringify(kinds)}`;
}
