// Shared reads and waits of group h (VER-01 to VER-04, CMP-07, OBS-01 and OBS-02).

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";

export { STEP_BOUND } from "./harness.ts";

/** Time between two reads of a waited state. Short against the step times of the scenarios (seconds). */
const POLL_MS = 200;

function monotonicMs(): number {
  return performance.now();
}

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

function durationMs(value: H.Duration): number {
  return value.microseconds / 1000;
}

/** Read until `read` gives a value that is not undefined or null; fail after `bound` naming `what`. */
export async function waitUntil<T>(
  read: () => Promise<T | null | undefined>,
  options: { readonly bound: H.Duration; readonly what: string },
): Promise<T> {
  const boundMs = durationMs(options.bound);
  const deadline = monotonicMs() + boundMs;

  for (;;) {
    const value = await read();

    if (value !== null && value !== undefined) {
      return value;
    }

    if (monotonicMs() >= deadline) {
      assert.fail(`${options.what}: not reached within ${String(boundMs / 1000)} s`);
    }

    await sleepMs(POLL_MS);
  }
}

function idRangeNotOpen(outcome: { readonly kind: string }): boolean {
  if (outcome.kind !== "NOT_SENT" && outcome.kind !== "NOT_STARTED") {
    return false;
  }

  const reason = (outcome as { readonly reason?: { readonly kind?: string; readonly code?: string } }).reason;

  return reason?.kind === "TRANSIENT_ERROR" && reason.code === "ID_RANGE_NOT_OPEN";
}

/** Make `call` again while it answers the transient ID_RANGE_NOT_OPEN of a fresh database, up to the bound. */
export async function whenRangeOpen<T extends { readonly kind: string }>(call: () => Promise<T>): Promise<T> {
  const deadline = monotonicMs() + durationMs(harness.ID_RANGE_OPEN_BOUND);

  for (;;) {
    const outcome = await call();

    if (!idRangeNotOpen(outcome) || monotonicMs() >= deadline) {
      return outcome;
    }

    await sleepMs(POLL_MS);
  }
}

export async function liveWorkerId(app: H.Horsies, pid: number): Promise<H.WorkerId> {
  return await waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      for (const facts of harness.liveWorkerFacts(health.value)) {
        if (facts.pid === pid && facts.state === "LIVE") {
          return facts.id;
        }
      }

      return undefined;
    },
    { bound: harness.WORKER_BOOT_BOUND, what: `the worker of pid ${String(pid)} live in ops.health()` },
  );
}

export async function waitForLiveWorkers(app: H.Horsies, count: number): Promise<void> {
  await waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      const live = harness.liveWorkerFacts(health.value).filter((worker) => worker.state === "LIVE");

      return live.length >= count ? true : undefined;
    },
    { bound: harness.WORKER_BOOT_BOUND, what: `${String(count)} live workers in ops.health()` },
  );
}

export async function startWorkflow<I, O, E>(
  app: H.Horsies,
  workflow: H.DurableFunctionDefinition<I, O, E>,
  input: I,
  options?: H.StartOptions,
): Promise<H.DurableRunRef<I, O, E>>;
export async function startWorkflow<I, O>(
  app: H.Horsies,
  workflow: H.GraphDefinition<I, O>,
  input: I,
  options?: H.StartOptions,
): Promise<H.GraphRunRef<I, O>>;
export async function startWorkflow(
  app: H.Horsies,
  workflow: unknown,
  input: unknown,
  options?: H.StartOptions,
): Promise<unknown> {
  const started = await whenRangeOpen(() =>
    (app.start as unknown as (
      workflow: unknown,
      input: unknown,
      options?: H.StartOptions,
    ) => Promise<{ readonly kind: string; readonly run?: unknown }>).call(app, workflow, input, options)
  );

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED" || started.run === undefined) {
    throw new Error(`start did not give a run: ${JSON.stringify(started)}`);
  }

  return started.run;
}

export function sameId<T extends { toText(): string }>(left: T, right: T): boolean {
  return left.toText() === right.toText();
}

export function sameIdSet<T extends { toText(): string }>(left: Iterable<T>, right: Iterable<T>): boolean {
  const first = [...left];
  const second = [...right];

  if (first.length !== second.length) {
    return false;
  }

  const used = new Set<number>();

  for (const item of first) {
    const index = second.findIndex((other, position) => !used.has(position) && sameId(item, other));

    if (index < 0) {
      return false;
    }

    used.add(index);
  }

  return true;
}

export function must<T>(value: T | undefined | null, message: string): T {
  if (value === undefined || value === null) {
    assert.fail(message);
  }

  return value;
}

export async function quarantineOf(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<H.Quarantine | undefined> {
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind !== "FOUND") {
    throw new Error(JSON.stringify(state));
  }

  const held = state.value.state;

  return held.kind === "QUARANTINED" ? held.quarantine : undefined;
}

export async function waitQuarantined(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  options: { readonly what: string },
): Promise<H.Quarantine> {
  return await waitUntil(
    async () => await quarantineOf(app, run),
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

export async function waitSuspendedIn(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
  options: { readonly what: string },
): Promise<void> {
  await waitUntil(
    async () => {
      const open = await helpers.openStepOfKind(app, run, kind);

      return open && await helpers.lastWakeUpSuspended(app, run) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

export async function eventsBetweenQuarantineAndUnblock(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  quarantine: H.QuarantineId,
): Promise<H.WorkflowRunEvent[]> {
  const events = (await invariants.history(app, run)).map((entry) => entry.event);
  const start = events.findIndex(
    (event) => event.kind === "WORKFLOW_RUN_QUARANTINED_EVENT" && sameId(event.quarantineId, quarantine),
  );

  assert.ok(start >= 0, `no quarantine event of ${quarantine.toText()} in the history`);

  const between: H.WorkflowRunEvent[] = [];

  for (const event of events.slice(start + 1)) {
    if (event.kind === "WORKFLOW_RUN_STATE_CHANGED_EVENT" && event.cause === "UNBLOCKED_BY_OPERATOR") {
      break;
    }

    between.push(event);
  }

  return between;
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
      { bound: harness.STEP_BOUND, what: `${String(count)} start(s) of ${body} for ${JSON.stringify(wanted)}` },
    );
  } catch (error) {
    const seen = (await ledger.bodyStarts(url)).map((start) => [start.body, start.key]);

    throw new Error(
      `${error instanceof Error ? error.message : String(error)}; the ledger holds the starts ${JSON.stringify(seen)}`,
      { cause: error },
    );
  }
}

export async function waitEffectKeys(url: string, effect: string, keys: Iterable<string>): Promise<void> {
  const wanted = [...keys].sort();

  await waitUntil(
    async () => {
      const applied = new Set(
        (await ledger.effects(url)).filter((item) => item.effect === effect).map((item) => item.key),
      );

      return wanted.every((key) => applied.has(key)) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: `the effect ${effect} for ${JSON.stringify(wanted)}` },
  );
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
    { bound: harness.STEP_BOUND, what: options.what },
  );

  return definition.ref(made as never);
}

export async function taskRunRefs<T>(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  definition: { ref(id: never): T },
  numbers: readonly number[],
): Promise<T[]> {
  const refs: T[] = [];

  for (const number of numbers) {
    const made = await invariants.stepRunId(app, run, number, definition);

    assert.ok(made !== undefined, `step ${String(number)} of ${run.id.toText()} made no run`);
    refs.push(definition.ref(made as never));
  }

  return refs;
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

function pairKey(first: string, second: string): string {
  return JSON.stringify([first, second]);
}

export interface ExpectedBodyStart {
  readonly body: string;
  readonly key: string;
  readonly count: number;
}

export async function checkBodyStarts(url: string, expected: readonly ExpectedBodyStart[]): Promise<void> {
  const counted = new Map<string, number>();

  for (const start of await ledger.bodyStarts(url)) {
    const key = pairKey(start.body, start.key);

    counted.set(key, (counted.get(key) ?? 0) + 1);
  }

  const wanted = new Map<string, number>();

  for (const item of expected) {
    const key = pairKey(item.body, item.key);

    assert.ok(!wanted.has(key), `two expected counts for ${item.body} ${item.key}`);
    wanted.set(key, item.count);
  }

  const actualEntries = [...counted.entries()].sort(([left], [right]) => left.localeCompare(right));
  const wantedEntries = [...wanted.entries()].sort(([left], [right]) => left.localeCompare(right));

  assert.deepEqual(actualEntries, wantedEntries, `body starts: ${JSON.stringify(actualEntries)}, expected ${JSON.stringify(wantedEntries)}`);
}

export interface ExpectedAttemptRun {
  readonly body: string;
  readonly key: string;
  readonly run: invariants.AnyTaskRunRef;
}

export async function checkAttemptsMatchLedger(
  app: H.Horsies,
  url: string,
  runs: readonly ExpectedAttemptRun[],
  effectOfBody?: ReadonlyMap<string, string>,
): Promise<void> {
  const effects = new Set((await ledger.effects(url)).map((effect) => pairKey(effect.effect, effect.key)));
  const starts = new Map<string, number>();

  for (const start of await ledger.bodyStarts(url)) {
    const label = pairKey(start.body, start.key);

    starts.set(label, (starts.get(label) ?? 0) + 1);
  }

  for (const item of runs) {
    const label = pairKey(item.body, item.key);
    const facts = await invariants.attempts(app, item.run);

    invariants.checkAttemptSequence(facts, { subject: `${item.body} ${item.key}` });

    assert.equal(
      facts.length,
      starts.get(label) ?? 0,
      `${item.body} ${item.key}: ${String(facts.length)} attempts, ${String(starts.get(label) ?? 0)} body starts`,
    );

    const completed = facts.filter(
      (attempt) => attempt.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
    ).length;
    const effect = effectOfBody?.get(item.body) ?? item.body;
    const applied = effects.has(pairKey(effect, item.key)) ? 1 : 0;

    assert.equal(
      completed,
      applied,
      `${item.body} ${item.key}: ${String(completed)} completed attempts, ${String(applied)} effects applied`,
    );
  }
}
