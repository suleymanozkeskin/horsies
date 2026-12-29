// Shared reads and waits of group h (VER-01 to VER-04, CMP-07, OBS-01 and OBS-02). Helpers that other scenario groups
// share are defined once in `harness.ts`, `helpers.ts` and `invariants.ts` and re-exported here for the group h tests.

import assert from "node:assert/strict";
import { inspect } from "node:util";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as invariants from "./invariants.ts";

export { STEP_BOUND, liveWorkerId, waitUntil, whenRangeOpen } from "./harness.ts";

export {
  checkAttemptsMatchLedger,
  childRun,
  sentRun,
  waitBodyKeys,
  waitEffectKeys,
  waitForEnd,
  type ExpectedAttemptRun,
} from "./helpers.ts";

export { checkBodyStarts, sameIdSet, type ExpectedBodyStart } from "./invariants.ts";

export async function startWorkflow<I, O, E>(
  app: H.Perennial,
  workflow: H.DurableFunctionDefinition<I, O, E>,
  input: I,
  options?: H.StartOptions,
): Promise<H.DurableRunRef<I, O, E>>;
export async function startWorkflow<I, O>(
  app: H.Perennial,
  workflow: H.GraphDefinition<I, O>,
  input: I,
  options?: H.StartOptions,
): Promise<H.GraphRunRef<I, O>>;
export async function startWorkflow(
  app: H.Perennial,
  workflow: unknown,
  input: unknown,
  options?: H.StartOptions,
): Promise<unknown> {
  const started = await harness.whenRangeOpen(() =>
    (app.start as unknown as (
      workflow: unknown,
      input: unknown,
      options?: H.StartOptions,
    ) => Promise<{ readonly kind: string; readonly run?: unknown }>).call(app, workflow, input, options)
  );

  assert.equal(started.kind, "STARTED", inspect(started, { depth: 3 }));

  if (started.kind !== "STARTED" || started.run === undefined) {
    throw new Error(`start did not give a run: ${inspect(started, { depth: 3 })}`);
  }

  return started.run;
}

export function must<T>(value: T | undefined | null, message: string): T {
  if (value === undefined || value === null) {
    assert.fail(message);
  }

  return value;
}

export async function quarantineOf(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<H.Quarantine | undefined> {
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind !== "FOUND") {
    throw new Error(JSON.stringify(state));
  }

  const held = state.value.state;

  return held.kind === "QUARANTINED" ? held.quarantine : undefined;
}

export async function waitQuarantined(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  options: { readonly what: string },
): Promise<H.Quarantine> {
  return await harness.waitUntil(
    async () => await quarantineOf(app, run),
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

export async function waitSuspendedIn(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
  options: { readonly what: string },
): Promise<void> {
  await harness.waitUntil(
    async () => ((await helpers.suspendedInStepOfKind(app, run, kind)) ? true : undefined),
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

export async function eventsBetweenQuarantineAndUnblock(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  quarantine: H.QuarantineId,
): Promise<H.WorkflowRunEvent[]> {
  const events = (await invariants.history(app, run)).map((entry) => entry.event);

  const start = events.findIndex(
    (event) => event.kind === "WORKFLOW_RUN_QUARANTINED_EVENT" && invariants.isSameId(event.quarantineId, quarantine),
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

export async function taskRunRefs<T>(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  definition: { ref(id: never): T; readonly kind?: string },
  numbers: readonly number[],
): Promise<T[]> {
  const refs: T[] = [];

  for (const number of numbers) {
    const made = await invariants.stepRunId(app, run, number, definition);

    assert.ok(made !== undefined, `step ${String(number)} of ${run.id.toText()} made no run`);
    refs.push(helpers.refOfDefinition(definition, made as H.TaskRunId | H.WorkflowRunId, `step ${String(number)} of ${run.id.toText()}`));
  }

  return refs;
}
