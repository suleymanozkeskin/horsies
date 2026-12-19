// Shared waits and checks of group k (CMP-01, CTL-04, CTL-06, CTL-07, GRF-01, GRF-02).

import assert from "node:assert/strict";
import { isDeepStrictEqual } from "node:util";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";

export { STEP_BOUND } from "./harness.ts";

const ZERO_WAIT = H.Duration.microseconds(0);

/** The outcome of a run that must end within `bound`; a run that stays open fails with its state. */
export async function waitEnd(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
  options: { readonly bound: H.Duration },
): Promise<unknown> {
  const outcome = await invariants.waitWorkflow(app, run, options.bound);

  if (outcome.kind !== "STILL_OPEN") {
    return outcome;
  }

  const readState = app.state as unknown as (
    run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
  ) => Promise<{ readonly kind: string; readonly value?: unknown }>;

  const state = await readState.call(app, run);
  const boundSeconds = harness.durationMs(options.bound) / 1000;

  assert.fail(
    `run ${run.id.toText()} did not end within ${String(boundSeconds)} s: ${JSON.stringify(outcome)}; state ${JSON.stringify(state)}`,
  );
}

/** outcome_everywhere for a task run: `app.wait` matches and `app.state` reads the end. */
export async function checkTaskEndReads(
  app: H.Horsies,
  run: invariants.AnyTaskRunRef,
  end: H.RunEndKind,
  matches: (outcome: unknown) => boolean,
  options: { readonly subject: string },
): Promise<unknown> {
  const waited = await invariants.waitWorkflow(app, run, ZERO_WAIT);

  assert.ok(matches(waited), `${options.subject}: wait read ${JSON.stringify(waited)}`);
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", `${options.subject}: ${JSON.stringify(state)}`);

  if (state.kind === "FOUND") {
    assert.equal(
      state.value.state.kind,
      "ENDED",
      `${options.subject}: state ${JSON.stringify(state.value.state)}`,
    );
    assert.equal(
      state.value.state.end,
      end,
      `${options.subject}: state ${JSON.stringify(state.value.state)}, expected ${end}`,
    );
  }

  return waited;
}

/** Wait until the state of `run` equals `wanted`. */
export async function waitState(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  wanted: H.WorkflowRunStatus,
  options: { readonly what: string },
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const state = await app.state(run);

      assert.equal(state.kind, "FOUND", JSON.stringify(state));

      if (state.kind !== "FOUND") {
        throw new Error(JSON.stringify(state));
      }

      return isDeepStrictEqual(state.value.state, wanted) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

/** True when the process `pid` exists (a signal 0 gave no ESRCH). */
export function processAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);

    return true;
  } catch (error) {
    if ((error as { readonly code?: string }).code === "ESRCH") {
      return false;
    }

    throw error;
  }
}
