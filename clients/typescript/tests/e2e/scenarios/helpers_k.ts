// Shared waits and checks of group k (CMP-01, CTL-04, CTL-06, CTL-07, GRF-01, GRF-02).

import assert from "node:assert/strict";
import { isDeepStrictEqual } from "node:util";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";

export { STEP_BOUND } from "./harness.ts";

const ZERO_WAIT = H.Duration.microseconds(0);

/** outcome_everywhere for a task run: `app.wait` matches and `app.state` reads the end. */
export async function checkTaskEndReads(
  app: H.Perennial,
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
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  wanted: H.WorkflowRunState,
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

