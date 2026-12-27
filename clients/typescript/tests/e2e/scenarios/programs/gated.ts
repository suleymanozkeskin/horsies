// A task whose body stands at a gate until the harness opens it, then applies one effect.
//
// Used by the control scenarios, where a run must be in a known place (a step running, a body at its gate) when a
// command arrives. The gate name is `<stage>:<label>`: one gate per stage and run label, so each run of a scenario opens
// its own gates. The body records its start (stage, label), waits at the gate, applies the effect (stage, label), and
// returns `Done`.
// A body that is asked to stop while it waits returns at once without its effect: a cooperative body, which the
// TypeScript client's seats can end.

import {
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Retry as RetryPolicy,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
} from "./common.ts";

/** The input of every gated body and every workflow of a control scenario: the run label (`P1`, `C2`, ...). */
export interface Label {
  readonly label: string;
}

export interface Done {
  readonly stage: string;
  readonly label: string;
}

export function stopRequested(attempt: Attempt): boolean {
  return attempt.stopRequest().kind === "STOP_REQUESTED";
}

export function gateName(stage: string, label: string): string {
  return `${stage}:${label}`;
}

export interface GatedTask {
  readonly definition: TaskDefinition<Label, Done, never>;
  readonly body: TaskImplementation;
}

/** The task `name` of the stage `stage`, on the seat kind of `mode`. A body that is not `cooperative` never looks at
 * its stop request: only the engine's forced stop ends it. */
export function gatedTask(
  name: string,
  stage: string,
  mode: Mode,
  options: { readonly retry?: RetryPolicy<never>; readonly cooperative?: boolean } = {},
): GatedTask {
  const cooperative = options.cooperative ?? true;

  const task = defineTask({
    name,
    input: h.object({ label: h.string() }),
    output: h.object({ stage: h.string(), label: h.string() }),
    execution: executionOf(mode),
    timeout: GATED_BODY_TIMEOUT,
    retry: options.retry ?? Retry.none(),
    retention: RETENTION,
  });

  const body = implement(task, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart(stage, value.label, facts);

    const closed = await ledger.waitGateOrStop(
      gateName(stage, value.label),
      () => cooperative && stopRequested(attempt),
    );

    if (closed !== undefined && closed.kind === "GATE_STOPPED") {
      return ok({ stage, label: value.label });
    }

    if (closed !== undefined) {
      throw new Error(`${stage} ${value.label}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect(stage, value.label, facts);

    return ok({ stage, label: value.label });
  });

  return { definition: task, body };
}
