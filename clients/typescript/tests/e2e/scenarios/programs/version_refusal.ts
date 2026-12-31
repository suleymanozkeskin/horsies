// Scenario OBS-01, a refused version move: the durable function `obs01_refused_move` in two versions that record
// different first steps, so a run that recorded the step of version 1 cannot move to version 2.
//
// Version 1 runs `obs01_first`, waits for the signal `obs01_move_go` and completes. Version 2 runs `obs01_other` first.

import {
  Duration,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import { BODY_TIMEOUT, RETENTION, type WorkerProfileOptions, scenarioDefinitions } from "./common.ts";

const WORKFLOW_DEADLINE = Duration.minutes(15);

/** Far above the scenario: only a missing signal reaches it. */
const SIGNAL_WINDOW = Duration.minutes(10);

export const MoveGo = defineSignal({
  name: "obs01_move_go",
  payload: h.object({ label: h.string() }),
  bufferLimit: 2,
  matchKey: "REQUIRED",
});

export interface MoveIn {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly versionOne: DurableFunctionDefinition<MoveIn, MoveIn, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const stepTask = (name: string) => {
    const definition = defineTask({
      name,
      input: h.object({ label: h.string() }),
      output: h.object({ label: h.string() }),
      execution: "SHARED_ASYNC",
      timeout: BODY_TIMEOUT,
      retention: RETENTION,
    });

    const body = implement(definition, async (_attempt: Attempt, value) => ok({ label: value.label }));

    return { definition, body };
  };

  const first = stepTask("obs01_first");
  const other = stepTask("obs01_other");

  const versionOf = (version: number, step: TaskDefinition<MoveIn, MoveIn, never>) => {
    const definition = defineDurableFunction({
      name: "obs01_refused_move",
      version,
      input: h.object({ label: h.string() }),
      output: h.object({ label: h.string() }),
      execution: "SHARED_ASYNC",
      deadline: RunDeadline.after(WORKFLOW_DEADLINE),
      retention: RETENTION,
      signals: [MoveGo],
    });

    const body = implement(definition, async (ctx, value) => {
      const ran = await ctx.runStep(step, value);

      if (ran.kind === "NOT_COMPLETED") {
        return ran;
      }

      const waited = await ctx.wait(MoveGo.arrival({ matchKey: value.label }), { until: SIGNAL_WINDOW });

      if (waited.kind !== "SIGNAL_RECEIVED") {
        throw new Error(`obs01_refused_move ${value.label}: no signal (${waited.kind})`);
      }

      return ok({ label: value.label });
    });

    return { definition, body };
  };

  const versionOne = versionOf(1, first.definition);
  const versionTwo = versionOf(2, other.definition);

  cached = {
    definitions: scenarioDefinitions({ tasks: [first.body, other.body], workflows: [versionOne.body, versionTwo.body] }),
    versionOne: versionOne.definition,
  };

  return cached;
}

export function profile(): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 4 };
}

export function workerName(): string {
  return "obs01-refused-move";
}
