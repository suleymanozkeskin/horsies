// Scenario MOD-05, the seat of a wake-up: durable functions that tell where their code runs.
//
// `tellSeats(mode)`, one for each seat mode of a wake-up, records the process of its code, sleeps past its linger, and
// records the process of the next wake-up. The TypeScript client has no wake-ups on thread seats
// (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`), so the program has no blocking durable function.
//
// The worker has children of both modes: `ISOLATED_CHILDREN` isolated ones and one shared async one.

import {
  Duration,
  defineDurableFunction,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type Worker,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";

import {
  MAX_DRAIN_TIME,
  MODES,
  RETENTION,
  SHUTDOWN_WAIT_LIMIT,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  executionOf,
  scenarioDefinitions,
  type PortedMode,
} from "./common.ts";

export const ISOLATED_CHILDREN = 2;
export const SHARED_SEATS = 2;

/** The child processes of the worker: the isolated ones and the shared async one. */
export const CHILDREN = ISOLATED_CHILDREN + 1;

/** A sleep suspends the wake-up; the end of the sleep begins the next one. */
export const SLEEP = Duration.seconds(1);

export interface SeatIn {
  readonly key: string;
}

/** The process that ran each of the two wake-ups of a run. */
export interface PidsOfWakeUps {
  readonly first: number;
  readonly second: number;
}

export type TellSeats = DurableFunctionDefinition<SeatIn, PidsOfWakeUps, never>;

export interface Program {
  readonly definitions: DefinitionsType;
  readonly tellSeats: Readonly<Record<PortedMode, TellSeats>>;
}

function tellSeatsOf(mode: PortedMode): { readonly definition: TellSeats; readonly body: WorkflowImplementation } {
  const definition = defineDurableFunction({
    name: `wake_up_seats_tell_${mode}`,
    version: 1,
    input: h.object({ key: h.string() }),
    output: h.object({ first: h.int(), second: h.int() }),
    execution: executionOf(mode),
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const body = implement(definition, async (ctx, _value) => {
    const first = await ctx.record(h.int(), () => process.pid);

    await ctx.sleep(SLEEP);
    const second = await ctx.record(h.int(), () => process.pid);

    if (first.kind !== "OK" || second.kind !== "OK") {
      throw new Error(`the process was not recorded: ${JSON.stringify([first, second])}`);
    }

    return ok({ first: first.value, second: second.value });
  });

  return { definition, body };
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const isolated = tellSeatsOf("isolated");
  const sharedAsync = tellSeatsOf("shared_async");

  cached = {
    definitions: scenarioDefinitions({ tasks: [], workflows: [isolated.body, sharedAsync.body] }),
    tellSeats: { isolated: isolated.definition, shared_async: sharedAsync.definition },
  };

  return cached;
}

export const SEAT_MODES: readonly PortedMode[] = MODES;

/** A worker with child processes of both modes. */
export function worker(): Worker {
  return {
    name: "wake-up-seats-mixed",
    isolated: { count: ISOLATED_CHILDREN },
    sharedAsync: { count: 1, seatsPerProcess: SHARED_SEATS, maxDrainTime: MAX_DRAIN_TIME },
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}
