// Scenario OBS-01: a blocked run and a refused fire, on a worker with a metrics endpoint.
//
// The durable function `obs01_broken` raises in its body, so its first wake-up quarantines its run. The interval
// schedule `obs01_held_tick` (every 2 s) starts the task `obs01_held`, which holds the one place of the run limit
// `obs01_held_place` (REFUSE) at a gate, so every later fire is refused while the gate is closed.

import {
  Duration,
  RunDeadline,
  RunLimit,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import { GATED_BODY_TIMEOUT, RETENTION, factsOf, type WorkerProfileOptions, scenarioDefinitions } from "./common.ts";

export const METRICS_PORT_VARIABLE = "PERENNIAL_METRICS_PORT";
export const SCHEDULE = "obs01_held_tick";
export const HELD_GATE = "obs01_held";

export interface Label {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly broken: DurableFunctionDefinition<Label, Label, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const held = defineTask({
    name: "obs01_held",
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
    runLimit: RunLimit("obs01_held_place", { initialMaxOpen: 1, whenFull: "REFUSE" }),
  });

  const heldBody = implement(held, async (attempt: Attempt, value) => {
    await ledger.recordStart("obs01_held", value.label, factsOf(attempt));
    const closed = await ledger.waitGate(HELD_GATE);

    if (closed !== undefined) {
      throw new Error(`obs01_held: the gate ${closed.gate} was never opened`);
    }

    return ok({ label: value.label });
  });

  const broken = defineDurableFunction({
    name: "obs01_broken",
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(Duration.minutes(5)),
    retention: RETENTION,
  });

  const brokenBody = implement(broken, async (_ctx, value) => {
    throw new Error(`obs01_broken always raises (${value.label})`);
  });

  const schedule = Schedule({
    name: SCHEDULE,
    target: held,
    input: { label: "tick" },
    pattern: SchedulePattern.interval(Duration.seconds(2)),
    timezone: "UTC",
    catchUp: 1,
  });

  cached = {
    definitions: scenarioDefinitions({ tasks: [heldBody], workflows: [brokenBody], schedules: ScheduleSet({ name: "test", schedules: [schedule] }) }),
    broken,
  };

  return cached;
}

export function profile(): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 4 };
}

export function workerName(): string {
  return "obs01-blocked";
}
