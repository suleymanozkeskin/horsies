// Scenario SCH-02: fire atomicity and database-clock due detection.
//
// `atomic`: the interval schedule `atomic_tick` (every 2 s) starts the task `atomic`. `daily`: the interval schedule
// `daily_tick` (every day) starts the task `daily`. Each body applies one effect keyed by the fire time of its run.

import {
  Duration,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type Origin,
  type TaskDefinition,
  type TaskImplementation,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import { BODY_TIMEOUT, RETENTION, factsOf, type WorkerProfileOptions, scenarioDefinitions } from "./common.ts";

export const ATOMIC_EVERY = Duration.seconds(2);
export const DAILY_EVERY = Duration.days(1);

export type Which = "atomic" | "daily";

export interface Label {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly task: TaskDefinition<Label, Label, never>;
}

function fireKey(origin: Origin): string {
  if (origin.kind === "SCHEDULED_FIRE") {
    return origin.fireTime.toDate().toISOString();
  }

  throw new Error(`a scheduled run with the origin ${JSON.stringify(origin)}`);
}

function bodyOf(which: Which): { readonly task: TaskDefinition<Label, Label, never>; readonly body: TaskImplementation } {
  const task = defineTask({
    name: `sch02_fire_${which}_task`,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
  });

  const body = implement(task, async (attempt: Attempt, value) => {
    const key = fireKey(attempt.rootOrigin);
    const facts = factsOf(attempt);

    await ledger.recordStart(`${which}_tick`, key, facts);
    await ledger.applyEffect(`${which}_tick`, key, facts);

    return ok({ label: value.label });
  });

  return { task, body };
}

const cached = new Map<Which, Program>();

export function program(which: Which): Program {
  const known = cached.get(which);

  if (known !== undefined) {
    return known;
  }

  const { task, body } = bodyOf(which);

  const schedule = Schedule({
    name: `${which}_tick`,
    target: task,
    input: { label: which },
    pattern: SchedulePattern.interval(which === "atomic" ? ATOMIC_EVERY : DAILY_EVERY),
    timezone: "UTC",
    catchUp: which === "atomic" ? 2 : 1,
  });

  const made: Program = { definitions: scenarioDefinitions({ tasks: [body], workflows: [], schedules: ScheduleSet({ name: "test", schedules: [schedule] }) }), task };

  cached.set(which, made);

  return made;
}

export function workerProfile(): WorkerProfileOptions {
  return { isolated: 1, sharedSeats: 4 };
}

export function workerName(which: Which): string {
  return `sch02-fire-${which}`;
}
