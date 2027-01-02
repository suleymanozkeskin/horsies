// Scenario CMP-02: a wait whose members are runs that wait themselves.
//
// The durable function `gather_crews` starts one child `gather_crew` for each crew and waits for all of them.
// `gather_crew` starts one step `work` for each worker of its crew and waits for all of them. The body of `work` stands
// at the gate of its crew, so the test decides when the members of each inner wait end.

import {
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type Pending,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  scenarioDefinitions,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";

export const WORKERS_PER_CREW = 2;
/** The members of the wait of a crew: the fewest with a first and a last end. */

export const ISOLATED_PROCESSES = 1;
/** The smallest count of the worker profile: no work of the program is isolated. */

export const SEATS_PER_SHARED_PROCESS = 8;
/** Room for the four `work` bodies at their gates and for the wake-ups of the parent and of its two child runs. */

export interface Crews {
  readonly names: readonly string[];
}

export interface Crew {
  readonly name: string;
}

export interface Shift {
  readonly crew: string;
  readonly number: number;
}

export interface CrewDone {
  readonly name: string;
  readonly workers: readonly number[];
}

export interface CrewsDone {
  readonly crews: readonly CrewDone[];
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly work: TaskDefinition<Shift, Shift, never>;
  readonly gatherCrew: DurableFunctionDefinition<Crew, CrewDone, never>;
  readonly gatherCrews: DurableFunctionDefinition<Crews, CrewsDone, never>;
}

export function crewGate(crew: string): string {
  return `crew:${crew}`;
}

export function shiftKey(crew: string, number: number): string {
  return `${crew}:${String(number)}`;
}

const shiftSchema = h.object({ crew: h.string(), number: h.int() });
const crewDoneSchema = h.object({ name: h.string(), workers: h.array(h.int()) });

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const work = defineTask({
    name: "cmp02_work",
    input: shiftSchema,
    output: shiftSchema,
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const gatherCrew = defineDurableFunction({
    name: "cmp02_gather_crew",
    version: 1,
    input: h.object({ name: h.string() }),
    output: crewDoneSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const gatherCrews = defineDurableFunction({
    name: "cmp02_gather_crews",
    version: 1,
    input: h.object({ names: h.array(h.string()) }),
    output: h.object({ crews: h.array(crewDoneSchema) }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const workBody = implement(work, async (attempt: Attempt, value) => {
    const key = shiftKey(value.crew, value.number);

    await ledger.recordStart("work", key, factsOf(attempt));

    const closed = await ledger.waitGate(crewGate(value.crew));

    if (closed !== undefined) {
      throw new Error(`work ${key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("work", key, factsOf(attempt));

    return ok(value);
  });

  const gatherCrewBody = implement(gatherCrew, async (ctx, value) => {
    const shifts: Pending<StepOutcome<Shift, never>>[] = [];

    for (let number = 0; number < WORKERS_PER_CREW; number += 1) {
      shifts.push(await ctx.startStep(work, { crew: value.name, number }));
    }

    const workers: number[] = [];

    for (const outcome of await ctx.waitAllList(shifts)) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }

      workers.push(outcome.value.number);
    }

    return ok({ name: value.name, workers });
  });

  const gatherCrewsBody = implement(gatherCrews, async (ctx, value) => {
    const [first, second] = value.names;

    if (first === undefined || second === undefined) {
      throw new Error(`gather_crews waits for two crews, got ${JSON.stringify(value.names)}`);
    }

    const outcomes = await ctx.waitAll([
      await ctx.startChild(gatherCrew, { name: first }, { whenParentEnds: "CANCEL" }),
      await ctx.startChild(gatherCrew, { name: second }, { whenParentEnds: "CANCEL" }),
    ]);

    const crews: CrewDone[] = [];

    for (const outcome of outcomes) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }

      crews.push(outcome.value);
    }

    return ok({ crews });
  });

  cached = {
    definitions: scenarioDefinitions({ tasks: [workBody], workflows: [gatherCrewBody, gatherCrewsBody] }),
    work,
    gatherCrew,
    gatherCrews,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(): string {
  return "cmp02-nested-waits";
}
