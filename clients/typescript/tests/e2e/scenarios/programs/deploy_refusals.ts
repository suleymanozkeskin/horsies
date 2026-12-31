// Scenario REF-01: deployment refusals that depend on what live workers registered.
//
// The subset worker registers only `ref01_known_task`, `ref01_known_flow` version 1, the queue `ref01_queue` and the
// run limit `ref01_limit`. The conflict worker declares `ref01_known_flow` version 1 with another deadline, so
// registration refuses `VERSION_DEFINITION_CONFLICT` and writes nothing.

import {
  Duration,
  Queue,
  Retention,
  RunDeadline,
  RunLimit,
  SchedulePattern,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import { BODY_TIMEOUT, mixedWorker, scenarioDefinitions } from "./common.ts";

export const UTC = "UTC";
export const QUEUE = Queue("ref01_queue", { priority: 5 });
export const ABSENT_QUEUE = Queue("ref01_absent_queue", { priority: 5 });
export const LIMIT = RunLimit("ref01_limit", { initialMaxOpen: 2, whenFull: "REFUSE" });
export const ABSENT_LIMIT = "ref01_absent_limit";
export const ABSENT_SCHEDULE = "ref01_absent_schedule";
export const ABSENT_TASK_NAME = "ref01_absent_task";
export const KNOWN_WORKFLOW_NAME = "ref01_known_flow";
export const ABSENT_WORKFLOW_NAME = "ref01_absent_flow";
export const WORKFLOW_DEADLINE = Duration.minutes(5);
export const CONFLICT_DEADLINE = Duration.minutes(7);
export const REGISTERED_RETENTION = Retention.days(7);
export const ABSENT_RETENTION = Retention.days(9);
export const PATTERN = SchedulePattern.interval(Duration.seconds(60));

export interface RefIn {
  readonly label: string;
}

export interface RefOut {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly subsetDefinitions: DefinitionsType;
  readonly conflictDefinitions: DefinitionsType;
  readonly knownTask: TaskDefinition<RefIn, RefOut, never>;
  readonly absentTask: TaskDefinition<RefIn, RefOut, never>;
  readonly knownFlow: DurableFunctionDefinition<RefIn, RefOut, never>;
  readonly absentFlow: DurableFunctionDefinition<RefIn, RefOut, never>;
}

function taskDefinition(name: string): TaskDefinition<RefIn, RefOut, never> {
  return defineTask({
    name,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    queue: QUEUE,
    retention: REGISTERED_RETENTION,
    runLimit: LIMIT,
  });
}

function flowDefinition(name: string, deadline: Duration): DurableFunctionDefinition<RefIn, RefOut, never> {
  return defineDurableFunction({
    name,
    version: 1,
    input: h.object({ label: h.string() }),
    output: h.object({ label: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(deadline),
    retention: REGISTERED_RETENTION,
  });
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const knownTask = taskDefinition("ref01_known_task");
  const absentTask = taskDefinition(ABSENT_TASK_NAME);
  const knownFlow = flowDefinition(KNOWN_WORKFLOW_NAME, WORKFLOW_DEADLINE);
  const absentFlow = flowDefinition(ABSENT_WORKFLOW_NAME, WORKFLOW_DEADLINE);
  const conflictFlow = flowDefinition(KNOWN_WORKFLOW_NAME, CONFLICT_DEADLINE);

  const taskBody = async (attempt: Attempt, value: RefIn) => {
    void attempt;

    return ok({ label: value.label });
  };

  const flowBody = async (_ctx: unknown, value: RefIn) => ok({ label: value.label });

  const knownTaskBody = implement(knownTask, taskBody);
  const absentTaskBody = implement(absentTask, taskBody);
  const knownFlowBody = implement(knownFlow, flowBody);
  const absentFlowBody = implement(absentFlow, flowBody);
  const conflictFlowBody = implement(conflictFlow, flowBody);

  cached = {
    definitions: scenarioDefinitions({
      tasks: [knownTaskBody, absentTaskBody],
      workflows: [knownFlowBody, absentFlowBody],
    }),
    subsetDefinitions: scenarioDefinitions({
      tasks: [knownTaskBody],
      workflows: [knownFlowBody],
    }),
    conflictDefinitions: scenarioDefinitions({ workflows: [conflictFlowBody] }),
    knownTask,
    absentTask,
    knownFlow,
    absentFlow,
  };

  return cached;
}

export function worker(name: string): Worker {
  return mixedWorker(name, { isolated: 1, sharedSeats: 2 });
}
