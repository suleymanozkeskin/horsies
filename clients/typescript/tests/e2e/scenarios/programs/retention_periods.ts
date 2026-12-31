// Scenario RET-01: one record for each retention period under a running worker.
//
// The task `ret01p_default` names no retention, so it takes the default of its definitions. The task
// `ret01p_month_task` and the workflow `ret01p_month_flow` keep 30 days. The task `ret01p_forever` keeps its record
// forever. The tasks of 2 and 25 days are short of the default and of the month: when the range of one of them is
// dropped, a drop pass ran at a time at which the longer record is inside its period.

import {
  Duration,
  Retry,
  Retention,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";

import { BODY_TIMEOUT, mixedWorker, scenarioDefinitions } from "./common.ts";

export const WORKFLOW_DEADLINE = Duration.days(60);
export const BEFORE_DEFAULT = Retention.days(2);
export const MONTH = Retention.days(30);
export const BEFORE_MONTH = Retention.days(25);
export const FOREVER = Retention.forever();
export const WORKER_NAME = "ret01p-worker";

export interface PeriodIn {
  readonly label: string;
}

export interface PeriodOut {
  readonly label: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly defaultTask: TaskDefinition<PeriodIn, PeriodOut, never>;
  readonly twoDayTask: TaskDefinition<PeriodIn, PeriodOut, never>;
  readonly monthTask: TaskDefinition<PeriodIn, PeriodOut, never>;
  readonly twentyFiveDayTask: TaskDefinition<PeriodIn, PeriodOut, never>;
  readonly foreverTask: TaskDefinition<PeriodIn, PeriodOut, never>;
  readonly monthFlow: DurableFunctionDefinition<PeriodIn, PeriodOut, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const execution = "SHARED_ASYNC";
  const periodIn = h.object({ label: h.string() });
  const periodOut = h.object({ label: h.string() });

  const periodTask = (name: string, retention?: Retention) =>
    defineTask({
      name,
      input: periodIn,
      output: periodOut,
      execution,
      timeout: BODY_TIMEOUT,
      retry: Retry.none(),
      ...(retention === undefined ? {} : { retention }),
    });

  const defaultTask = periodTask("ret01p_default");
  const twoDayTask = periodTask("ret01p_two_day", BEFORE_DEFAULT);
  const monthTask = periodTask("ret01p_month_task", MONTH);
  const twentyFiveDayTask = periodTask("ret01p_twenty_five_day", BEFORE_MONTH);
  const foreverTask = periodTask("ret01p_forever", FOREVER);

  const monthFlow = defineDurableFunction({
    name: "ret01p_month_flow",
    version: 1,
    input: periodIn,
    output: periodOut,
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: MONTH,
  });

  const taskBody = async (_attempt: Attempt, value: PeriodIn) => ok({ label: value.label });

  const definitions = scenarioDefinitions({
    tasks: [defaultTask, twoDayTask, monthTask, twentyFiveDayTask, foreverTask].map((task) =>
      implement(task, taskBody)
    ),
    workflows: [implement(monthFlow, async (_ctx: unknown, value: PeriodIn) => ok({ label: value.label }))],
  });

  cached = { definitions, defaultTask, twoDayTask, monthTask, twentyFiveDayTask, foreverTask, monthFlow };

  return cached;
}

export function workerName(): string {
  return WORKER_NAME;
}

export function worker(): Worker {
  return mixedWorker(WORKER_NAME, { isolated: 1, sharedSeats: 4 });
}
