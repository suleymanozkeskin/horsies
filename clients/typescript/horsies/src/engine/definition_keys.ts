// The keys of each declaration and option object of the functions that make definitions and their values. Each list is
// checked against its type: a key that the type gets or loses is a type error here. A key that a function does not take
// is a defect of the program, so a typo never passes in silence.

import type {
  Cluster,
  Duration,
  ScheduleDeclaration,
  Schema,
  TaskDeclarationParts,
  TaskExecution,
  defineDatabaseStepTaskApi,
  defineDurableFunctionApi,
  defineGraphApi,
} from "../api/types.ts";
import type { OptionKeys } from "./option_keys.ts";

export const TASK_KEYS: OptionKeys<TaskDeclarationParts<never, never, never> & TaskExecution> = {
  name: true, input: true, output: true, errors: true, timeout: true, queue: true, retry: true, retention: true,
  published: true, runLimit: true, execution: true, cancelGrace: true, onStopRequest: true,
};
export const DATABASE_STEP_TASK_KEYS: OptionKeys<Parameters<defineDatabaseStepTaskApi>[0]> = {
  name: true, input: true, output: true, errors: true, timeout: true, retry: true,
};
export const DURABLE_FUNCTION_KEYS: OptionKeys<Parameters<defineDurableFunctionApi>[0]> = {
  name: true, version: true, input: true, output: true, errors: true, execution: true, queue: true, deadline: true,
  retention: true, signals: true, published: true, endHooks: true, runLimit: true, patches: true,
  maxStepsPerSegment: true, waitsOn: true,
};
export const GRAPH_KEYS: OptionKeys<Parameters<defineGraphApi>[0]> = {
  name: true, version: true, input: true, output: true, execution: true, queue: true, deadline: true, retention: true,
  signals: true, published: true, endHooks: true, runLimit: true, waitsOn: true,
};
export const GRAPH_BODY_KEYS = { checkInputs: true, build: true } as const;
export const SIGNAL_DECLARATION_KEYS = { name: true, payload: true, reply: true, bufferLimit: true, matchKey: true } as const;
export const PUBLISHED_VALUE_KEYS: OptionKeys<{ readonly name: string; readonly value: Schema<never> }> = { name: true, value: true };
export const QUEUE_KEYS = { priority: true, cap: true } as const;
export const RUN_LIMIT_KEYS = { initialMaxOpen: true, whenFull: true, placeReuseDelay: true } as const;
export const PER_KEY_KEYS = { field: true } as const;
export const RETRY_FIXED_KEYS = { maxAttempts: true, delay: true, on: true, jitterPct: true } as const;
export const DEADLINE_KEYS: OptionKeys<{ readonly startBy: Duration }> = { startBy: true };
export const ONCE_KEYS: OptionKeys<{ readonly keep: Duration }> = { keep: true };
export const END_HOOK_KEYS = { deadline: true } as const;
export const DAILY_KEYS = { hour: true, minute: true } as const;
export const HOURLY_KEYS = { minute: true, second: true } as const;
export const WEEKLY_KEYS = { days: true, hour: true, minute: true } as const;
export const MONTHLY_KEYS = { day: true, hour: true, minute: true } as const;
export const SCHEDULE_KEYS: OptionKeys<ScheduleDeclaration<never>> = {
  name: true, target: true, input: true, pattern: true, timezone: true, catchUp: true, retention: true,
  deadlineAfter: true, priority: true,
};
export const SCHEDULE_SET_KEYS = { name: true, schedules: true } as const;
export const DEFINITIONS_KEYS = { tasks: true, workflows: true, schedules: true, defaultRetention: true, cluster: true } as const;
export const CLUSTER_KEYS: OptionKeys<Cluster> = {
  storedValueLimitBytes: true, repeatRecords: true, workerSnapshots: true, incidentRecords: true, batchesAtOnce: true,
  lockEntriesForOtherApps: true, clusterCap: true,
};
export const RETRY_EXPONENTIAL_KEYS = { maxAttempts: true, base: true, maxDelay: true, jitterPct: true, on: true } as const;
export const FIRE_TIMES_KEYS = { timezone: true, start: true, end: true, limit: true } as const;
/** The keys of `schedules.create` and `schedules.change`: the declaration and the command reason. */
export const SCHEDULE_WRITE_KEYS = { ...SCHEDULE_KEYS, reason: true } as const;
