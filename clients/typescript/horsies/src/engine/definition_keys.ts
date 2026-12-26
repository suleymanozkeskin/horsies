// The keys of each declaration and option object of the functions that make definitions and their values. Each list is
// written out, and its type is taken from the signature of its function, so a key that the type gets or loses is a type
// error here. A key that a function does not take is a defect of the program, so a typo never passes in silence.

import type {
  Cluster,
  DeadlineApi,
  EndHookApi,
  GraphBody,
  OnceApi,
  QueueApi,
  RetryApi,
  RunLimit,
  RunLimitApi,
  ScheduleDeclaration,
  SchedulePatternApi,
  ScheduleSetApi,
  Schedules,
  AnyTaskDefinition,
  DefinitionsApi,
  TaskDeclarationParts,
  TaskExecution,
  defineDatabaseStepTaskApi,
  defineDurableFunctionApi,
  defineGraphApi,
  definePublishedValueApi,
  defineSignalApi,
  SignalDefinition,
} from "../api/types.ts";
import type { OptionKeys } from "./option_keys.ts";

export const TASK_KEYS: OptionKeys<TaskDeclarationParts<unknown, unknown, never> & TaskExecution> = {
  name: true, input: true, output: true, errors: true, timeout: true, queue: true, retry: true, retention: true,
  published: true, runLimit: true, execution: true, cancelGrace: true, onStopRequest: true, outputLimit: true,
};

export const DATABASE_STEP_TASK_KEYS: OptionKeys<Parameters<defineDatabaseStepTaskApi>[0]> = {
  name: true, input: true, output: true, errors: true, timeout: true, retry: true,
};

export const DURABLE_FUNCTION_KEYS: OptionKeys<Parameters<defineDurableFunctionApi>[0]> = {
  name: true, version: true, input: true, output: true, errors: true, execution: true, queue: true, deadline: true,
  retention: true, signals: true, published: true, endHooks: true, runLimit: true, patches: true,
  maxStepsPerSegment: true, otherTargets: true,
};

export const GRAPH_KEYS: OptionKeys<Parameters<defineGraphApi>[0]> = {
  name: true, version: true, input: true, output: true, execution: true, queue: true, deadline: true, retention: true,
  signals: true, published: true, endHooks: true, runLimit: true, otherTargets: true,
};

export const GRAPH_BODY_KEYS: OptionKeys<GraphBody<unknown, unknown>> = { checkInputs: true, build: true };

export const SIGNAL_DECLARATION_KEYS: OptionKeys<Parameters<defineSignalApi>[0]> = {
  name: true, payload: true, reply: true, bufferLimit: true, matchKey: true,
};

export const ARRIVAL_KEYS: OptionKeys<Parameters<SignalDefinition<string, unknown, unknown>["arrival"]>[0]> = { matchKey: true };
export const PUBLISHED_VALUE_KEYS: OptionKeys<Parameters<definePublishedValueApi>[0]> = { name: true, value: true };
export const QUEUE_KEYS: OptionKeys<Parameters<QueueApi>[1]> = { priority: true, cap: true };
export const RUN_LIMIT_KEYS: OptionKeys<Parameters<RunLimitApi>[1]> = { initialMaxOpen: true, whenFull: true, placeReuseDelay: true };
export const PER_KEY_KEYS: OptionKeys<Parameters<RunLimit["perKey"]>[1]> = { field: true };

export const RETRY_FIXED_KEYS: OptionKeys<Parameters<RetryApi["fixed"]>[0]> = {
  maxAttempts: true, delay: true, on: true, jitterPct: true,
};

export const RETRY_EXPONENTIAL_KEYS: OptionKeys<Parameters<RetryApi["exponential"]>[0]> = {
  maxAttempts: true, base: true, maxDelay: true, jitterPct: true, on: true,
};

export const DEADLINE_KEYS: OptionKeys<Parameters<DeadlineApi["firstAttempt"]>[0]> = { startBy: true };
export const ONCE_KEYS: OptionKeys<Parameters<OnceApi>[1]> = { keep: true };
export const END_HOOK_KEYS: OptionKeys<Parameters<EndHookApi["task"]>[1]> = { deadline: true };
export const DAILY_KEYS: OptionKeys<Parameters<SchedulePatternApi["daily"]>[0]> = { hour: true, minute: true };
export const HOURLY_KEYS: OptionKeys<Parameters<SchedulePatternApi["hourly"]>[0]> = { minute: true, second: true };
export const WEEKLY_KEYS: OptionKeys<Parameters<SchedulePatternApi["weekly"]>[0]> = { days: true, hour: true, minute: true };
export const MONTHLY_KEYS: OptionKeys<Parameters<SchedulePatternApi["monthly"]>[0]> = { day: true, hour: true, minute: true };

export const SCHEDULE_KEYS: OptionKeys<ScheduleDeclaration<AnyTaskDefinition>> = {
  name: true, target: true, input: true, pattern: true, timezone: true, catchUp: true, retention: true,
  deadlineAfter: true, priority: true,
};

export const SCHEDULE_WRITE_KEYS: OptionKeys<Parameters<Schedules["create"]>[0]> = {
  name: true, target: true, input: true, pattern: true, timezone: true, catchUp: true, retention: true,
  deadlineAfter: true, priority: true, reason: true,
};

export const SCHEDULE_SET_KEYS: OptionKeys<Parameters<ScheduleSetApi>[0]> = { name: true, schedules: true };

export const DEFINITIONS_KEYS: OptionKeys<Parameters<DefinitionsApi>[0]> = {
  tasks: true, workflows: true, schedules: true, defaultRetention: true, cluster: true,
};

export const CLUSTER_KEYS: OptionKeys<Cluster> = {
  storedValueLimitBytes: true, repeatRecords: true, workerSnapshots: true, incidentRecords: true, batchesAtOnce: true,
  lockEntriesForOtherApps: true, clusterCap: true,
};
