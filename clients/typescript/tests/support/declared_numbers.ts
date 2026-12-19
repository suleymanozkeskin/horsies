// Declarations with one number that its field does not hold, and the one problem that the core's check gives for each:
// its code (the spec, `model/catalog.toml`), its subject text and the part of its detail that names the field and the
// number as the app wrote it. The text is the form of the core's parse of the declared definitions: "`<field>` is
// <number>; <the rule>". A length is refused by its cause: at or below zero `DURATION_NOT_ABOVE_ZERO`, a part of its
// unit `DURATION_NOT_WHOLE_MICROSECONDS` or `DURATION_NOT_WHOLE_DAYS`, a whole number outside its bound (and a number
// that is not finite) `VALUE_OUT_OF_BOUND`; every other number outside its bound is `VALUE_OUT_OF_BOUND`.
// Shared by the unit test of `check` and `Horsies.create` and by the live test.

import {
  Definitions,
  Duration,
  Queue,
  Retention,
  Retry,
  RunLimit,
  Schedule,
  SchedulePattern,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import type { Cluster } from "../../horsies/src/index.ts";

/** Numbers that no field of a declaration holds: a fraction, two whole numbers beyond the signed 64-bit range (2^63
 * and 2^64), and the numbers that are not finite. */
export const NUMBERS_NO_FIELD_HOLDS: readonly number[] = [1.5, 2 ** 63, 2 ** 64, Number.NaN, Number.POSITIVE_INFINITY];

/** The code of a check problem of these declarations. */
export type RefusedNumberCode =
  | "VALUE_OUT_OF_BOUND"
  | "DURATION_NOT_ABOVE_ZERO"
  | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "DURATION_NOT_WHOLE_DAYS";

/** One declaration and the one problem of its check. */
export interface RefusedDeclaration {
  readonly label: string;
  readonly definitions: ReturnType<typeof Definitions>;
  /** The cluster settings of the worker of `create`; `check` takes none. */
  readonly cluster?: Cluster | undefined;
  readonly code: RefusedNumberCode;
  readonly subject: string;
  /** A part of the detail: the field and the number, as the core writes them. */
  readonly detail: string;
}

const QUEUE = Queue("wide_numbers", { priority: 10 });
const SECOND = Duration.seconds(1);
const HOURLY = SchedulePattern.hourly({ minute: 0 });

function taskWith(name: string, options: Partial<Parameters<typeof defineTask>[0]>): ReturnType<typeof Definitions> {
  const task = defineTask({
    name,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(7),
    ...options,
  } as Parameters<typeof defineTask>[0]);

  return Definitions({ tasks: [implement(task, async (_attempt, input) => ok(input))] });
}

function durableWith(name: string, options: Partial<Parameters<typeof defineDurableFunction>[0]>): ReturnType<typeof Definitions> {
  const workflow = defineDurableFunction({
    name,
    version: 1,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    deadline: Duration.minutes(5),
    retention: Retention.days(7),
    ...options,
  } as Parameters<typeof defineDurableFunction>[0]);

  return Definitions({ workflows: [implement(workflow, async (_ctx, input) => ok(input))] });
}

function scheduleWith(catchUp: number): ReturnType<typeof Definitions> {
  const target = defineTask({
    name: "wide_scheduled",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(7),
  });

  return Definitions({
    tasks: [implement(target, async (_attempt, input) => ok(input))],
    schedules: [Schedule({ name: "wide_schedule", target, input: 1, pattern: HOURLY, timezone: "UTC", catchUp })],
  });
}

/** The code of a number of days that its field does not hold: a positive finite fraction is not a whole number of days;
 * a whole number outside the bound, and a number that is not finite, are outside the bound. */
function daysCode(number: number): RefusedNumberCode {
  return Number.isFinite(number) && !Number.isInteger(number) && number > 0 ? "DURATION_NOT_WHOLE_DAYS" : "VALUE_OUT_OF_BOUND";
}

/** The declarations whose number `number` the check refuses, one field each, at `check` and at `create`. */
export function definitionsCases(number: number): readonly RefusedDeclaration[] {
  const text = String(number);
  const signal = defineSignal({ name: "go", payload: h.int(), bufferLimit: number });

  return [
    {
      label: `queue priority ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: taskWith("wide_queue", { queue: Queue("wide_priority", { priority: number }) }),
      subject: "queue wide_priority",
      detail: `\`priority\` is ${text};`,
    },
    {
      label: `retry maxAttempts ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: taskWith("wide_retry", { retry: Retry.fixed({ maxAttempts: number, delay: SECOND, on: ["TASK_TIMEOUT"] }) }),
      subject: "task wide_retry",
      detail: `\`max_attempts\` is ${text};`,
    },
    {
      label: `retry jitterPct ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: taskWith("wide_jitter", { retry: Retry.fixed({ maxAttempts: 3, delay: SECOND, jitterPct: number, on: ["TASK_TIMEOUT"] }) }),
      subject: "task wide_jitter",
      detail: `\`jitter_percent\` is ${text};`,
    },
    {
      label: `signal bufferLimit ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: durableWith("wide_signals", { signals: [signal] }),
      subject: "workflow wide_signals",
      detail: `\`signal go buffer_limit\` is ${text};`,
    },
    {
      label: `workflow version ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: durableWith("wide_version", { version: number }),
      subject: `workflow wide_version version ${text}`,
      detail: `\`version\` is ${text};`,
    },
    {
      label: `maxStepsPerSegment ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: durableWith("wide_segments", { maxStepsPerSegment: number }),
      subject: "workflow wide_segments version 1",
      detail: `\`max_steps_per_segment\` is ${text};`,
    },
    {
      label: `runLimit initialMaxOpen ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: taskWith("wide_limited", { runLimit: RunLimit("wide_limit", { initialMaxOpen: number, whenFull: "WAIT" }) }),
      subject: "run limit wide_limit",
      detail: `\`initial_max_open\` is ${text};`,
    },
    {
      label: `retention days ${text}`,
      code: daysCode(number),
      definitions: taskWith("wide_kept", { retention: Retention.days(number) }),
      subject: "retention classes",
      detail: `\`retention days\` is ${text};`,
    },
    {
      label: `schedule catchUp ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions: scheduleWith(number),
      subject: "schedule wide_schedule",
      detail: `\`catch_up\` is ${text};`,
    },
  ];
}

/** The cluster settings whose number `number` the check refuses, at `create` (a worker holds them). */
export function clusterCases(number: number): readonly RefusedDeclaration[] {
  const text = String(number);
  const definitions = taskWith("wide_cluster", {});

  return [
    {
      label: `cluster batchesAtOnce ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions,
      cluster: { batchesAtOnce: number },
      subject: "cluster settings",
      detail: `\`batches_at_once\` is ${text};`,
    },
    {
      label: `cluster storedValueLimitBytes ${text}`,
      code: "VALUE_OUT_OF_BOUND",
      definitions,
      cluster: { storedValueLimitBytes: number },
      subject: "cluster settings",
      detail: `\`stored_value_limit\` is ${text};`,
    },
  ];
}

/** The task options that the core bounds and that the bridge turned into empty stored options before: each is one
 * problem at `check` and at `create`, never an accepted declaration. A wait below zero is `DURATION_NOT_ABOVE_ZERO`;
 * a whole wait, base or timeout below its minimum is `VALUE_OUT_OF_BOUND`. */
export const OPTION_CASES: readonly RefusedDeclaration[] = [
  {
    label: "a fixed retry wait of 500 ms",
    code: "VALUE_OUT_OF_BOUND",
    definitions: taskWith("wide_wait", { retry: Retry.fixed({ maxAttempts: 3, delay: Duration.milliseconds(500), on: ["TASK_TIMEOUT"] }) }),
    subject: "task wide_wait",
    detail: "`interval_micros` is 500000;",
  },
  {
    label: "a fixed retry wait of -1 s",
    code: "DURATION_NOT_ABOVE_ZERO",
    definitions: taskWith("wide_negative_wait", { retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(-1), on: ["TASK_TIMEOUT"] }) }),
    subject: "task wide_negative_wait",
    detail: "`interval_micros` is -1000000;",
  },
  {
    label: "an exponential base wait of 500 ms",
    code: "VALUE_OUT_OF_BOUND",
    definitions: taskWith("wide_base", {
      retry: Retry.exponential({ maxAttempts: 3, base: Duration.milliseconds(500), maxDelay: Duration.seconds(10), jitterPct: 0, on: ["TASK_TIMEOUT"] }),
    }),
    subject: "task wide_base",
    detail: "`base_micros` is 500000;",
  },
  {
    label: "a jitter of 101 percent",
    code: "VALUE_OUT_OF_BOUND",
    definitions: taskWith("wide_jitter_101", { retry: Retry.fixed({ maxAttempts: 3, delay: SECOND, jitterPct: 101, on: ["TASK_TIMEOUT"] }) }),
    subject: "task wide_jitter_101",
    detail: "`jitter_percent` is 101;",
  },
  {
    label: "a timeout of 500 ms",
    code: "VALUE_OUT_OF_BOUND",
    definitions: taskWith("wide_timeout", { timeout: Duration.milliseconds(500) }),
    subject: "task wide_timeout",
    detail: "`timeout_micros` is 500000;",
  },
];

/** A record window that is not a whole number of days (`DURATION_NOT_WHOLE_DAYS`) or not above zero
 * (`DURATION_NOT_ABOVE_ZERO`): the windows are whole days, 1 to 1,825. At `create`. */
export const RECORD_WINDOW_CASES: readonly RefusedDeclaration[] = [
  {
    label: "worker snapshots kept 36 hours",
    code: "DURATION_NOT_WHOLE_DAYS",
    definitions: taskWith("wide_window", {}),
    cluster: { workerSnapshots: Duration.hours(36) },
    subject: "cluster settings",
    detail: "`worker_snapshot_days` is 1.5;",
  },
  {
    label: "incident records kept 0 days",
    code: "DURATION_NOT_ABOVE_ZERO",
    definitions: taskWith("wide_window", {}),
    cluster: { incidentRecords: Duration.days(0) },
    subject: "cluster settings",
    detail: "`incident_record_days` is 0;",
  },
];

/** The tasks of a queue of the priority `priority` (outside 1 to 100), for the check with and without a worker. */
export function queuePriorityCase(priority: number): RefusedDeclaration {
  return {
    label: `queue priority ${String(priority)}`,
    code: "VALUE_OUT_OF_BOUND",
    definitions: taskWith("wide_queue", { queue: Queue("wide_priority", { priority }) }),
    subject: "queue wide_priority",
    detail: `\`priority\` is ${String(priority)};`,
  };
}
