// Declarations with one cause that the core's check refuses, and the one problem that it gives for each: its code (the
// spec, `model/catalog.toml`) and its subject (the subject that the core's rule writes). Shared by the integration test
// of `TestRuntime.create` and `Horsies.create` and by the live test.

import {
  Definitions,
  defineDurableFunction,
  defineSignal,
  defineTask,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  Schedule,
  SchedulePattern,
} from "../../horsies/src/index.ts";
import type { Cluster, ConfigProblem } from "../../horsies/src/index.ts";

/** One declaration and the one problem of its check. */
export interface OneCauseCase {
  readonly label: string;
  readonly definitions: ReturnType<typeof Definitions>;
  /** The cluster settings of the worker of `create`: `check` and `TestRuntime.create` take none. */
  readonly cluster?: Cluster | undefined;
  readonly code: ConfigProblem["code"];
  readonly subject: string;
}

const QUEUE = Queue("occ_live_queue", { priority: 10 });

function taskNamed(name: string, options: Record<string, unknown> = {}): ReturnType<typeof defineTask> {
  return defineTask({
    name,
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    queue: QUEUE,
    timeout: Duration.seconds(30),
    retention: Retention.days(7),
    ...options,
  } as Parameters<typeof defineTask>[0]);
}

function durableNamed(name: string, options: Record<string, unknown> = {}): ReturnType<typeof defineDurableFunction> {
  return defineDurableFunction({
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
}

function program(
  tasks: readonly ReturnType<typeof defineTask>[],
  workflows: readonly ReturnType<typeof defineDurableFunction>[] = [],
  schedules: readonly ReturnType<typeof Schedule>[] = [],
): ReturnType<typeof Definitions> {
  return Definitions({
    tasks: tasks.map((def) => implement(def, async (_attempt, input) => ok(input))),
    workflows: workflows.map((def) => implement(def, async (_ctx, input) => ok(input))),
    schedules,
  });
}

/** `Retry.fixed` takes one delay, so a TypeScript policy has one wait; this policy object holds two, as the bundle form
 * allows, so the check sees a count of waits that is neither 1 nor one per retry. */
function fixedRetryWithTwoWaits(): ReturnType<typeof Retry.fixed> {
  const oneWait = Retry.fixed({ maxAttempts: 4, delay: Duration.seconds(1), on: ["TASK_TIMEOUT"] });

  return { ...oneWait, _intervals: [Duration.seconds(1), Duration.seconds(2)] } as typeof oneWait;
}

/** The six declarations of the check package: each is one problem with the code of its cause. */
export function oneCauseCases(): readonly OneCauseCase[] {
  const target = taskNamed("occ_live_cron_target");

  const cron = Schedule({
    name: "occ_live_cron",
    target,
    input: 1,
    pattern: SchedulePattern.cron("0 0 * *"),
    timezone: "UTC",
    catchUp: 1,
  });

  return [
    {
      label: "a negative run deadline",
      definitions: program([], [durableNamed("occ_live_deadline", { deadline: Duration.seconds(-1) })]),
      code: "DURATION_NOT_ABOVE_ZERO",
      subject: "workflow occ_live_deadline version 1",
    },
    {
      label: "a cluster window of 36 hours",
      definitions: program([taskNamed("occ_live_window")]),
      cluster: { workerSnapshots: Duration.hours(36) },
      code: "DURATION_NOT_WHOLE_DAYS",
      subject: "cluster settings",
    },
    {
      label: "a signal with two buffer limits on two versions",
      definitions: program(
        [],
        [
          durableNamed("occ_live_signals", { signals: [defineSignal({ name: "go", payload: h.int(), bufferLimit: 2 })] }),
          durableNamed("occ_live_signals", { version: 2, signals: [defineSignal({ name: "go", payload: h.int(), bufferLimit: 3 })] }),
        ],
      ),
      code: "SIGNAL_BUFFER_LIMIT_CONFLICT",
      subject: "workflow occ_live_signals",
    },
    {
      label: "two queues of one name with different priorities",
      definitions: program([
        taskNamed("occ_live_queue_first", { queue: Queue("occ_live_shared", { priority: 1 }) }),
        taskNamed("occ_live_queue_second", { queue: Queue("occ_live_shared", { priority: 2 }) }),
      ]),
      code: "QUEUE_NAME_REPEATED",
      subject: "queues",
    },
    {
      label: "a fixed retry with 2 waits and 4 attempts",
      definitions: program([taskNamed("occ_live_waits", { retry: fixedRetryWithTwoWaits() })]),
      code: "RETRY_WAIT_COUNT_MISMATCH",
      subject: "task occ_live_waits",
    },
    {
      label: "a task name with a lone surrogate",
      definitions: program([taskNamed("occ_live_lone\uD800")]),
      code: "TEXT_NOT_UTF8",
      subject: "task name",
    },
    {
      label: "a schedule with a cron text of four fields",
      definitions: program([target], [], [cron]),
      code: "CRON_EXPRESSION_MALFORMED",
      subject: "schedule occ_live_cron",
    },
  ];
}
