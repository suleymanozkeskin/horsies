// The program of the live tests of the target of a refusal and of the declared queues: two tasks on the queues at the
// two ends of the priority bound, a task whose retry policy sits on the bounds of its numbers, a worker that serves
// them, and the same tasks with one more queue of any priority.

import {
  Definitions,
  Duration,
  Perennial,
  Queue,
  Retention,
  Retry,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";

const LOWEST_QUEUE = Queue("cck_lowest", { priority: 1 });
const HIGHEST_QUEUE = Queue("cck_highest", { priority: 100 });

export const quickLowest = defineTask({
  name: "cck_quick_lowest",
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: LOWEST_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const quickHighest = defineTask({
  name: "cck_quick_highest",
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: HIGHEST_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const RetryAgain = defineError("CCK_RETRY_AGAIN");

/** A task whose retry policy sits on the bounds of its numbers: 32,767 attempts, a wait of one second (the shortest)
 * and a jitter of 100 percent (the largest). Its first attempt fails and its second completes with its number. */
export const retryOnBounds = defineTask({
  name: "cck_retry_on_bounds",
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int(), attempt: h.int() }),
  errors: [RetryAgain],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: LOWEST_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.fixed({ maxAttempts: 32_767, delay: Duration.seconds(1), jitterPct: 100, on: [RetryAgain] }),
  retention: Retention.days(7),
});

export const DEFINITIONS = Definitions({
  tasks: [
    implement(quickLowest, async (_attempt, input) => ok({ n: input.n + 1 })),
    implement(quickHighest, async (_attempt, input) => ok({ n: input.n + 2 })),
    implement(retryOnBounds, async (attempt, input) =>
      attempt.number === 1 ? err(RetryAgain()) : ok({ n: input.n, attempt: attempt.number }),
    ),
  ],
});

/** The tasks of `DEFINITIONS` and one more task on a queue `cck_probe` of the priority `priority`. */
export function definitionsWithQueuePriority(priority: number): ReturnType<typeof Definitions> {
  const probe = defineTask({
    name: "cck_on_queue_of_priority",
    input: h.object({ n: h.int() }),
    output: h.object({ n: h.int() }),
    execution: "SHARED_ASYNC",
    cancelGrace: Duration.seconds(5),
    queue: Queue("cck_probe", { priority }),
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(7),
  });

  return Definitions({
    tasks: [
      implement(quickLowest, async (_attempt, input) => ok({ n: input.n + 1 })),
      implement(quickHighest, async (_attempt, input) => ok({ n: input.n + 2 })),
      implement(probe, async (_attempt, input) => ok({ n: input.n })),
    ],
  });
}

const WORKER_SETTINGS = {
  sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
  beatInterval: Duration.seconds(1),
  selfStopAfter: Duration.seconds(10),
} as const;

/** The app of the worker: `DEFINITIONS`, served by one shared async process; the database is `DATABASE_URL`. */
export function buildApp(): Perennial {
  const created = Perennial.create(DEFINITIONS, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: { name: "cck-ts-worker", ...WORKER_SETTINGS },
  });

  if (created.kind !== "OK") {
    throw new Error(`create refused: ${JSON.stringify(created.error.problems)}`);
  }

  return created.value;
}

/** The same worker settings for the check of a definitions with a queue of any priority. */
export const WORKER = { name: "cck-ts-refused", ...WORKER_SETTINGS } as const;
