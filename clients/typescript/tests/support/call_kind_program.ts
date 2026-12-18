// The program of the live tests of the target of a refusal and of the declared queues: two tasks on the queues at the
// two ends of the priority bound, a worker that serves them, and the same tasks with one more queue of any priority.

import {
  Definitions,
  Duration,
  Horsies,
  Queue,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";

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

export const DEFINITIONS = Definitions({
  tasks: [
    implement(quickLowest, async (_attempt, input) => ok({ n: input.n + 1 })),
    implement(quickHighest, async (_attempt, input) => ok({ n: input.n + 2 })),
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
export function buildApp(): Horsies {
  const created = Horsies.create(DEFINITIONS, {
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
