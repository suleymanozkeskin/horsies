import {
  Definitions,
  defineTask,
  Duration,
  h,
  Perennial,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
} from "perennial-engine";

const defaultQueue = Queue("default", { priority: 50 });

export const greetTask = defineTask({
  name: "greet",
  input: h.object({ name: h.string() }),
  output: h.object({ message: h.string() }),
  execution: "SHARED_ASYNC",
  queue: defaultQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const greetTaskBody = implement(greetTask, async (_attempt, input) => {
  return ok({ message: `hello, ${input.name}` });
});

export const definitions = Definitions({
  tasks: [greetTaskBody],
});

export function createQuickStartApp(databaseUrl: string) {
  return Perennial.create(definitions, {
    database: { url: databaseUrl },
    worker: {
      name: "quick-start-worker",
      sharedAsync: {
        count: 1,
        seatsPerProcess: 4,
        maxDrainTime: Duration.seconds(15),
      },
    },
  });
}
