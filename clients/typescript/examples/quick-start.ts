import {
  Definitions,
  defineTask,
  Duration,
  Execution,
  h,
  Horsies,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
} from "horsies";

const defaultQueue = Queue("default", { priority: 50 });

export const greetTask = defineTask({
  name: "greet",
  signature: {
    input: h.object({ name: h.string() }),
    output: h.object({ message: h.string() }),
  },
  execution: Execution.sharedAsync(defaultQueue, { cancelGrace: Duration.seconds(5) }),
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
  return Horsies.create(definitions, {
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
