// A user's module that sends a task and reads its result. Each line that ends with an `expect` comment gets the
// report of that rule and message id; no other line gets a report (tests/typescript-7-project.test.ts).

import {
  defineTask,
  Duration,
  Execution,
  h,
  Queue,
  Retention,
  Retry,
  type Horsies,
  type TaskRunRef,
} from "horsies";

const queue = Queue("default", { priority: 50 });

const report = defineTask({
  name: "report",
  signature: { input: h.object({ n: h.int() }), output: h.int() },
  execution: Execution.sharedAsync(queue, { cancelGrace: Duration.seconds(5) }),
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

export async function sendReports(app: Horsies): Promise<number> {
  await app.send(report, { n: 1 }); // expect: horsies/no-dropped-result droppedResult

  app.send(report, { n: 2 }); // expect: horsies/no-dropped-result droppedPromisedResult

  void (await app.send(report, { n: 3 }));

  const sent = await app.send(report, { n: 4 });

  if (!sent.ok) {
    return 0;
  }

  return readCount(app, sent.value.run);
}

async function readCount(app: Horsies, run: TaskRunRef<{ readonly n: number }, number, never>): Promise<number> {
  await app.wait(run, { maxWait: Duration.seconds(5) }); // expect: horsies/no-dropped-result droppedResult

  const outcome = await app.wait(run, { maxWait: Duration.seconds(5) });

  return outcome.ok ? 1 : 0;
}
