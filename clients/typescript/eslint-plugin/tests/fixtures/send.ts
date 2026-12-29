// A user's module that sends a task and reads its result. Each line that ends with an `expect` comment gets the
// report of that rule and message id; no other line gets a report (tests/typescript-7-project.test.ts).

import {
  defineTask,
  Duration,
  h,
  ignore,
  Queue,
  Retention,
  Retry,
  type Perennial,
  type TaskRunRef,
} from "perennial-engine";

const queue = Queue("default", { priority: 50 });

const report = defineTask({
  name: "report",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export async function sendReports(app: Perennial): Promise<number> {
  await app.send(report, { n: 1 }); // expect: perennial/no-dropped-result droppedResult

  app.send(report, { n: 2 }); // expect: perennial/no-dropped-result droppedPromisedResult, @typescript-eslint/no-floating-promises floatingVoid

  void (await app.send(report, { n: 3 })); // expect: perennial/no-dropped-result voidedResult

  ignore(await app.send(report, { n: 5 }));

  const sent = await app.send(report, { n: 4 });

  if (sent.kind !== "SENT") {
    return 0;
  }

  return readCount(app, sent.run);
}

async function readCount(app: Perennial, run: TaskRunRef<{ readonly n: number }, number, never>): Promise<number> {
  await app.wait(run, { maxWait: Duration.seconds(5) }); // expect: perennial/no-dropped-result droppedResult

  const outcome = await app.wait(run, { maxWait: Duration.seconds(5) });

  return outcome.kind === "COMPLETED" ? 1 : 0;
}
