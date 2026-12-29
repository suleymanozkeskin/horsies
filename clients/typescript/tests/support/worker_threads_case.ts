// Run in a process of its own: two worker threads, one after the other, each run one task on a test runtime. Prints one
// line per thread: how its run ended. The main thread never loads the addon.

import { isMainThread, parentPort, Worker, workerData } from "node:worker_threads";

/** What the main thread gives a thread. */
interface ThreadInput {
  readonly databaseUrl: string;
}

async function runOneTask(databaseUrl: string): Promise<string> {
  const { requireDevAddon } = await import("../../perennial/src/native/dev-addon.ts");

  requireDevAddon();

  const { Definitions, defineTask, Duration, h, ignore, implement, ok, Retention, TestRuntime } = await import("../../perennial/src/index.ts");
  const task = defineTask({ name: "thread_task", input: h.none(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(20), retention: Retention.days(1) });
  const created = await TestRuntime.create(Definitions({ tasks: [implement(task, async () => ok(1))] }), { url: databaseUrl });

  if (created.kind !== "OK") {
    return `the runtime was refused: ${JSON.stringify(created.error)}`;
  }

  await using runtime = created.value;
  const sent = await runtime.app.send(task, null);

  if (sent.kind !== "SENT") {
    return `the send gave ${sent.kind}`;
  }

  ignore(await runtime.runUntilIdle({ maxItems: 50 }));

  const end = await runtime.app.wait(sent.run, { maxWait: Duration.seconds(5) });

  return end.kind === "NOT_COMPLETED" ? `${end.kind} ${end.reason.code}: ${end.reason.detail}` : end.kind;
}

if (isMainThread) {
  const databaseUrl = process.argv[2] ?? "";

  for (const number of [1, 2]) {
    const text = await new Promise<string>((resolve, reject) => {
      let said = "the thread said nothing";
      const thread = new Worker(new URL(import.meta.url), { workerData: { databaseUrl } satisfies ThreadInput });

      thread.on("message", (message: string) => {
        said = message;
      });
      thread.on("error", reject);
      thread.on("exit", () => {
        resolve(said);
      });
    });

    process.stdout.write(`thread ${String(number)}: ${text}\n`);
  }

  process.exit(0);
}

// SAFETY: the main thread above starts each thread with a `ThreadInput`.
parentPort?.postMessage(await runOneTask((workerData as ThreadInput).databaseUrl));

process.exit(0);
