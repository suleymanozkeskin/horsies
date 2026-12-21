// The TypeScript side of the cross-language boundary tests.
//
// Commands (the database URL comes from HORSIES_XLANG_DATABASE_URL):
//   worker | send | start | read <task run id>
//
// `worker` exits 3 and prints `REFUSAL <code> <detail>` on a refusal. `send` and `start` print
// `RUN_ID <id>` on success. `read` prints `STATE ...` and `WAIT ...` with the refusal code when the
// call is refused.

import {
  Definitions,
  Duration,
  Horsies,
  Retention,
  Retry,
  Schedule,
  SchedulePattern,
  TaskRunId,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from "../../clients/typescript/horsies/src/index.ts";
import { loadDevAddon } from "../../clients/typescript/horsies/src/native/dev-addon.ts";
import { checkChildMode, serveChildProcess } from "../../clients/typescript/horsies/src/engine/child_host.ts";

const loaded = loadDevAddon(process.env["HORSIES_NATIVE_ADDON_PATH"]);

if (loaded.kind !== "loaded" && loaded.kind !== "otherLoadKept") {
  throw new Error(`the dev addon did not load: ${JSON.stringify(loaded)}`);
}

const xlangTask = defineTask({
  name: "xlang_task",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const xlangWorkflow = defineDurableFunction({
  name: "xlang_workflow",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const xlangSchedule = Schedule({
  name: "xlang_schedule",
  target: xlangTask,
  input: 10,
  pattern: SchedulePattern.interval(Duration.hours(1)),
  timezone: "UTC",
  catchUp: 1,
});

const definitions = Definitions({
  tasks: [implement(xlangTask, async (_attempt, input) => ok(input))],
  workflows: [implement(xlangWorkflow, async (_ctx, input) => ok(input))],
  schedules: [xlangSchedule],
});

const childMode = checkChildMode();

if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {
  const code = await serveChildProcess({
    socketFd: childMode.socketFd,
    workerPid: childMode.workerPid,
    definitions,
  });

  process.exit(code);
}

function databaseUrl(): string {
  const value = process.env["HORSIES_XLANG_DATABASE_URL"] ?? "";

  if (value.length === 0) {
    throw new Error("HORSIES_XLANG_DATABASE_URL is not set");
  }

  return value;
}

type Reason = {
  readonly code?: string;
  readonly detail?: string;
};

function refusalOf(outcome: { readonly reason?: Reason; readonly error?: Reason }): Reason | undefined {
  return outcome.reason ?? outcome.error;
}

function printRefusal(outcome: { readonly reason?: Reason; readonly error?: Reason }): void {
  const reason = refusalOf(outcome);
  process.stdout.write(`REFUSAL ${String(reason?.code)} ${reason?.detail ?? ""}\n`);
}

function createWorker(): Horsies {
  const created = Horsies.create(definitions, {
    database: { url: databaseUrl() },
    worker: {
      name: "xlang-worker",
      sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) },
      workflows: { wakeUpCrashLimit: 3 },
      shutdownWaitLimit: Duration.seconds(10),
    },
    scheduler: { checkInterval: Duration.seconds(1) },
  });

  if (created.kind !== "OK") {
    throw new Error(`create refused: ${JSON.stringify(created.error)}`);
  }

  return created.value;
}

function createSender(): Horsies {
  const created = Horsies.create(definitions, { database: { url: databaseUrl() } });

  if (created.kind !== "OK") {
    throw new Error(`create refused: ${JSON.stringify(created.error)}`);
  }

  return created.value;
}

async function worker(): Promise<number> {
  const app = createWorker();
  const stopped = await app.serve();

  await app.close();

  if (stopped.kind === "OK") {
    process.stdout.write("SERVE_OK\n");
    return 0;
  }

  printRefusal(stopped);
  return 3;
}

async function send(): Promise<number> {
  const app = createSender();
  const outcome = await app.send(xlangTask, 10);

  await app.close();

  if (outcome.kind === "SENT") {
    process.stdout.write(`RUN_ID ${outcome.run.id.toText()}\n`);
    return 0;
  }

  printRefusal(outcome as never);
  return 3;
}

async function start(): Promise<number> {
  const app = createSender();
  const outcome = await app.start(xlangWorkflow, 10);

  await app.close();

  if (outcome.kind === "STARTED") {
    process.stdout.write(`RUN_ID ${outcome.run.id.toText()}\n`);
    return 0;
  }

  printRefusal(outcome as never);
  return 3;
}

function printOutcome(label: string, outcome: { readonly kind: string; readonly reason?: Reason }): void {
  const reason = outcome.reason;

  if (reason === undefined) {
    process.stdout.write(`${label} ${outcome.kind}\n`);
  } else {
    process.stdout.write(`${label} ${String(reason.code)} ${reason.detail ?? ""}\n`);
  }
}

async function read(runText: string): Promise<number> {
  const parsed = TaskRunId.parse(runText);

  if (parsed.kind !== "OK") {
    throw new Error(`run id refused: ${JSON.stringify(parsed)}`);
  }

  const ref = xlangTask.ref(parsed.value);
  const app = createSender();
  const state = await app.state(ref);
  const waited = await app.wait(ref, { maxWait: Duration.seconds(1) });

  await app.close();
  printOutcome("STATE", state as never);
  printOutcome("WAIT", waited as never);
  return 0;
}

const argv = process.argv.slice(2);
const command = argv[0];
let exitCode: number;

if (command === "worker") {
  exitCode = await worker();
} else if (command === "send") {
  exitCode = await send();
} else if (command === "start") {
  exitCode = await start();
} else if (command === "read" && argv[1] !== undefined) {
  exitCode = await read(argv[1]);
} else {
  process.stderr.write("usage: ts_app.ts worker|send|start|read <id>\n");
  exitCode = 2;
}

process.exit(exitCode);
