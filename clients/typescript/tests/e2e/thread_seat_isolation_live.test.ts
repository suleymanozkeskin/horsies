// End to end on live workers (real processes, real Postgres) on Node and on Bun: what a worker-thread seat of a
// `SHARED_THREAD` child keeps apart.
//
// - A call that a body makes after its job ended never reaches the next job of the same seat worker.
// - A body part that fails with nobody awaiting it does not end the seat worker, nor the run that it holds.
// - A seat worker that ends while it holds a run ends the child process, and the run ends as a lost attempt of its
//   child, never as an exception of the body.
// - A failure of `attempt.metadata()` in the seat dispatch is a defect of the bridge: it takes the path of a lost seat
//   (the child ends, the run ends as a lost attempt of its child), never `UNHANDLED_EXCEPTION`.
// - A seat worker that ends while neighbour seats run blocking bodies ends the child through the immediate exit of the
//   bridge with the core's code `SEAT_LOST` (85), never `process.exit(3)`: every run of the child reads the same exit fact.
// - A child whose app declares thread tasks checks its seat setup once at boot: an option text that cannot be read ends
//   the child before it is ready with the core's code `BAD_ARGUMENTS` (73), and no run is taken to end the child later.
// - A child of a CLI worker leaves with its parent, also while a seat body runs.
// - A seat worker sees the arguments of the command line of its child, and a Bun seat worker keeps the preload files
//   of its process.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Perennial,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
  type SuspectedTasks,
} from "../../perennial/src/index.ts";
import {
  BIN_PATH,
  endedWithin,
  PERENNIAL_INDEX_URL,
  spawnWorker,
  TS_ROOT,
  untilLive,
  WAIT_BOUND_MS,
} from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "perennial/src/engine/child_host.ts")).href;
const BRIDGE_URL = pathToFileURL(path.join(TS_ROOT, "perennial/src/engine/bridge.ts")).href;

/** The task whose `attempt.metadata()` the worker script makes fail in the child, before its seat dispatch reads it. */
const METADATA_FAULT_TASK = "seat_metadata_fault";

const TIMEOUT_MS = 180_000;
const POLL_MS = 50;

/** The code of the child exit table of the core for a lost seat (`core/worker/src/worker/executor/protocol/exit_codes.rs`, `SEAT_LOST_EXIT_CODE`). */
const SEAT_LOST_EXIT_CODE = 85;

/** The rounds of the seat loss test: each round loses one seat of a child that runs two more blocking bodies. */
const SEAT_LOSS_ROUNDS = 20;

/** The code of the child exit table of the core for arguments that a child cannot use (`BAD_ARGUMENTS_EXIT_CODE`). */
const BAD_ARGUMENTS_EXIT_CODE = 73;

/** The longest time from the exit of the seat body to the recorded end of any run of its child. The child ends at once,
 * and the worker records each end after it reaps the child; a bound of the test, not of the product. */
const SEAT_LOSS_END_BOUND_MS = 2_000;

const RUN_WAIT = Duration.seconds(25);
const PROGRAM_ARGUMENT = "--seat-program-argument";
const PRELOAD_GLOBAL = "__seatPreloadProbe";

interface RuntimeUnderTest {
  readonly label: string;
  readonly path: string;
}

const RUNTIMES: readonly RuntimeUnderTest[] = [
  { label: "Node", path: execFileSync("which", ["node"], { encoding: "utf8" }).trim() },
  { label: "Bun", path: execFileSync("which", ["bun"], { encoding: "utf8" }).trim() },
];

const OPTIONS = {
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
} as const;

const PATH_INPUT = h.object({ path: h.string() });

const LEAK = defineTask({ name: "seat_leak", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const NEXT = defineTask({ name: "seat_next", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const VALUE = defineTask({ name: "seat_value", input: h.int(), output: h.int(), ...OPTIONS });
const DETACHED = defineTask({ name: "seat_detached", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const LATE_TIMER = defineTask({ name: "seat_late_timer", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const EXIT = defineTask({ name: "seat_exit", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const METADATA_FAULT = defineTask({ name: METADATA_FAULT_TASK, input: h.none(), output: h.int(), ...OPTIONS });
const BUSY = defineTask({ name: "seat_busy", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const EXIT_WHEN_BUSY = defineTask({ name: "seat_exit_when_busy", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const HOLD = defineTask({ name: "seat_hold", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const SEES = defineTask({ name: "seat_sees", input: h.none(), output: h.string(), ...OPTIONS });

const CLIENT_DEFINITIONS = Definitions({
  tasks: [
    implement(LEAK, async () => ok(0)),
    implement(NEXT, async () => ok(0)),
    implement(VALUE, async () => ok(0)),
    implement(DETACHED, async () => ok(0)),
    implement(LATE_TIMER, async () => ok(0)),
    implement(EXIT, async () => ok(0)),
    implement(METADATA_FAULT, async () => ok(0)),
    implement(BUSY, async () => ok(0)),
    implement(EXIT_WHEN_BUSY, async () => ok(0)),
    implement(HOLD, async () => ok(0)),
    implement(SEES, async () => ok("")),
  ],
});

/** The task definitions and implementations that the seat worker script runs. Each body is source text. */
const TASKS_SOURCE = `
const sleep = (seconds) => new Promise((resolve) => setTimeout(resolve, Math.floor(seconds * 1000)));
const append = (file, text) => appendFileSync(file, text + "\\n");
const options = { execution: "SHARED_THREAD", timeout: Duration.seconds(30), retry: Retry.none(), retention: Retention.days(1) };
const pathInput = h.object({ path: h.string() });
const leak = defineTask({ name: "seat_leak", input: pathInput, output: h.int(), ...options });
const next = defineTask({ name: "seat_next", input: pathInput, output: h.int(), ...options });
const value = defineTask({ name: "seat_value", input: h.int(), output: h.int(), ...options });
const detached = defineTask({ name: "seat_detached", input: pathInput, output: h.int(), ...options });
const lateTimer = defineTask({ name: "seat_late_timer", input: pathInput, output: h.int(), ...options });
const exitTask = defineTask({ name: "seat_exit", input: pathInput, output: h.int(), ...options });
const metadataFault = defineTask({ name: ${JSON.stringify(METADATA_FAULT_TASK)}, input: h.none(), output: h.int(), ...options });
const busy = defineTask({ name: "seat_busy", input: pathInput, output: h.int(), ...options });
const exitWhenBusy = defineTask({ name: "seat_exit_when_busy", input: pathInput, output: h.int(), ...options });
const hold = defineTask({ name: "seat_hold", input: pathInput, output: h.int(), ...options });
const sees = defineTask({ name: "seat_sees", input: h.none(), output: h.string(), ...options });
const implementations = [
  implement(leak, async (attempt, input) => {
    // A body part that outlives its body: it calls the core once the next job of this seat has started.
    void (async () => {
      while (!existsSync(input.path + ".next")) {
        await sleep(0.02);
      }
      try {
        await attempt.app.send(value, 7);
        append(input.path, "SENT");
      } catch (cause) {
        append(input.path, "REFUSED " + (cause instanceof Error ? cause.message : String(cause)));
      }
    })();
    return ok(1);
  }),
  implement(next, async (_attempt, input) => {
    writeFileSync(input.path + ".next", "started");
    await sleep(2);
    return ok(2);
  }),
  implement(value, async (_attempt, input) => ok(input)),
  implement(detached, async (_attempt, input) => {
    Promise.reject(new Error("detached rejection marker"));
    await sleep(0.3);
    append(input.path, "BODY_RETURNED");
    return ok(1);
  }),
  implement(lateTimer, async () => {
    setTimeout(() => {
      throw new Error("late timer marker");
    }, 300);
    return ok(1);
  }),
  implement(exitTask, async (_attempt, input) => {
    append(input.path, String(process.pid));
    process.exit(9);
  }),
  implement(metadataFault, async () => ok(1)),
  implement(busy, async (_attempt, input) => {
    // A body that blocks its seat thread in a synchronous loop, so its seat cannot answer the main thread.
    writeFileSync(input.path + ".started", String(process.pid));
    const until = Date.now() + 25000;
    while (Date.now() < until) {}
    return ok(1);
  }),
  implement(exitWhenBusy, async (_attempt, input) => {
    while (!(existsSync(input.path + ".a.started") && existsSync(input.path + ".b.started"))) {
      await sleep(0.01);
    }
    append(input.path + ".exit", String(Date.now()));
    process.exit(9);
  }),
  implement(hold, async (_attempt, input) => {
    append(input.path, String(process.pid));
    await sleep(40);
    return ok(1);
  }),
  implement(sees, async () => ok(JSON.stringify({ argv: process.argv.slice(2), probe: globalThis.${PRELOAD_GLOBAL} ?? null }))),
];
`;

/** The lines that make attempt.metadata() throw for the metadata fault task in this child: the child host hands its
 * callbacks to the addon, and the task body callback gets an attempt whose metadata call fails. Every other call of the
 * attempt, and every other task, reach the core unchanged. */
const METADATA_FAULT_SOURCE = [
  `  const addon = getAddon();`,
  `  const nativeServeChild = addon.serveChild.bind(addon);`,
  `  addon.serveChild = (socketFd, workerPid, client, manifest, callbacks, ...others) => {`,
  `    const taskBody = callbacks.taskBody;`,
  `    const faulty = (inv) => ({`,
  `      taskName: inv.taskName,`,
  `      input: inv.input,`,
  `      attempt: {`,
  `        metadata: () => { throw new Error("metadata fault of the test"); },`,
  `        stopRequest: () => inv.attempt.stopRequest(),`,
  `        runWire: (meta, values) => inv.attempt.runWire(meta, values),`,
  `      },`,
  `    });`,
  `    const wrapped = { ...callbacks, taskBody: (callId, inv) => taskBody(callId, inv.taskName === ${JSON.stringify(METADATA_FAULT_TASK)} ? faulty(inv) : inv) };`,
  `    return nativeServeChild(socketFd, workerPid, client, manifest, wrapped, ...others);`,
  `  };`,
].join("\n");

/** The worker script: its own worker and its own child. `prologue` runs first in every process and in every seat
 * worker (it is the place of a top-level read of `process.argv`). `suspectedTasks` is the setting of the cluster for a
 * task whose attempts crash their child process. */
function workerScript(prologue: string, perProcess: string, suspectedTasks: SuspectedTasks = "TEST_ALONE"): string {
  return [
    `import { appendFileSync, existsSync, writeFileSync } from "node:fs";`,
    `import { Definitions, Duration, Perennial, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `import { checkChildMode } from ${JSON.stringify(CHILD_HOST_URL)};`,
    `import { getAddon } from ${JSON.stringify(BRIDGE_URL)};`,
    prologue,
    TASKS_SOURCE,
    `const definitions = Definitions({ tasks: implementations, cluster: { suspectedTasks: ${JSON.stringify(suspectedTasks)} } });`,
    `if (checkChildMode().mode === "CHILD") {`,
    METADATA_FAULT_SOURCE,
    `}`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: { name: "seat-isolation-worker", sharedThread: { count: 1, seatsPerProcess: ${perProcess}, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },`,
    `});`,
    `if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }`,
    `const stopped = await created.value.serve();`,
    `await created.value.close();`,
    `process.exit(stopped.kind === "OK" ? 0 : 3);`,
    "",
  ].join("\n");
}

async function until(holds: () => boolean, label: string): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, POLL_MS));
  }

  throw new Error(`timed out waiting for ${label}`);
}

function lines(file: string): string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

interface Ended {
  readonly kind: string;
  readonly value?: unknown;
  readonly reason?: { readonly code: string; readonly message?: string };
}

async function sendAndWait(client: Perennial, task: Parameters<Perennial["send"]>[0], input: unknown): Promise<Ended> {
  const sent = (await client.send(task, input as never)) as unknown as { readonly kind: string; readonly run: never };

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  return (await client.wait(sent.run, { maxWait: RUN_WAIT })) as unknown as Ended;
}

interface LiveWorker {
  readonly client: Perennial;
  readonly directory: string;
  readonly stderr: () => string;
}

/** A live worker that runs `scriptSource` as its own program, started on `runtime` with `launchArguments` before and
 * after the script path. */
async function withWorker(
  label: string,
  runtime: RuntimeUnderTest,
  launch: { readonly before: readonly string[]; readonly after: readonly string[]; readonly env: Record<string, string> },
  scriptSource: string,
  body: (worker: LiveWorker) => Promise<void>,
): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-seat-isolation-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "program.ts");

      writeFileSync(scriptPath, scriptSource, "utf8");

      const worker = spawnWorker([...launch.before, scriptPath, ...launch.after], databaseUrl, launch.env, runtime.path);
      const created = Perennial.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      try {
        await untilLive(created.value, worker.stderr);
        await body({ client: created.value, directory, stderr: worker.stderr });
      } catch (cause) {
        console.log(`${label} WORKER STDERR`, worker.stderr().slice(-4000));
        throw cause;
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended).catch(() => undefined);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

const PLAIN_LAUNCH = { before: [], after: [], env: {} } as const;

for (const runtime of RUNTIMES) {
  describe(`seat workers on ${runtime.label}`, () => {
    test("a call of an ended body is refused and never reaches the next job of the seat", { timeout: TIMEOUT_MS }, async () => {
      await withWorker("seat_stale_call", runtime, PLAIN_LAUNCH, workerScript("", "1"), async ({ client, directory }) => {
        const leakPath = path.join(directory, "leak");
        const first = await sendAndWait(client, LEAK, { path: leakPath });

        assert.equal(first.kind, "COMPLETED", JSON.stringify(first));

        const second = await sendAndWait(client, NEXT, { path: leakPath });

        assert.equal(second.kind, "COMPLETED", JSON.stringify(second));
        await until(() => lines(leakPath).length > 0, "the late call of the ended body to answer");

        const [answer] = lines(leakPath);

        assert.ok(answer?.startsWith("REFUSED "), `the late call was not refused: ${JSON.stringify(lines(leakPath))}`);
      });
    });

    test("a body part that fails with nobody awaiting it ends neither its run nor the next run", { timeout: TIMEOUT_MS }, async () => {
      await withWorker("seat_detached", runtime, PLAIN_LAUNCH, workerScript("", "1"), async ({ client, directory, stderr }) => {
        const bodyPath = path.join(directory, "detached");
        const detached = await sendAndWait(client, DETACHED, { path: bodyPath });

        assert.equal(detached.kind, "COMPLETED", JSON.stringify(detached));
        assert.equal(detached.value, 1);
        assert.deepEqual(lines(bodyPath), ["BODY_RETURNED"]);

        // The timer error comes after its body returned: it meets the next job of the seat.
        const late = await sendAndWait(client, LATE_TIMER, { path: bodyPath });

        assert.equal(late.kind, "COMPLETED", JSON.stringify(late));

        const next = await sendAndWait(client, NEXT, { path: path.join(directory, "next") });

        assert.equal(next.kind, "COMPLETED", JSON.stringify(next));
        assert.equal(next.value, 2);
        await until(() => stderr().includes("late timer marker"), "the late timer error in the child log");
        assert.ok(stderr().includes("detached rejection marker"), stderr().slice(-2000));
      });
    });

    test("a seat worker that ends with a run ends the run as a lost attempt of its child, and the worker serves on", { timeout: TIMEOUT_MS }, async () => {
      await withWorker("seat_exit", runtime, PLAIN_LAUNCH, workerScript("", "1"), async ({ client, directory, stderr }) => {
        const exitPath = path.join(directory, "exit");
        const ended = await sendAndWait(client, EXIT, { path: exitPath });

        assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));
        assert.equal(
          ended.reason?.code,
          "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
          `a lost seat worker blamed the body: ${JSON.stringify(ended)}; stderr: ${stderr().slice(-1500)}`,
        );
        assert.ok(stderr().includes("the seat worker ended with exit code 9"), stderr().slice(-2000));

        const later = await sendAndWait(client, VALUE, 5);

        assert.equal(later.kind, "COMPLETED", JSON.stringify(later));
        assert.equal(later.value, 5);
      });
    });

    test("a failure of the attempt metadata in the seat dispatch ends the run as a lost attempt of its child, and the worker serves on", { timeout: TIMEOUT_MS }, async () => {
      await withWorker("seat_metadata", runtime, PLAIN_LAUNCH, workerScript("", "1"), async ({ client, stderr }) => {
        const ended = await sendAndWait(client, METADATA_FAULT, null);

        assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));
        assert.equal(
          ended.reason?.code,
          "ATTEMPT_LOST_SEAT_DEFECT",
          `a failure of our bridge is a defect of the seat and blames no body: ${JSON.stringify(ended)}; stderr: ${stderr().slice(-1500)}`,
        );
        assert.ok(stderr().includes("the metadata of the attempt failed"), stderr().slice(-2000));

        const later = await sendAndWait(client, VALUE, 5);

        assert.equal(later.kind, "COMPLETED", JSON.stringify(later));
        assert.equal(later.value, 5);
      });
    });

    test("a seat that ends while two neighbour seats run blocking bodies ends the child with the code SEAT_LOST, each time", { timeout: TIMEOUT_MS }, async () => {
      // Each round needs its three runs in one child process, also after the same tasks crashed one.
      await withWorker("seat_loss_busy", runtime, PLAIN_LAUNCH, workerScript("", "3", "KEEP_SHARED"), async ({ client, directory, stderr }) => {
        const facts: string[] = [];
        const slowest: number[] = [];

        for (let round = 0; round < SEAT_LOSS_ROUNDS; round += 1) {
          const base = path.join(directory, `round${String(round)}`);

          const sent = await Promise.all([
            client.send(BUSY, { path: `${base}.a` }),
            client.send(BUSY, { path: `${base}.b` }),
            client.send(EXIT_WHEN_BUSY, { path: base }),
          ]);

          for (const one of sent) {
            assert.equal(one.kind, "SENT", JSON.stringify(one));
          }

          for (const one of sent) {
            if (one.kind !== "SENT") {
              return;
            }

            const ended = (await client.wait(one.run, { maxWait: RUN_WAIT })) as unknown as Ended;

            assert.equal(ended.kind, "NOT_COMPLETED", `round ${String(round)}: ${JSON.stringify(ended)}; stderr: ${stderr().slice(-1500)}`);

            const attempts = await client.attempts(one.run);

            assert.equal(attempts.kind, "FOUND", JSON.stringify(attempts));

            if (attempts.kind !== "FOUND") {
              return;
            }

            const first = attempts.value[0];

            assert.equal(first?.kind, "ENDED", JSON.stringify(first));

            if (first?.kind !== "ENDED") {
              return;
            }

            facts.push(`${String(first.exitKind)}:${String(first.exitValue)}`);

            const exitedAt = Number(lines(`${base}.exit`)[0]);

            slowest.push(first.end.endedAt.toDate().getTime() - exitedAt);
          }
        }

        assert.deepEqual(
          [...new Set(facts)],
          [`EXIT_CODE:${String(SEAT_LOST_EXIT_CODE)}`],
          `the exit facts of ${String(facts.length)} attempts differ: ${JSON.stringify(facts)}`,
        );
        assert.equal(facts.length, SEAT_LOSS_ROUNDS * 3);
        assert.ok(
          Math.max(...slowest) <= SEAT_LOSS_END_BOUND_MS,
          `a run ended ${String(Math.max(...slowest))} ms after the seat body exited; bound ${String(SEAT_LOSS_END_BOUND_MS)} ms`,
        );
      });
    });

    test("a child of a CLI worker ends with its parent while a seat body runs", { timeout: TIMEOUT_MS }, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "perennial-seat-parent-gone-"));
      let childPid = 0;

      try {
        await withTempDatabase("seat_parent_gone", async (databaseUrl) => {
          const modulePath = path.join(directory, "worker_module.ts");
          const holdPath = path.join(directory, "hold");

          writeFileSync(modulePath, cliModuleSource(), "utf8");

          const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl, {}, runtime.path);
          const created = Perennial.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl } });

          assert.equal(created.kind, "OK", JSON.stringify(created));

          if (created.kind !== "OK") {
            return;
          }

          try {
            await untilLive(created.value, worker.stderr);

            const sent = await created.value.send(HOLD, { path: holdPath });

            assert.equal(sent.kind, "SENT", JSON.stringify(sent));
            await until(() => lines(holdPath).length > 0, "the seat body to start");
            childPid = Number(lines(holdPath)[0]);
            assert.ok(Number.isSafeInteger(childPid) && childPid > 0, String(lines(holdPath)));

            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended);
            await until(() => !processExists(childPid), `the child ${String(childPid)} to end after its parent`);
          } finally {
            worker.child.kill("SIGKILL");
            await created.value.close();
          }
        });
      } finally {
        if (childPid > 0 && processExists(childPid)) {
          process.kill(childPid, "SIGKILL");
        }

        rmSync(directory, { recursive: true, force: true });
      }
    });

    test("a seat worker sees the arguments of the command line of its child", { timeout: TIMEOUT_MS }, async () => {
      const prologue = `if (process.argv[2] !== ${JSON.stringify(PROGRAM_ARGUMENT)}) { throw new Error("argv lost: " + JSON.stringify(process.argv.slice(2))); }`;

      await withWorker(
        "seat_argv",
        runtime,
        { before: [], after: [PROGRAM_ARGUMENT], env: {} },
        workerScript(prologue, "1"),
        async ({ client, stderr }) => {
          const sees = await sendAndWait(client, SEES, null);

          assert.equal(sees.kind, "COMPLETED", `${JSON.stringify(sees)}; stderr: ${stderr().slice(-1500)}`);
          assert.deepEqual((JSON.parse(String(sees.value)) as { argv: string[] }).argv, [PROGRAM_ARGUMENT]);
        },
      );
    });
  });
}

describe("a child whose seat setup is wrong", () => {
  const bun = RUNTIMES.find((runtime) => runtime.label === "Bun");

  test("ends before it is ready with the code BAD_ARGUMENTS when BUN_OPTIONS has a quote that is not closed", { timeout: TIMEOUT_MS }, async () => {
    assert.ok(bun !== undefined);

    const directory = mkdtempSync(path.join(tmpdir(), "perennial-seat-setup-"));

    try {
      await withTempDatabase("seat_setup", async (databaseUrl) => {
        const scriptPath = path.join(directory, "program.ts");

        writeFileSync(scriptPath, workerScript("", "1"), "utf8");

        const bunOptions = `${process.env["BUN_OPTIONS"] ?? ""} --preload 'not-closed`;
        const worker = spawnWorker([scriptPath], databaseUrl, { BUN_OPTIONS: bunOptions }, bun.path);

        try {
          await endedWithin(worker.ended);
          assert.ok(
            worker.stderr().includes(`exit code ${String(BAD_ARGUMENTS_EXIT_CODE)} (BAD_ARGUMENTS)`),
            `the child did not end with BAD_ARGUMENTS: ${worker.stderr().slice(-2500)}`,
          );
          assert.ok(worker.stderr().includes("quote that is not closed"), worker.stderr().slice(-2500));
          assert.match(worker.stderr(), /SeatSetupRefused: .*quote that is not closed/u, "the worker names the cause");
          assert.ok(!worker.stderr().includes("SEAT_LOST"), "a seat was started and lost");
        } finally {
          worker.child.kill("SIGKILL");
        }
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

/** The module of a CLI worker (`perennial worker <module>`) that has the hold task and one thread seat. */
function cliModuleSource(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Perennial, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
    `const sleep = (seconds) => new Promise((resolve) => setTimeout(resolve, Math.floor(seconds * 1000)));`,
    `const hold = defineTask({ name: "seat_hold", input: h.object({ path: h.string() }), output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });`,
    `const implementations = [implement(hold, async (_attempt, input) => {`,
    `  appendFileSync(input.path, String(process.pid) + "\\n");`,
    `  await sleep(40);`,
    `  return ok(1);`,
    `})];`,
    `export const definitions = Definitions({ tasks: implementations });`,
    `const created = Perennial.create(definitions, {`,
    `  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },`,
    `  worker: { name: "seat-parent-gone", sharedThread: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(60) },`,
    `});`,
    `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
    `export const app = created.value;`,
    "",
  ].join("\n");
}

function processExists(pid: number): boolean {
  try {
    process.kill(pid, 0);

    return true;
  } catch {
    return false;
  }
}

describe("a Bun seat worker keeps the preload files of its process", () => {
  const bun = RUNTIMES.find((runtime) => runtime.label === "Bun");

  if (bun === undefined) {
    return;
  }

  const preloadSource = `globalThis.${PRELOAD_GLOBAL} = 1;\n`;

  for (const placing of ["command line flag", "BUN_OPTIONS with a quoted path that holds a blank"] as const) {
    test(`a preload given as a ${placing} runs in the seat worker`, { timeout: TIMEOUT_MS }, async () => {
      const preloadFolder = mkdtempSync(path.join(tmpdir(), "Perennial seat preload "));
      const preloadPath = path.join(preloadFolder, "setup file.ts");

      mkdirSync(preloadFolder, { recursive: true });
      writeFileSync(preloadPath, preloadSource, "utf8");

      const launch =
        placing === "command line flag"
          ? { before: ["--preload", preloadPath], after: [], env: {} }
          : { before: [], after: [], env: { BUN_OPTIONS: `${process.env["BUN_OPTIONS"] ?? ""} --preload "${preloadPath}"` } };

      try {
        await withWorker("seat_preload", bun, launch, workerScript("", "1"), async ({ client, stderr }) => {
          const sees = await sendAndWait(client, SEES, null);

          assert.equal(sees.kind, "COMPLETED", `${JSON.stringify(sees)}; stderr: ${stderr().slice(-1500)}`);
          assert.equal((JSON.parse(String(sees.value)) as { probe: number | null }).probe, 1);
        });
      } finally {
        rmSync(preloadFolder, { recursive: true, force: true });
      }
    });
  }
});
