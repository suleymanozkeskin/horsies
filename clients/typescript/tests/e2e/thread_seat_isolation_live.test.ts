// End to end on live workers (real processes, real Postgres) on Node and on Bun: what a worker-thread seat of a
// `SHARED_THREAD` child keeps apart.
//
// - A call that a body makes after its job ended never reaches the next job of the same seat worker.
// - A body part that fails with nobody awaiting it does not end the seat worker, nor the run that it holds.
// - A seat worker that ends while it holds a run ends the child process, and the run ends as a lost attempt of its
//   child, never as an exception of the body.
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
  Horsies,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import {
  BIN_PATH,
  endedWithin,
  HORSIES_INDEX_URL,
  spawnWorker,
  TS_ROOT,
  untilLive,
  WAIT_BOUND_MS,
} from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/v9/child_host.ts")).href;
const TIMEOUT_MS = 180_000;
const POLL_MS = 50;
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
  implement(hold, async (_attempt, input) => {
    append(input.path, String(process.pid));
    await sleep(40);
    return ok(1);
  }),
  implement(sees, async () => ok(JSON.stringify({ argv: process.argv.slice(2), probe: globalThis.${PRELOAD_GLOBAL} ?? null }))),
];
`;

/** The worker script: its own worker and its own child. `prologue` runs first in every process and in every seat
 * worker (it is the place of a top-level read of `process.argv`). */
function workerScript(prologue: string, perProcess: string): string {
  return [
    `import { appendFileSync, existsSync, writeFileSync } from "node:fs";`,
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};`,
    prologue,
    TASKS_SOURCE,
    `const definitions = Definitions({ tasks: implementations });`,
    `const childMode = checkChildMode();`,
    `if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {`,
    `  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });`,
    `  process.exit(code);`,
    `}`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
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

async function sendAndWait(client: Horsies, task: Parameters<Horsies["send"]>[0], input: unknown): Promise<Ended> {
  const sent = (await client.send(task, input as never)) as unknown as { readonly kind: string; readonly run: never };

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  return (await client.wait(sent.run, { maxWait: RUN_WAIT })) as unknown as Ended;
}

interface LiveWorker {
  readonly client: Horsies;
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
  const directory = mkdtempSync(path.join(tmpdir(), "horsies-seat-isolation-"));

  try {
    await withTempDatabase(label, async (databaseUrl) => {
      const scriptPath = path.join(directory, "program.ts");

      writeFileSync(scriptPath, scriptSource, "utf8");

      const worker = spawnWorker([...launch.before, scriptPath, ...launch.after], databaseUrl, launch.env, runtime.path);
      const created = Horsies.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl } });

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

    test("a child of a CLI worker ends with its parent while a seat body runs", { timeout: TIMEOUT_MS }, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "horsies-seat-parent-gone-"));
      let childPid = 0;

      try {
        await withTempDatabase("seat_parent_gone", async (databaseUrl) => {
          const modulePath = path.join(directory, "worker_module.ts");
          const holdPath = path.join(directory, "hold");

          writeFileSync(modulePath, cliModuleSource(), "utf8");

          const worker = spawnWorker([BIN_PATH, "worker", modulePath], databaseUrl, {}, runtime.path);
          const created = Horsies.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl } });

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

/** The module of a CLI worker (`horsies worker <module>`) that has the hold task and one thread seat. */
function cliModuleSource(): string {
  return [
    `import { appendFileSync } from "node:fs";`,
    `import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};`,
    `const sleep = (seconds) => new Promise((resolve) => setTimeout(resolve, Math.floor(seconds * 1000)));`,
    `const hold = defineTask({ name: "seat_hold", input: h.object({ path: h.string() }), output: h.int(), execution: "SHARED_THREAD", timeout: Duration.seconds(60), retry: Retry.none(), retention: Retention.days(1) });`,
    `const implementations = [implement(hold, async (_attempt, input) => {`,
    `  appendFileSync(input.path, String(process.pid) + "\\n");`,
    `  await sleep(40);`,
    `  return ok(1);`,
    `})];`,
    `export const definitions = Definitions({ tasks: implementations });`,
    `const created = Horsies.create(definitions, {`,
    `  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },`,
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
      const preloadFolder = mkdtempSync(path.join(tmpdir(), "horsies seat preload "));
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
