// End to end on live workers (real processes, real Postgres) on Node and on Bun: a shared async child whose only
// occupants are second-cancelled stops at once, and the body of the second cancel does not go on running.
//
// A JavaScript body cannot be dropped as a Python coroutine is: after the cancel grace the child sends the second cancel
// and the host abandons the body, but the promise of the body still runs on its event loop. The child host therefore
// ends the process through the immediate exit of the bridge when it returns with an abandoned body
// (`clients/typescript/bridge/src/child/exit.rs`, `spawn_host_thread`). The Python twin is
// `clients/python/tests/e2e/scenarios/test_closing_child.py` (a closed child retires after its last occupant); it holds a
// neighbour, so it cannot show the stop. Here the second-cancelled run is the only occupant of its child:
//
// - both runs end cancelled;
// - the child process of the bodies is gone within `CHILD_STOP_BOUND_MS` of the run ends;
// - the side effect that each body would write after its delay never appears;
// - the worker serves on: the next run completes in a replacement child.
//
// A control run of the same body, with no cancel, writes its effect: the missing effect above is the stop of the body.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { describe, test } from "bun:test";

import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from "../../horsies/src/index.ts";
import { endedWithin, HORSIES_INDEX_URL, spawnWorker, TS_ROOT, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const CHILD_HOST_URL = pathToFileURL(path.join(TS_ROOT, "horsies/src/engine/child_host.ts")).href;
const TIMEOUT_MS = 120_000;
const POLL_MS = 20;

/** How long the stubborn body waits before its side effect. The effect is due long after the cancel grace (1 s) and
 * the stop of the child, so a body that runs on after its second cancel is seen. */
const EFFECT_DELAY_MS = 8_000;

/** How long past the due time of the effect the test waits before it reads that no effect was written. */
const EFFECT_MARGIN_MS = 2_000;

/** The longest time from the end of the second-cancelled run to the end of its child process. The worker stops a closed
 * child with no occupant at once and the child ends through the immediate exit: a bound of the test, not of the
 * product. */
const CHILD_STOP_BOUND_MS = 3_000;

/** How long a run end or a body start may take on a loaded machine. */
const STEP_BOUND_MS = 30_000;

interface RuntimeUnderTest {
  readonly label: string;
  readonly path: string;
}

const RUNTIMES: readonly RuntimeUnderTest[] = [
  { label: "Node", path: execFileSync("which", ["node"], { encoding: "utf8" }).trim() },
  { label: "Bun", path: process.execPath },
];

const PATH_INPUT = h.object({ path: h.string() });

const OPTIONS = {
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(600),
  retry: Retry.none(),
  retention: Retention.days(1),
} as const;

const STUBBORN = defineTask({ name: "second_cancel_stubborn", input: PATH_INPUT, output: h.int(), ...OPTIONS });
const NEXT = defineTask({ name: "second_cancel_next", input: h.int(), output: h.int(), ...OPTIONS });

const CLIENT_DEFINITIONS = Definitions({
  tasks: [implement(STUBBORN, async () => ok(0)), implement(NEXT, async () => ok(0))],
});

/** The program of the worker: its own worker and its own child. `stubborn` never looks at its stop request. */
const WORKER_SOURCE = `
import { appendFileSync, writeFileSync } from "node:fs";
import { Definitions, Duration, Horsies, Retention, Retry, defineTask, h, implement, ok } from ${JSON.stringify(HORSIES_INDEX_URL)};
import { checkChildMode, serveChildProcess } from ${JSON.stringify(CHILD_HOST_URL)};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const options = { execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(1), timeout: Duration.seconds(600), retry: Retry.none(), retention: Retention.days(1) };
const pathInput = h.object({ path: h.string() });
const stubborn = defineTask({ name: "second_cancel_stubborn", input: pathInput, output: h.int(), ...options });
const next = defineTask({ name: "second_cancel_next", input: h.int(), output: h.int(), ...options });
const definitions = Definitions({
  tasks: [
    implement(stubborn, async (_attempt, input) => {
      writeFileSync(input.path + ".pid", String(process.pid));
      await sleep(${String(EFFECT_DELAY_MS)});
      appendFileSync(input.path + ".effect", "the body ran on after its second cancel\\n");
      return ok(1);
    }),
    implement(next, async (_attempt, input) => ok(input)),
  ],
});
const childMode = checkChildMode();
if (childMode.mode === "CHILD" && childMode.socketFd !== undefined && childMode.workerPid !== undefined) {
  const code = await serveChildProcess({ socketFd: childMode.socketFd, workerPid: childMode.workerPid, definitions });
  process.exit(code);
}
const created = Horsies.create(definitions, {
  database: { url: process.env.HORSIES_CLI_DB_URL ?? "" },
  worker: { name: "second-cancel-worker", sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(60) },
});
if (created.kind !== "OK") { process.stderr.write(JSON.stringify(created.error.problems)); process.exit(2); }
const stopped = await created.value.serve();
await created.value.close();
process.exit(stopped.kind === "OK" ? 0 : 3);
`;

const pause = (milliseconds: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function until(holds: () => boolean, label: string, boundMs: number): Promise<void> {
  const deadline = Date.now() + boundMs;

  while (Date.now() < deadline) {
    if (holds()) {
      return;
    }

    await pause(POLL_MS);
  }

  throw new Error(`timed out waiting for ${label}`);
}

function processExists(pid: number): boolean {
  try {
    process.kill(pid, 0);

    return true;
  } catch {
    return false;
  }
}

for (const runtime of RUNTIMES) {
  describe(`a closed shared async child on ${runtime.label}`, () => {
    test("a child whose only occupants are second-cancelled stops at once, and the bodies do not run on", async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "horsies-second-cancel-"));
      const bodyPaths = [path.join(directory, "stubborn-a"), path.join(directory, "stubborn-b")];

      try {
        await withTempDatabase("second_cancel", async (databaseUrl) => {
          const scriptPath = path.join(directory, "program.ts");

          writeFileSync(scriptPath, WORKER_SOURCE, "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl, {}, runtime.path);
          const created = Horsies.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl } });

          assert.equal(created.kind, "OK", JSON.stringify(created));

          if (created.kind !== "OK") {
            return;
          }

          const client = created.value;
          let childPid = 0;

          try {
            await untilLive(client, worker.stderr);

            const runs = [];

            for (const bodyPath of bodyPaths) {
              const sent = await client.send(STUBBORN, { path: bodyPath });

              assert.equal(sent.kind, "SENT", JSON.stringify(sent));

              if (sent.kind !== "SENT") {
                return;
              }

              runs.push(sent.run);
            }

            for (const bodyPath of bodyPaths) {
              await until(() => existsSync(`${bodyPath}.pid`), "a stubborn body to start", STEP_BOUND_MS);
            }

            const startedAt = Date.now();
            const pids = new Set(bodyPaths.map((bodyPath) => Number(readFileSync(`${bodyPath}.pid`, "utf8"))));

            assert.equal(pids.size, 1, `the two bodies run in one child: ${JSON.stringify([...pids])}`);
            childPid = [...pids][0] ?? 0;
            assert.ok(Number.isSafeInteger(childPid) && childPid > 0, String(childPid));
            assert.ok(processExists(childPid), "the child of the bodies is not running");

            for (const run of runs) {
              const cancelled = await client.cancel(run, { reason: "second cancel test", scope: "STOP_IF_RUNNING" });

              assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
            }

            for (const run of runs) {
              const ended = await client.wait(run, { maxWait: Duration.milliseconds(STEP_BOUND_MS) });

              assert.equal(ended.kind, "NOT_COMPLETED", JSON.stringify(ended));
            }

            const endedAt = Date.now();

            await until(() => !processExists(childPid), `the child ${String(childPid)} to stop`, CHILD_STOP_BOUND_MS);

            assert.ok(
              Date.now() - endedAt <= CHILD_STOP_BOUND_MS,
              `the child of the second-cancelled bodies stopped ${String(Date.now() - endedAt)} ms after the run ends`,
            );

            // The effect of a body is due at `EFFECT_DELAY_MS` after its start; wait past it.
            await pause(Math.max(0, startedAt + EFFECT_DELAY_MS + EFFECT_MARGIN_MS - Date.now()));

            for (const bodyPath of bodyPaths) {
              assert.equal(existsSync(`${bodyPath}.effect`), false, "a body ran on after its second cancel");
            }

            const later = await client.send(NEXT, 5);

            assert.equal(later.kind, "SENT", JSON.stringify(later));

            if (later.kind === "SENT") {
              const laterEnd = await client.wait(later.run, { maxWait: Duration.milliseconds(STEP_BOUND_MS) });

              assert.equal(laterEnd.kind, "COMPLETED", `${JSON.stringify(laterEnd)}; stderr: ${worker.stderr().slice(-2000)}`);
            }
          } catch (cause) {
            console.log(`${runtime.label} WORKER STDERR`, worker.stderr().slice(-4000));
            throw cause;
          } finally {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended).catch(() => undefined);

            if (childPid > 0 && processExists(childPid)) {
              process.kill(childPid, "SIGKILL");
            }

            await client.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);

    test("control: the same body writes its effect when no cancel stops it", async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "horsies-second-cancel-control-"));
      const bodyPath = path.join(directory, "control");

      try {
        await withTempDatabase("second_cancel_ctl", async (databaseUrl) => {
          const scriptPath = path.join(directory, "program.ts");

          writeFileSync(scriptPath, WORKER_SOURCE, "utf8");

          const worker = spawnWorker([scriptPath], databaseUrl, {}, runtime.path);
          const created = Horsies.create(CLIENT_DEFINITIONS, { database: { url: databaseUrl } });

          assert.equal(created.kind, "OK", JSON.stringify(created));

          if (created.kind !== "OK") {
            return;
          }

          const client = created.value;

          try {
            await untilLive(client, worker.stderr);

            const sent = await client.send(STUBBORN, { path: bodyPath });

            assert.equal(sent.kind, "SENT", JSON.stringify(sent));

            if (sent.kind === "SENT") {
              await until(() => existsSync(`${bodyPath}.effect`), "the effect of the uncancelled body", EFFECT_DELAY_MS + STEP_BOUND_MS);

              const ended = await client.wait(sent.run, { maxWait: Duration.milliseconds(STEP_BOUND_MS) });

              assert.equal(ended.kind, "COMPLETED", JSON.stringify(ended));
            }
          } finally {
            worker.child.kill("SIGKILL");
            await endedWithin(worker.ended).catch(() => undefined);
            await client.close();
          }
        });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    }, TIMEOUT_MS);
  });
}
