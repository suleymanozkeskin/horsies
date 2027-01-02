// JavaScript cannot stop a running function. A shared async body that goes on after its timeout and its `cancelGrace`
// stays work of its run: the next attempt starts only after that body settled, or after its child process ended. A body
// that goes on after a cancel stays work of its run too: the run ends cancelled only then. A body that waited for a busy
// event loop never starts after its attempt ended. A quiet neighbour keeps the child process of the body alive meanwhile.
// Real worker process, real Postgres, on Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Duration, Perennial, type TaskRunRef } from "../../perennial/src/index.ts";
import { endedWithin, spawnWorker, untilLive, WAIT_BOUND_MS } from "../support/cli_worker.ts";
import { stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";
import { DEFINITIONS, HOLDS_THE_LOOP, IGNORES_ITS_CANCEL, NEIGHBOUR, NEVER_STOPS, RUNS_INLINE, STARTS_LATE, STOPS_LATE } from "../support/timed_out_bodies.ts";

const TIMEOUT_MS = 120_000;
const RUNTIMES = { bun: process.execPath, node: execFileSync("which", ["node"], { encoding: "utf8" }).trim() } as const;
const WORKER_SCRIPT = path.resolve(import.meta.dirname, "timed_out_bodies_worker.ts");
const MAX_WAIT = { maxWait: Duration.seconds(60) } as const;

/** Past the time in which a body that still works, or a timer, would write its next line. */
const NEXT_LINE_MS = 500;

/** The program under test: its app, its file, and the worker. */
interface Served {
  readonly app: Perennial;
  readonly file: string;
  readonly stderr: () => string;
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

function linesOf(file: string): readonly string[] {
  return existsSync(file) ? readFileSync(file, "utf8").split("\n").filter((line) => line.length > 0) : [];
}

async function untilLine({ file, stderr }: Served, line: string, betweenLooks: () => Promise<void> = () => sleep(50)): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  while (!linesOf(file).includes(line)) {
    assert.ok(Date.now() < deadline, `no line ${line}; the lines are ${JSON.stringify(linesOf(file).slice(-5))}; stderr=${stderr().slice(-1_500)}`);
    await betweenLooks();
  }
}

/** The lines that came after the line `line`, which must be there. */
function linesAfter(file: string, line: string): readonly string[] {
  const lines = linesOf(file);

  assert.ok(lines.includes(line), `no line ${line} in ${JSON.stringify(lines.slice(-5))}`);

  return lines.slice(lines.indexOf(line) + 1);
}

/** The texts of the attempts of `run`, in attempt order. */
async function attemptTexts(app: Perennial, run: TaskRunRef<string, number, never>): Promise<readonly string[]> {
  const attempts = await app.attempts(run);

  assert.ok(attempts.kind === "FOUND", JSON.stringify(attempts));

  return attempts.value.map((attempt) => attempt.text);
}

/** Waits until the worker started the attempt of `run`. */
async function untilRunning({ app, stderr }: Served, run: TaskRunRef<string, null, never>): Promise<void> {
  const deadline = Date.now() + WAIT_BOUND_MS;

  for (;;) {
    const found = await app.state(run);

    assert.ok(found.kind === "FOUND", JSON.stringify(found));

    const state = stateCodeText(found.value.state);

    if (state === "RUNNING") {
      return;
    }

    assert.ok(Date.now() < deadline, `the run is ${state}; stderr=${stderr().slice(-1_500)}`);
    await sleep(20);
  }
}

/** Starts the quiet neighbour, and gives the wait for its end. */
async function withNeighbour(served: Served, milliseconds: number): Promise<() => Promise<string>> {
  const { app, file } = served;
  const sent = await app.send(NEIGHBOUR, { file, milliseconds });

  assert.ok(sent.kind === "SENT", JSON.stringify(sent));
  await untilLine(served, "the neighbour starts");

  return async () => {
    const end = await app.wait(sent.run, MAX_WAIT);

    return end.kind === "COMPLETED" ? end.kind : JSON.stringify(end);
  };
}

async function served(runtime: string, runtimePath: string, body: (program: Served) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-timed-out-"));

  try {
    await withTempDatabase(`timed_out_${runtime}`, async (databaseUrl) => {
      const worker = spawnWorker([WORKER_SCRIPT], databaseUrl, {}, runtimePath);
      const created = Perennial.create(DEFINITIONS, { database: { url: databaseUrl } });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        await untilLive(created.value, worker.stderr);
        await body({ app: created.value, file: path.join(directory, "lines"), stderr: worker.stderr });
      } finally {
        worker.child.kill("SIGKILL");
        await endedWithin(worker.ended);
        await created.value.close();
      }
    });
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("a shared async body", () => {
  for (const [runtime, runtimePath] of Object.entries(RUNTIMES)) {
    test(`that goes on after its timeout is stuck, and its retry starts after its child process ended [${runtime}]`, async () => {
      await served(runtime, runtimePath, async (program) => {
        const { app, file } = program;
        const neighbourEnd = await withNeighbour(program, 9_000);
        const sent = await app.send(NEVER_STOPS, file);

        assert.ok(sent.kind === "SENT", JSON.stringify(sent));

        const end = await app.wait(sent.run, MAX_WAIT);

        assert.equal(await neighbourEnd(), "COMPLETED");
        await sleep(NEXT_LINE_MS);
        assert.deepEqual(linesAfter(file, "attempt 2 starts"), []);
        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), 2);
        assert.deepEqual(await attemptTexts(app, sent.run), ["ENDED BY_ENGINE TASK_STUCK", "ENDED COMPLETED"]);
      });
    }, TIMEOUT_MS);

    test(`that settles after its timeout and its grace ends as a timeout, and no timer of it runs beside the retry [${runtime}]`, async () => {
      await served(runtime, runtimePath, async (program) => {
        const { app, file } = program;
        // The body settles after 5 s, and the timer that it leaves is due 3 s later.
        const neighbourEnd = await withNeighbour(program, 12_000);
        const sent = await app.send(STOPS_LATE, file);

        assert.ok(sent.kind === "SENT", JSON.stringify(sent));

        const end = await app.wait(sent.run, MAX_WAIT);

        assert.equal(await neighbourEnd(), "COMPLETED");
        await sleep(NEXT_LINE_MS);
        assert.deepEqual(linesAfter(file, "attempt 2 starts"), []);
        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), 2);
        assert.deepEqual(await attemptTexts(app, sent.run), ["ENDED BY_ENGINE TASK_TIMEOUT", "ENDED COMPLETED"]);
      });
    }, TIMEOUT_MS);

    test(`that goes on after a cancel ends cancelled when its child process ended, after its neighbour [${runtime}]`, async () => {
      await served(runtime, runtimePath, async (program) => {
        const { app, file } = program;
        const neighbourEnd = await withNeighbour(program, 9_000);
        const sent = await app.send(IGNORES_ITS_CANCEL, file);

        assert.ok(sent.kind === "SENT", JSON.stringify(sent));
        await untilLine(program, "attempt 1 starts");

        const cancelled = await app.cancel(sent.run, { scope: "STOP_IF_RUNNING", reason: "the test stops it" });

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));

        const end = await app.wait(sent.run, MAX_WAIT);
        const linesAtItsEnd = linesOf(file).length;

        assert.equal(end.kind === "NOT_COMPLETED" ? end.reason.kind : JSON.stringify(end), "CANCELLED");
        assert.equal(await neighbourEnd(), "COMPLETED");
        await sleep(NEXT_LINE_MS);
        assert.equal(linesOf(file).length, linesAtItsEnd, "the body went on after the end of its run");
      });
    }, TIMEOUT_MS);

    test(`that waits for a busy event loop never starts after its attempt ended [${runtime}]`, async () => {
      await served(runtime, runtimePath, async (program) => {
        const { app, file } = program;
        const holder = await app.send(HOLDS_THE_LOOP, file);

        assert.ok(holder.kind === "SENT", JSON.stringify(holder));
        await untilLine(program, "the loop is held");

        const late = await app.send(STARTS_LATE, file);

        assert.ok(late.kind === "SENT", JSON.stringify(late));
        await untilRunning(program, late.run);

        const cancelled = await app.cancel(late.run, { scope: "STOP_IF_RUNNING", reason: "its body waits for the loop" });

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));

        const lateEnd = await app.wait(late.run, MAX_WAIT);
        const holderEnd = await app.wait(holder.run, MAX_WAIT);

        await sleep(NEXT_LINE_MS);
        assert.equal(lateEnd.kind === "NOT_COMPLETED" ? lateEnd.reason.kind : lateEnd.kind, "CANCELLED");
        assert.equal(holderEnd.kind, "COMPLETED", JSON.stringify(holderEnd));
        assert.deepEqual(linesOf(file), ["the loop is held"]);
      });
    }, TIMEOUT_MS);

    // The wake-up writes the end of the attempt when its body ended, so the retry starts after that.
    test(`that goes on after its timeout as an inline step does not work any more when its retry starts [${runtime}]`, async () => {
      await served(runtime, runtimePath, async (program) => {
        const { app, file } = program;
        const started = await app.start(RUNS_INLINE, file);

        assert.ok(started.kind === "STARTED", JSON.stringify(started));

        // The first attempt works for 6 s, and its retry is due after 3 s. An idle worker claims a due retry at its next
        // poll, up to 5 s later: the first attempt can be over by then. Each send wakes the claim loop, as on a busy worker.
        await untilLine(program, "attempt 2 starts", async () => {
          const sent = await app.send(NEIGHBOUR, { file: `${file}-neighbour`, milliseconds: 1 });

          assert.ok(sent.kind === "SENT", JSON.stringify(sent));
          await sleep(250);
        });

        const end = await app.wait(started.run, MAX_WAIT);

        await sleep(NEXT_LINE_MS);
        assert.equal(end.kind === "COMPLETED" ? end.value : JSON.stringify(end), 2);
        assert.deepEqual(linesAfter(file, "attempt 2 starts"), []);
      });
    }, TIMEOUT_MS);
  }
});
