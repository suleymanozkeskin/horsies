// The child model of a TypeScript worker: each execution class runs its bodies in children of the worker entry, and
// a timeout, a blocked event loop, a crash or a drain ends one child, never the worker (Rust
// `clients/rust/tests/worker/tests/child_model.rs`, Python `clients/python/tests/e2e/test_shared_async_tasks.py`,
// `test_task_timeout.py`, `test_child_recycling.py`).
//
// Where a JavaScript body ends otherwise than a Rust body, the test asserts the TypeScript rule:
// - A `SHARED_ASYNC` body that does not pass `runtime.signal` cannot be dropped. Its run keeps its seat, the child
//   takes no new run, and the worker kills the child once no run in it has time left: the stored `cancel_end` is
//   `KILLED_WITH_CHILD` (Rust: `DROPPED_AFTER_GRACE`), and a stuck run waits for its neighbour, as in Python.
// - A block of the event loop after an `await` names its run on Node (promise hooks). Bun has no method to name it,
//   so every run of the child takes the crash path (`WORKER_CRASHED`) and retries in its class.

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { describe } from "node:test";

import { type TaskAttempt, type TaskHandle, TaskId } from "#horsies";
import { loadAddon } from "#horsies";
import { TEST_DRAIN_TIMEOUT_MS } from "../src/instances.ts";
import * as basic from "../src/tasks/basic.ts";
import * as crash from "../src/tasks/crash.ts";
import * as fencing from "../src/tasks/fencing.ts";
import * as shared from "../src/tasks/shared.ts";
import { runtimeName } from "../src/tasks/waits.ts";
import { dataMembers, errorCode, failed, failedCode, infoOf, sentHandle, succeeded } from "../support/outcome.ts";
import { found, NOT_YET, pollFor } from "../support/poll.ts";
import { exitText, processAlive, type TestProcess } from "../support/process.ts";
import { neverDuring, pollUntil } from "../support/rows.ts";
import { e2eTest, type Suite } from "../support/suite.ts";

// The addon of these tests is the one that the entry of the lane loads (`entry/`).
void loadAddon();

/** The longest wait for the outcome of a task that a running worker runs. */
const RESULT_WAIT_MS = 30_000;

/** How long the neighbour of a stuck task runs. */
const NEIGHBOUR_MS = 8_000;

/** The longest wait for the outcome of a task that crashes in every attempt: the attempts, the retry waits, the new children. */
const CRASH_RETRY_WAIT_MS = 90_000;

/** How long a test watches for an attempt or a body start that must not come after the end of a task. */
const NO_MORE_ATTEMPTS_MS = 5_000;

/** How long a sibling of a crashing task runs: it is still running at the crash and ends after it. */
const SIBLING_MS = 4_000;

/** How long the resident tasks of a shared child wait: they are still waiting at the crash. */
const RESIDENT_WAIT_MS = 20_000;

/** The most time that the children of a killed worker have to end: the bound of "promptly". */
const PARENT_DEATH_BOUND_MS = 10_000;

/** The longest wait for the marker that holds the process id of a child. */
const PID_MARKER_WAIT_MS = 30_000;

/** The process id of the isolated child of a split profile. */
async function isolatedPid(suite: Suite): Promise<number> {
  return succeeded(await sentHandle("e2e_pid", suite.app.send(basic.pid, { sleepMs: 0 })), RESULT_WAIT_MS);
}

/** The parts of a `<pid>:<start ms>:<end ms>` stamp. */
function stampParts(stamp: string): { readonly pid: number; readonly start: number; readonly end: number } {
  const [pid, start, end, ...rest] = stamp.split(":");

  assert.ok(pid !== undefined && start !== undefined && end !== undefined && rest.length === 0, `a stamp is pid:start:end, not ${stamp}`);

  return { pid: Number(pid), start: Number(start), end: Number(end) };
}

/** The first attempt of the info of a task. */
async function firstAttempt<O, E extends string>(handle: TaskHandle<O, E>): Promise<TaskAttempt> {
  const attempt = (await infoOf(handle)).attempts.find((read) => read.attempt === 1);

  assert.ok(attempt !== undefined, `task ${handle.taskId} has no first attempt`);

  return attempt;
}

/** The number of body starts that the body marker of `token` holds. */
function bodyStarts(suite: Suite, token: string): number {
  const marker = suite.markers.read(crash.bodyMarkerName(token));

  return marker.kind === "absent" ? 0 : marker.text.split("\n").filter((line) => line !== "").length;
}

/** The process id and the start time, in ms since 1970, of the first body line of `token`. */
function firstBodyLine(suite: Suite, token: string): { readonly pid: number; readonly startMs: number } {
  const marker = suite.markers.read(crash.bodyMarkerName(token));

  assert.ok(marker.kind === "found", `the body marker of ${token} exists`);

  const [pid, startMs] = (marker.text.split("\n")[0] ?? "").split(" ");

  assert.ok(pid !== undefined && startMs !== undefined && Number.isInteger(Number(pid)) && Number.isInteger(Number(startMs)), `the body marker of ${token} holds pid and start: ${marker.text}`);

  return { pid: Number(pid), startMs: Number(startMs) };
}

/** The attempts that the row of `handle` holds, with their error codes. */
async function attemptCodes<O, E extends string>(handle: TaskHandle<O, E>): Promise<readonly string[]> {
  return (await infoOf(handle)).attempts.map((attempt) => (attempt.errorCode.kind === "recorded" ? attempt.errorCode.value : "NOT_RECORDED"));
}

/** Fail the test when, within `NO_MORE_ATTEMPTS_MS`, `handle` gets more than `attempts` attempts or `token` more body starts. */
async function noMoreThan<O, E extends string>(suite: Suite, handle: TaskHandle<O, E>, token: string, attempts: number): Promise<void> {
  await neverDuring(NO_MORE_ATTEMPTS_MS, `more than ${String(attempts)} attempts or body starts`, async () => {
    return bodyStarts(suite, token) > attempts || (await infoOf(handle)).attempts.length > attempts;
  });
}

/** The process id of the parent of process `pid`, from `ps`. */
function parentPidOf(pid: number): number {
  return Number(execFileSync("ps", ["-o", "ppid=", "-p", String(pid)], { encoding: "utf8" }).trim());
}

/** The process id that a task wrote to its marker `<token>-pid`. */
async function pidMarker(suite: Suite, token: string): Promise<number> {
  return pollFor(PID_MARKER_WAIT_MS, `the pid marker of ${token}`, async () => {
    const marker = suite.markers.read(`${token}-pid`);

    return marker.kind === "found" ? found(Number(marker.text)) : NOT_YET;
  });
}

/** Kill each process of `pids` that lives, so a failed test leaves none. */
function killLeft(pids: readonly number[]): void {
  for (const pid of pids) {
    if (processAlive(pid)) {
      process.kill(pid, "SIGKILL");
    }
  }
}

describe("the child model", () => {
  e2eTest("shared async runs run at once; a body past its deadline that ignores the signal leaves its neighbours finished", "default", async (suite) => {
    await suite.worker("split-isolated-1-shared-1x4");

    const isolated = await isolatedPid(suite);
    const hang = await sentHandle("e2e_shared_hang", suite.app.send(shared.sharedHang, {}));
    const sleepers = [];

    for (let index = 0; index < 3; index += 1) {
      sleepers.push(await sentHandle("e2e_shared_sleep", suite.app.send(shared.sharedSleep, { milliseconds: 1_500 })));
    }

    const stamps = [];

    for (const sleeper of sleepers) {
      stamps.push(stampParts(await succeeded(sleeper, RESULT_WAIT_MS)));
    }

    const error = await failed(hang, RESULT_WAIT_MS);
    const data = dataMembers(error);

    assert.equal(errorCode(error).code, "TASK_TIMEOUT");
    assert.equal(data["cancel_end"], "KILLED_WITH_CHILD");
    assert.equal(data["timeout_ms"], shared.STOP_TIMEOUT_MS);

    const pids = new Set(stamps.map((stamp) => stamp.pid));

    assert.equal(pids.size, 1, "the sleepers share one shared child");
    assert.ok(!pids.has(isolated), "not the isolated child");
    assert.ok(Math.max(...stamps.map((stamp) => stamp.start)) < Math.min(...stamps.map((stamp) => stamp.end)), "the sleepers ran at once");
  });

  e2eTest("a shared async body that passes the signal ends at the deadline: RETURNED_AFTER_SIGNAL, cause DEADLINE", "default", async (suite) => {
    await suite.worker("shared-only-1x4");

    const token = randomUUID();
    const handle = await sentHandle("e2e_shared_cooperative", suite.app.send(shared.sharedCooperative, { token }));
    const error = await failed(handle, RESULT_WAIT_MS);

    assert.equal(errorCode(error).code, "TASK_TIMEOUT");
    assert.equal(dataMembers(error)["cancel_end"], "RETURNED_AFTER_SIGNAL");
    assert.deepEqual(suite.markers.read(`${token}-cause`), { kind: "found", text: "DEADLINE\n" });

    const info = await infoOf(handle);

    assert.deepEqual([info.status, info.retryCount], ["FAILED", 0]);
  });

  e2eTest("a stuck shared async task waits for its neighbour, then retries in the isolated child", "default", async (suite) => {
    await suite.worker("split-isolated-1-shared-1x4");

    const isolated = await isolatedPid(suite);
    const token = randomUUID();
    const neighbour = await sentHandle("the neighbour", suite.app.send(shared.sharedSleep, { milliseconds: NEIGHBOUR_MS }));
    const stuck = await sentHandle("the stuck task", suite.app.send(shared.sharedStuckOnce, { token }));
    const neighbourPid = stampParts(await succeeded(neighbour, RESULT_WAIT_MS)).pid;
    const retryPid = await succeeded(stuck, RESULT_WAIT_MS);
    const info = await infoOf(stuck);
    const first = await firstAttempt(stuck);

    assert.deepEqual(suite.markers.read(`${token}-stuck`), { kind: "found", text: String(neighbourPid) });
    assert.equal(retryPid, isolated, "the retry ran in the isolated child");
    assert.deepEqual([info.status, info.retryCount], ["COMPLETED", 1]);
    assert.deepEqual([first.errorCode, first.willRetry], [{ kind: "recorded", value: "TASK_TIMEOUT" }, true]);

    // Alone, the stuck run would be killed about 2.4 s after its start; it ended only after its neighbour ended.
    const ranMs = first.finishedAt.epochMilliseconds - first.startedAt.epochMilliseconds;

    assert.ok(ranMs >= NEIGHBOUR_MS - 1_000, `the stuck attempt ended ${String(ranMs)} ms after its start`);
  });

  e2eTest("a block of the event loop before the first await kills the child, names the run, and the worker runs on", "default", async (suite) => {
    await suite.worker("split-isolated-1-shared-1x4");

    const isolated = await isolatedPid(suite);
    const neighbour = await sentHandle("the neighbour", suite.app.send(shared.sharedSleep, { milliseconds: 20_000 }));

    await suite.rows.waitForStatus(neighbour.taskId, "RUNNING", RESULT_WAIT_MS);

    const culprit = await sentHandle("the culprit", suite.app.send(shared.sharedBlocksOnce, { token: randomUUID() }));

    await suite.rows.waitForStatus(culprit.taskId, "RUNNING", RESULT_WAIT_MS);

    const sentAt = performance.now();
    const during = await sentHandle("a task during the block", suite.app.send(basic.simple, { x: 3 }));

    assert.equal(await succeeded(during, RESULT_WAIT_MS), 6);
    assert.ok(performance.now() - sentAt < shared.BLOCK_DURATION_MS / 2, "a task sent during the block waited for it");
    assert.equal(await succeeded(culprit, 60_000), isolated, "the culprit's retry ran in the isolated child");

    const info = await infoOf(culprit);

    assert.deepEqual([info.status, info.retryCount], ["COMPLETED", 1]);
    assert.deepEqual((await firstAttempt(culprit)).errorCode, { kind: "recorded", value: "TASK_BLOCKED_LOOP" });
    assert.equal(await failedCode(neighbour, RESULT_WAIT_MS), "NEIGHBOUR_BLOCKED_LOOP");
    assert.equal((await infoOf(neighbour)).retryCount, 0);
  });

  e2eTest("a block of the event loop after an await: Node names the run; Bun names none and every run takes the crash path", "default", async (suite) => {
    await suite.worker("split-isolated-1-shared-1x4");

    const isolated = await isolatedPid(suite);
    const neighbour = await sentHandle("the neighbour", suite.app.send(shared.sharedSleepRetried, { milliseconds: 20_000 }));

    await suite.rows.waitForStatus(neighbour.taskId, "RUNNING", RESULT_WAIT_MS);

    const culprit = await sentHandle("the culprit", suite.app.send(shared.sharedBlocksAfterAwait, { token: randomUUID() }));
    const retryPid = await succeeded(culprit, 60_000);
    const culpritFirst = (await firstAttempt(culprit)).errorCode;

    switch (runtimeName()) {
      case "node":
        assert.deepEqual(culpritFirst, { kind: "recorded", value: "TASK_BLOCKED_LOOP" });
        assert.equal(retryPid, isolated, "the culprit's retry ran in the isolated child");
        assert.equal(await failedCode(neighbour, RESULT_WAIT_MS), "NEIGHBOUR_BLOCKED_LOOP");

        return;
      case "bun":
        assert.deepEqual(culpritFirst, { kind: "recorded", value: "WORKER_CRASHED" });
        assert.notEqual(retryPid, isolated, "the culprit's retry ran in its class, in a new shared child");
        await succeeded(neighbour, 60_000);
        assert.deepEqual((await firstAttempt(neighbour)).errorCode, { kind: "recorded", value: "WORKER_CRASHED" });
    }
  });

  e2eTest("a stop while a task runs past the drain timeout ends the task with WORKER_CRASHED and the worker with 0", "default", async (suite) => {
    const worker = await suite.worker("isolated-1");
    const handle = await sentHandle("e2e_outlives_drain", suite.app.send(basic.outlivesDrain, { seconds: 60 }));

    await suite.rows.waitForStatus(handle.taskId, "RUNNING", RESULT_WAIT_MS);

    const stoppedAt = performance.now();
    const end = await worker.stop();
    const tookMs = performance.now() - stoppedAt;

    assert.deepEqual(end, { kind: "exitedAfterStop", exit: { kind: "exitedWithCode", code: 0 } }, worker.report());
    assert.ok(tookMs < TEST_DRAIN_TIMEOUT_MS + 20_000, `the exit came ${String(Math.round(tookMs))} ms after the stop`);
    await suite.rows.waitForStatus(handle.taskId, "FAILED", RESULT_WAIT_MS);
    assert.equal((await suite.rows.taskRow(handle.taskId)).errorCode, "WORKER_CRASHED");
  });

  for (const ending of [
    { name: "process.abort()", contract: basic.abort },
    { name: "process.exit(3)", contract: basic.exitsChild },
  ] as const) {
    e2eTest(`a body that ends its child with ${ending.name} ends that child only; the worker runs on`, "default", async (suite) => {
      const worker = await suite.worker("isolated-2");
      const healthy = await sentHandle("the healthy task", suite.app.send(basic.slow, { durationMs: 3_000 }));
      const sentAt = performance.now();
      const crashing = await sentHandle(ending.contract.name, suite.app.send(ending.contract, {}));

      assert.equal(await failedCode(crashing, RESULT_WAIT_MS), "WORKER_CRASHED");
      assert.ok(performance.now() - sentAt < 25_000, "the crash was recorded without the stale threshold");
      assert.equal(await succeeded(healthy, RESULT_WAIT_MS), "slept_3000");
      assert.equal(worker.exitState().kind, "running", `the worker ended with the child: ${exitText(worker.exitState())}`);
      assert.equal(await succeeded(await sentHandle("after the crash", suite.app.send(basic.simple, { x: 4 })), RESULT_WAIT_MS), 8);
    });
  }

  e2eTest("a crash in the middle of a body gives one attempt row and one body start: FAILED with WORKER_CRASHED", "default", async (suite) => {
    const worker = await suite.worker("isolated-1");
    const token = randomUUID();
    const handle = await sentHandle("e2e_crash_mid_body", suite.app.send(crash.crashMidBody, { token }));

    assert.equal(await failedCode(handle, RESULT_WAIT_MS), "WORKER_CRASHED");
    await noMoreThan(suite, handle, token, 1);

    const info = await infoOf(handle);

    assert.deepEqual([info.status, info.retryCount], ["FAILED", 0]);
    assert.deepEqual(await attemptCodes(handle), ["WORKER_CRASHED"]);
    assert.equal(bodyStarts(suite, token), 1, "the body started once");
    assert.equal(worker.exitState().kind, "running", `the worker ended with the child: ${exitText(worker.exitState())}`);
  });

  e2eTest("a task that crashes in every attempt, with a bounded retry on WORKER_CRASHED, runs max_retries + 1 attempts and ends FAILED with WORKER_CRASHED", "default", async (suite) => {
    const worker = await suite.worker("isolated-1");
    const token = randomUUID();
    const handle = await sentHandle("e2e_crash_every_time", suite.app.send(crash.crashEveryTime, { token }));
    const attempts = crash.CRASH_MAX_RETRIES + 1;

    assert.equal(await failedCode(handle, CRASH_RETRY_WAIT_MS), "WORKER_CRASHED");
    await noMoreThan(suite, handle, token, attempts);

    const info = await infoOf(handle);

    assert.deepEqual([info.status, info.retryCount], ["FAILED", crash.CRASH_MAX_RETRIES]);
    assert.deepEqual(info.attempts.map((attempt) => attempt.attempt).toSorted((left, right) => left - right), Array.from({ length: attempts }, (_unused, index) => index + 1));
    assert.deepEqual(await attemptCodes(handle), Array.from({ length: attempts }, () => "WORKER_CRASHED"));
    assert.equal(bodyStarts(suite, token), attempts, "each attempt started the body once");
    assert.equal(worker.exitState().kind, "running", `the worker ended with the child: ${exitText(worker.exitState())}`);
  });

  e2eTest("a crash of an isolated child leaves a sibling task in another child running to its result", "default", async (suite) => {
    const worker = await suite.worker("isolated-2");
    const sibling = await sentHandle("e2e_stamp", suite.app.send(basic.stamp, { durationMs: SIBLING_MS }));

    await suite.rows.waitForStatus(sibling.taskId, "RUNNING", RESULT_WAIT_MS);

    const token = randomUUID();
    const crashing = await sentHandle("e2e_crash_mid_body", suite.app.send(crash.crashMidBody, { token }));

    assert.equal(await failedCode(crashing, RESULT_WAIT_MS), "WORKER_CRASHED");

    const crashed = firstBodyLine(suite, token);
    const siblingStamp = stampParts(await succeeded(sibling, RESULT_WAIT_MS));

    assert.notEqual(siblingStamp.pid, crashed.pid, "the sibling ran in another child");
    assert.ok(siblingStamp.start < crashed.startMs && crashed.startMs < siblingStamp.end, "the sibling was running when the crashing body started");
    assert.deepEqual([(await infoOf(sibling)).status, (await infoOf(sibling)).retryCount, (await infoOf(sibling)).attempts.length], ["COMPLETED", 0, 1]);
    assert.equal(worker.exitState().kind, "running", `the worker ended with the child: ${exitText(worker.exitState())}`);
  });

  e2eTest("a crash of a shared async child fails every task in it with WORKER_CRASHED; an isolated task runs on, and a new shared child serves", "default", async (suite) => {
    const worker = await suite.worker("split-isolated-1-shared-1x4");
    const isolatedSibling = await sentHandle("e2e_slow", suite.app.send(basic.slow, { durationMs: SIBLING_MS }));
    const residents = [];

    for (let index = 0; index < 2; index += 1) {
      residents.push(await sentHandle("e2e_shared_sleep", suite.app.send(shared.sharedSleep, { milliseconds: RESIDENT_WAIT_MS })));
    }

    for (const resident of [isolatedSibling, ...residents]) {
      await suite.rows.waitForStatus(resident.taskId, "RUNNING", RESULT_WAIT_MS);
    }

    const token = randomUUID();
    const crashing = await sentHandle("e2e_shared_crash", suite.app.send(crash.sharedCrash, { token }));

    for (const handle of [crashing, ...residents]) {
      assert.equal(await failedCode(handle, RESULT_WAIT_MS), "WORKER_CRASHED");
      assert.deepEqual([(await infoOf(handle)).status, (await infoOf(handle)).retryCount, (await infoOf(handle)).attempts.length], ["FAILED", 0, 1]);
    }

    assert.equal(await succeeded(isolatedSibling, RESULT_WAIT_MS), `slept_${String(SIBLING_MS)}`);

    const next = stampParts(await succeeded(await sentHandle("e2e_shared_sleep", suite.app.send(shared.sharedSleep, { milliseconds: 100 })), RESULT_WAIT_MS));

    assert.notEqual(next.pid, firstBodyLine(suite, token).pid, "a new shared child served the next task");
    assert.equal(worker.exitState().kind, "running", `the worker ended with the child: ${exitText(worker.exitState())}`);
  });

  e2eTest("the children of a worker that dies stop within the bound", "default", async (suite) => {
    const worker = await suite.worker("isolated-2");
    const tokens = [randomUUID(), randomUUID()];
    const children: number[] = [];

    try {
      for (const token of tokens) {
        await sentHandle("e2e_pid_then_wait", suite.app.send(crash.pidThenWait, { token }));
        children.push(await pidMarker(suite, token));
      }

      assert.equal(new Set(children).size, tokens.length, "each task runs in a child of its own");

      for (const child of children) {
        assert.equal(parentPidOf(child), worker.pid, `process ${String(child)} is a child of the worker`);
      }

      await killParentAlone(worker);
      await pollUntil(PARENT_DEATH_BOUND_MS, `every child of the killed worker (${children.join(", ")}) has ended`, async () => children.every((child) => !processAlive(child)));
    } finally {
      killLeft(children);
    }
  });

  e2eTest("an isolated child is replaced after its task limit: six tasks run in at least three children", "default", async (suite) => {
    await suite.worker("recycle-after-2-tasks");

    const pids = new Set<number>();

    for (let index = 0; index < 6; index += 1) {
      pids.add(await succeeded(await sentHandle("e2e_pid", suite.app.send(basic.pid, { sleepMs: 0 })), RESULT_WAIT_MS));
    }

    assert.ok(pids.size >= 3, `six tasks ran in ${String(pids.size)} children`);
  });

  e2eTest("two runs on one shared async child each read the token of their own task", "default", async (suite) => {
    await suite.worker("shared-only-1x4");

    const first = await sentHandle("e2e_fence_shared_async", suite.app.send(fencing.fenceSharedAsync, {}));
    const second = await sentHandle("e2e_fence_shared_async", suite.app.send(fencing.fenceSharedAsync, {}));

    for (const handle of [first, second]) {
      assert.deepEqual(await succeeded(handle, RESULT_WAIT_MS), { taskId: handle.taskId, value: 1 });
    }
  });

  e2eTest("a shared async body sends a task that a worker runs", "default", async (suite) => {
    await suite.worker("split-isolated-1-shared-1x4");

    for (const x of [5, 6]) {
      const sentId = await succeeded(await sentHandle("e2e_shared_sends", suite.app.send(shared.sharedSends, { x })), RESULT_WAIT_MS);

      assert.equal(await succeeded(suite.app.taskHandle(basic.simple, sentIdOf(sentId)), RESULT_WAIT_MS), x * 2);
    }
  });
});

/** Kill the worker process alone with `SIGKILL`, not its group: its children are left to end by themselves. */
async function killParentAlone(worker: TestProcess): Promise<void> {
  worker.signal("SIGKILL");
  await worker.waitExit(PARENT_DEATH_BOUND_MS);
}

/** The task id that a body gave. Fails the test for a text that is not an id. */
function sentIdOf(text: string): TaskId {
  const parsed = TaskId.parse(text);

  assert.ok(parsed.ok, `the body gave the id ${text}`);

  return parsed.value;
}
