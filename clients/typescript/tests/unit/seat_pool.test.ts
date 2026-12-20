// The seat pool of a child, with seat workers that the test plays itself: a seat worker that cannot serve its run ends
// the child instead of answering as a body that threw; a call of an ended job never reaches the next job; the end of
// the host ends the runs and the stop polls; the seat target is read when the first worker starts.

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, test } from "node:test";

import type { NativeTaskInvocation } from "../../horsies/src/v9/bridge.ts";
import { createSeatRunner, type SeatWorkerHandle, type SeatWorkerStarter } from "../../horsies/src/v9/seat_pool.ts";
import { SEAT_PROTOCOL_VERSION, type SeatTarget } from "../../horsies/src/v9/seat_marker.ts";

const TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/horsies/seat/program.ts" };

/** A seat worker that the test plays: it records what the pool posts, and the test emits what a worker would send. */
class PlayedWorker extends EventEmitter {
  readonly posted: Record<string, unknown>[] = [];
  terminated = false;

  postMessage(message: Record<string, unknown>): void {
    this.posted.push(message);
  }

  terminate(): Promise<number> {
    this.terminated = true;

    return Promise.resolve(0);
  }

  unref(): void {}

  asHandle(): SeatWorkerHandle {
    return this as unknown as SeatWorkerHandle;
  }

  say(message: Record<string, unknown>): void {
    this.emit("message", { protocol: SEAT_PROTOCOL_VERSION, ...message });
  }
}

interface CountedRun {
  readonly inv: NativeTaskInvocation;
  readonly stopPolls: () => number;
  readonly wireCalls: () => number;
}

function countedRun(taskName: string): CountedRun {
  let stopPolls = 0;
  let wireCalls = 0;

  const inv = {
    taskName,
    input: new Uint8Array(),
    attempt: {
      metadata: () => ({ kind: "value", value: {} }),
      stopRequest: () => {
        stopPolls += 1;

        return { kind: "value", value: null };
      },
      runWire: () => {
        wireCalls += 1;

        return Promise.resolve({ kind: "value", value: {} });
      },
    },
  } as unknown as NativeTaskInvocation;

  return { inv, stopPolls: () => stopPolls, wireCalls: () => wireCalls };
}

function playedPool(): { readonly workers: PlayedWorker[]; readonly start: SeatWorkerStarter } {
  const workers: PlayedWorker[] = [];

  return {
    workers,
    start: () => {
      const worker = new PlayedWorker();

      workers.push(worker);

      return worker.asHandle();
    },
  };
}

const tick = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

describe("the seat runner", () => {
  test("reads no target before the first run", () => {
    let reads = 0;
    const played = playedPool();

    const runner = createSeatRunner(
      () => {
        reads += 1;

        return TARGET;
      },
      { startWorker: played.start },
    );

    runner.close();
    assert.equal(reads, 0);
    assert.equal(played.workers.length, 0);
  });

  test("ends the child, and not the body, when the target cannot be named", async () => {
    const ended: string[] = [];
    const played = playedPool();

    const runner = createSeatRunner(
      () => {
        throw new Error("the child has no script argument");
      },
      { endChild: (message) => ended.push(message), startWorker: played.start },
    );

    const answer = await runner.run(countedRun("work").inv);

    assert.equal(ended.length, 1, JSON.stringify(ended));
    assert.match(ended[0] ?? "", /did not start: Error: the child has no script argument/u);
    assert.equal(answer.kind, "UNHANDLED");
  });

  test("ends the child before it answers when a worker ends while it holds a run", async () => {
    const order: string[] = [];
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { endChild: (message) => order.push(`end: ${message}`), startWorker: played.start });
    const answering = runner.run(countedRun("work").inv).then((answer) => order.push(`answer: ${answer.kind}`));
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.emit("exit", 9);
    await answering;

    assert.deepEqual(order, ["end: the seat worker ended with exit code 9", "answer: UNHANDLED"]);
    assert.equal(worker.terminated, true);
  });

  test("ends the child when a worker fails before it is ready", async () => {
    const ended: string[] = [];
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { endChild: (message) => ended.push(message), startWorker: played.start });
    const answering = runner.run(countedRun("work").inv);

    played.workers[0]?.emit("error", new Error("the program threw"));

    assert.equal((await answering).kind, "UNHANDLED");
    assert.deepEqual(ended, ["the seat worker failed: Error: the program threw"]);
  });

  test("lets an idle worker end without ending the child", async () => {
    const ended: string[] = [];
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { endChild: (message) => ended.push(message), startWorker: played.start });
    const answering = runner.run(countedRun("work").inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
    assert.equal((await answering).kind, "OK");
    worker.emit("exit", 1);
    assert.deepEqual(ended, []);

    // The next run starts a new worker.
    void runner.run(countedRun("work").inv);
    assert.equal(played.workers.length, 2);
    runner.close();
  });

  test("refuses a wire call of an ended job and never gives it to the next job", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const first = countedRun("first");
    const second = countedRun("second");
    const firstAnswer = runner.run(first.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    worker.say({ kind: "result", jobId: 1, answer: { kind: "OK" } });
    await firstAnswer;

    const secondAnswer = runner.run(second.inv);

    assert.equal(played.workers.length, 1, "the worker is reused");

    // The first body calls the core after its job ended.
    worker.say({ kind: "wire", jobId: 1, id: 7, meta: new Uint8Array([1]), values: new Uint8Array([2]) });
    await tick(20);

    assert.equal(second.wireCalls(), 0, "a call of the first job reached the second job");
    assert.equal(first.wireCalls(), 0);
    assert.deepEqual(
      worker.posted.filter((message) => message["kind"] === "wireError").map((message) => [message["jobId"], message["id"]]),
      [[1, 7]],
    );

    // A call of the current job is served and answered with its job id.
    worker.say({ kind: "wire", jobId: 2, id: 8, meta: new Uint8Array([1]), values: new Uint8Array([2]) });
    await tick(20);
    assert.equal(second.wireCalls(), 1);
    assert.deepEqual(
      worker.posted.filter((message) => message["kind"] === "wireReply").map((message) => [message["jobId"], message["id"]]),
      [[2, 8]],
    );

    worker.say({ kind: "result", jobId: 2, answer: { kind: "OK" } });
    assert.equal((await secondAnswer).kind, "OK");
    runner.close();
  });

  test("ends its runs and stops polling the stop request when the host ends", async () => {
    const played = playedPool();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start });
    const run = countedRun("work");
    const answering = runner.run(run.inv);
    const worker = played.workers[0];

    assert.ok(worker !== undefined);
    worker.say({ kind: "ready", seatIndex: 0 });
    await tick(30);
    assert.ok(run.stopPolls() > 1, "the stop request is polled while the body runs");

    runner.close();

    const pollsAtClose = run.stopPolls();

    assert.equal((await answering).kind, "UNHANDLED");
    assert.equal(worker.terminated, true);
    await tick(40);
    assert.equal(run.stopPolls(), pollsAtClose, "the stop poll ran after the host ended");
    assert.equal((await runner.run(countedRun("later").inv)).kind, "UNHANDLED");
    assert.equal(played.workers.length, 1);
  });
});
