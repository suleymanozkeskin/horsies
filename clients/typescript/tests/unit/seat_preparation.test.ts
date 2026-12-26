// The seat pool of a child makes its seat workers before the child reports ready, so the start of a worker takes no time from
// the timeout of a run. A worker that does not start holds nothing: the first run that needs it starts it again.

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, test } from "node:test";

import { SEAT_PROTOCOL_VERSION, type SeatTarget } from "../../horsies/src/engine/seat_marker.ts";
import { createSeatRunner, type SeatWorkerHandle } from "../../horsies/src/engine/seat_pool.ts";

const TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/horsies/seat/program.ts" };

/** A seat worker that the test plays. */
class StartingWorker extends EventEmitter {
  postMessage(): void {}

  terminate(): Promise<number> {
    return Promise.resolve(0);
  }

  unref(): void {}

  reportReady(): void {
    this.emit("message", { protocol: SEAT_PROTOCOL_VERSION, kind: "ready", seatIndex: 0 });
  }
}

function startedWorkers(): { readonly workers: StartingWorker[]; readonly start: () => SeatWorkerHandle } {
  const workers: StartingWorker[] = [];

  return {
    workers,
    start: () => {
      const worker = new StartingWorker();

      workers.push(worker);

      return worker as unknown as SeatWorkerHandle;
    },
  };
}

/** Whether `promise` is settled after the events of this turn. */
async function isSettled(promise: Promise<void>): Promise<boolean> {
  const open = Symbol("open");
  const first = await Promise.race([promise, new Promise((resolve) => setTimeout(resolve, 5, open))]);

  return first !== open;
}

const neverEndsTheChild = (message: string): void => {
  assert.fail(`the pool ended the child: ${message}`);
};

describe("the preparation of the seats", () => {
  test("starts one worker for each seat and waits until every one is ready", async () => {
    const played = startedWorkers();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start, endChild: neverEndsTheChild });
    const prepared = runner.prepare(2);

    assert.equal(played.workers.length, 2);
    played.workers[0]?.reportReady();
    assert.equal(await isSettled(prepared), false);
    played.workers[1]?.reportReady();
    await prepared;
    await runner.prepare(2);
    assert.equal(played.workers.length, 2, "a second preparation starts no worker");
    runner.close();
  });

  test("does not wait for a worker that is lost, and does not end the child", async () => {
    const played = startedWorkers();
    const runner = createSeatRunner(() => TARGET, { startWorker: played.start, endChild: neverEndsTheChild });
    const prepared = runner.prepare(1);

    played.workers[0]?.emit("exit", 1);
    await prepared;
    runner.close();
  });

  test("ends when no worker can start, or the target cannot be named", async () => {
    const cannotStart = (): never => {
      throw new Error("no thread");
    };

    await createSeatRunner(() => TARGET, { startWorker: cannotStart, endChild: neverEndsTheChild }).prepare(2);
    await createSeatRunner(cannotStart, { startWorker: startedWorkers().start, endChild: neverEndsTheChild }).prepare(2);
  });
});
