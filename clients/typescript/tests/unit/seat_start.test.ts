// The start of a thread seat that the core asks for before a body: it settles when the worker is ready, the next run takes
// that worker, and a worker that does not start names its cause and does not end the child.

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, test } from "node:test";

import { SEAT_PROTOCOL_VERSION, type SeatTarget } from "../../perennial/src/engine/seat_marker.ts";
import { createSeatRunner, type SeatRunner, type SeatWorkerHandle } from "../../perennial/src/engine/seat_pool.ts";

const TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/perennial/seat/program.ts" };

/** A seat worker that the test plays. */
class PlayedWorker extends EventEmitter {
  postMessage(): void {}

  terminate(): Promise<number> {
    return Promise.resolve(0);
  }

  unref(): void {}

  reportReady(): void {
    this.emit("message", { protocol: SEAT_PROTOCOL_VERSION, kind: "ready", seatIndex: 0 });
  }
}

interface Played {
  readonly workers: PlayedWorker[];
  readonly runner: SeatRunner;
  idleLosses: number;
}

function played(): Played {
  const workers: PlayedWorker[] = [];

  const state: Played = {
    workers,
    idleLosses: 0,
    runner: createSeatRunner(() => TARGET, {
      startWorker: () => {
        const worker = new PlayedWorker();

        workers.push(worker);

        return worker as unknown as SeatWorkerHandle;
      },
      endChild: (message) => {
        assert.fail(`the pool ended the child: ${message}`);
      },
      idleSeatLost: () => {
        state.idleLosses += 1;
      },
    }),
  };

  return state;
}

/** Whether `promise` is settled after the events of this turn. */
async function isSettled(promise: Promise<unknown>): Promise<boolean> {
  const open = Symbol("open");
  const first = await Promise.race([promise, new Promise((resolve) => setTimeout(resolve, 5, open))]);

  return first !== open;
}

describe("the start of a seat", () => {
  test("settles when the worker is ready", async () => {
    const pool = played();
    const start = pool.runner.start();

    assert.equal(pool.workers.length, 1);
    assert.equal(await isSettled(start), false);
    pool.workers[0]?.reportReady();
    assert.deepEqual(await start, {});
    pool.runner.close();
  });

  test("names the cause of a worker that ends before it is ready, and the child goes on", async () => {
    const pool = played();
    const start = pool.runner.start();

    pool.workers[0]?.emit("exit", 1);
    assert.match((await start).refused ?? "", /ended with exit code 1/u);
    assert.equal(pool.idleLosses, 0, "a worker that was not ready was never counted");
    pool.runner.close();
  });

  test("names the cause when no worker can start, and when the target cannot be named", async () => {
    const cannot = (): never => {
      throw new Error("no thread");
    };

    assert.match((await createSeatRunner(() => TARGET, { startWorker: cannot }).start()).refused ?? "", /no thread/u);
    assert.match((await createSeatRunner(cannot).start()).refused ?? "", /no thread/u);
  });

  test("a ready worker that is lost while it holds no run leaves the count of the core", async () => {
    const pool = played();
    const start = pool.runner.start();

    pool.workers[0]?.reportReady();
    await start;
    pool.workers[0]?.emit("exit", 0);
    assert.equal(pool.idleLosses, 1);
    pool.runner.close();
  });

  test("is refused when the pool ends, also for a start under way", async () => {
    const pool = played();
    const underWay = pool.runner.start();

    pool.runner.close();
    assert.match((await underWay).refused ?? "", /ended/u);
    assert.match((await pool.runner.start()).refused ?? "", /ended/u);
    assert.equal(pool.workers.length, 1, "the ended pool starts no worker");
  });
});
