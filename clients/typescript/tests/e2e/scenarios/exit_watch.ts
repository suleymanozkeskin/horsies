// The exit times of processes, on the database clock.
//
// A scenario compares the exit of a child process with the times that the engine and the ledger write. Both sides must
// come from one clock, so the watch reads the clock of the database before and after each look at the processes.

import assert from "node:assert/strict";

import { Client } from "pg";

import { runningOf, sleepMs } from "./harness.ts";
import { microsText, type Micros } from "./time.ts";

export const EXIT_POLL_MS = 10;
/** Time between two looks at the watched processes. A shorter time narrows the interval that holds an exit; the order
 * that a scenario asserts holds for any value. */

/** A watched process ran after `ranAfter`. When it ended, it was gone at `goneBy`. */
export type WatchedProcess =
  | { readonly kind: "STILL_RUNS"; readonly ranAfter: Micros }
  | { readonly kind: "EXITED"; readonly ranAfter: Micros; readonly goneBy: Micros };

/** Watches processes that run when the watch starts, until `stop`. */
export class ExitWatch {
  private readonly client: Client;
  private readonly seen = new Map<number, WatchedProcess>();
  private stopped = false;
  private looks: Promise<void> = Promise.resolve();

  private constructor(client: Client) {
    this.client = client;
  }

  static async start(url: string, pids: Iterable<number>): Promise<ExitWatch> {
    const watched = [...new Set(pids)].sort((left, right) => left - right);

    assert.ok(watched.length > 0, "no process to watch");
    const client = new Client({ connectionString: url });

    await client.connect();
    const watch = new ExitWatch(client);
    const now = await watch.clock();

    assert.deepEqual(runningOf(watched), watched, "a process ended before the watch began");

    for (const pid of watched) {
      watch.seen.set(pid, { kind: "STILL_RUNS", ranAfter: now });
    }

    watch.looks = watch.lookUntilStopped();

    return watch;
  }

  /** End the watch with one last look. A look that failed fails here. */
  async stop(): Promise<void> {
    this.stopped = true;

    try {
      await this.looks;
      await this.look();
    } finally {
      await this.client.end();
    }
  }

  /** The watched processes that run now. */
  stillRunning(): number[] {
    return runningOf(this.seen.keys());
  }

  /** A time at which every watched process was gone. Read it after `stop`. */
  allGoneBy(): Micros {
    const goneBy: Micros[] = [];

    for (const [pid, watched] of this.seen) {
      if (watched.kind === "STILL_RUNS") {
        throw new Error(`process ${String(pid)} still ran at ${microsText(watched.ranAfter)}`);
      }

      goneBy.push(watched.goneBy);
    }

    return Math.max(...goneBy);
  }

  /** The latest time after which a watched process was seen running. */
  lastRanAfter(): Micros {
    return Math.max(...[...this.seen.values()].map((watched) => watched.ranAfter));
  }

  private async lookUntilStopped(): Promise<void> {
    while (!this.stopped && [...this.seen.values()].some((watched) => watched.kind === "STILL_RUNS")) {
      await this.look();
      await sleepMs(EXIT_POLL_MS);
    }
  }

  /** One look at each process that still ran at the look before. */
  private async look(): Promise<void> {
    const before = await this.clock();
    const watched = [...this.seen].filter(([, state]) => state.kind === "STILL_RUNS");
    const running = new Set(runningOf(watched.map(([pid]) => pid)));
    const after = await this.clock();

    for (const [pid, state] of watched) {
      this.seen.set(
        pid,
        running.has(pid)
          ? { kind: "STILL_RUNS", ranAfter: before }
          : { kind: "EXITED", ranAfter: state.ranAfter, goneBy: after },
      );
    }
  }

  private async clock(): Promise<Micros> {
    const read = await this.client.query<{ readonly micros: string }>(
      "SELECT ((extract(epoch FROM clock_timestamp()) * 1000000)::bigint)::text AS micros",
    );

    const micros = Number(read.rows[0]?.micros);

    assert.ok(Number.isSafeInteger(micros), `the database clock gave ${JSON.stringify(read.rows)}`);

    return micros;
  }
}
