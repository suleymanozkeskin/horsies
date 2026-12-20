// The seat workers of a `SHARED_THREAD` child: the main thread of the child starts a worker thread for each blocking
// task body that the core runs on a thread seat, relays the attempt's wire calls to the worker, writes the stop
// request into the worker's shared cell, and reuses a worker after its body returns. An idle worker that ends is
// replaced by the next run. A worker that ends while it holds a run ends the whole child process, so that the core
// ends the attempts of the child as lost: the seat is a part of the child, and the body is not blamed for its loss.
//
// A reused worker keeps its isolate, so a body part that the body did not await can run after its job ended. Each wire
// call carries the id of its job: the main thread refuses a call of a job that is not the current job of the worker,
// and the worker refuses a call of a job that ended, so a call of an ended body never reaches the next job.
//
// The entry of each seat worker is the internal `seat_thread_entry`: it loads the same user module and app or the
// same user program script that the child loaded, given in `workerData` by the child that loaded them. Its
// `app.serve()` sees the seat marker of `workerData` and serves the seat protocol.

import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import type { NativeEnvelope } from "../native/call/envelope.ts";
import type {
  NativeAttemptMeta,
  NativeStopRequested,
  NativeTaskAnswer,
  NativeTaskInvocation,
  NativeWireReply,
} from "./bridge.ts";
import {
  SEAT_ARGV_KEY,
  SEAT_MARKER_KEY,
  SEAT_PROTOCOL_VERSION,
  SEAT_TARGET_KEY,
  type SeatMarker,
  type SeatTarget,
} from "./seat_marker.ts";
import { bunPreloads } from "./seat_preloads.ts";
import { HorsiesDefect } from "./results.ts";
import {
  clearSeatStopCell,
  type MainToSeat,
  newSeatStopCell,
  parseSeatToMain,
  type SeatStopCell,
  type SeatToMain,
  seatFailureText,
  writeSeatStopDefect,
  writeSeatStopRequested,
} from "./seat_protocol.ts";

/** How often the main thread writes the attempt's stop request into a busy worker's shared cell. Engine tuning: the
 * cause and the time are the core's, so correctness does not depend on this interval. */
const STOP_POLL_INTERVAL_MS = 5;

/** The exit code of a child that ends because a seat worker was lost with a run. Engine tuning: the parent of the child
 * reads any exit of a child that holds runs as the loss of those runs, so correctness does not depend on the value;
 * the value shows in the exit facts of the loss. */
const SEAT_LOSS_EXIT_CODE = 3;

/** The answer of a body that did not run or whose worker ended before its result: a task that ended unhandled. */
function unhandledAnswer(message: string): NativeTaskAnswer {
  return { kind: "UNHANDLED", message };
}

/** Writes a defect text to the stop cell. When the text is longer than the cell, the cell gets the defect that
 * refuses it, so the seat reads which defect limits the text. */
function reportStopDefect(cell: SeatStopCell, message: string): void {
  try {
    writeSeatStopDefect(cell, message);
  } catch (cause) {
    if (!(cause instanceof HorsiesDefect)) {
      throw new HorsiesDefect(
        "reportStopDefect",
        `writing a defect text to the seat stop cell failed with a value that is no HorsiesDefect: ${String(cause)}`,
      );
    }

    writeSeatStopDefect(cell, cause.message);
  }
}

/** Writes the stop request to the cell. When the cause is longer than the cell, the cell gets the defect that refuses
 * it, so the seat reads a defect instead of no stop request. */
function reportStopRequested(cell: SeatStopCell, cause: string, requestedAtUs: bigint): void {
  try {
    writeSeatStopRequested(cell, cause, requestedAtUs);
  } catch (error) {
    if (!(error instanceof HorsiesDefect)) {
      throw new HorsiesDefect(
        "reportStopRequested",
        `writing a stop request to the seat stop cell failed with a value that is no HorsiesDefect: ${String(error)}`,
      );
    }

    writeSeatStopDefect(cell, error.message);
  }
}

interface ActiveJob {
  readonly id: number;
  readonly inv: NativeTaskInvocation;
  readonly resolve: (answer: NativeTaskAnswer) => void;
  timer: ReturnType<typeof setInterval> | undefined;
  finished: boolean;
}

/** The part of a worker thread that the pool uses. */
export type SeatWorkerHandle = Pick<Worker, "on" | "postMessage" | "terminate" | "unref">;

interface SeatSlot {
  readonly worker: SeatWorkerHandle;
  readonly stopCell: SeatStopCell;
  state: "booting" | "ready" | "dead";
  current: ActiveJob | undefined;
}

/** What a seat worker thread starts with. */
export interface SeatWorkerInit {
  readonly workerData: {
    readonly [SEAT_MARKER_KEY]: SeatMarker;
    readonly [SEAT_TARGET_KEY]: SeatTarget;
    readonly [SEAT_ARGV_KEY]: readonly string[];
  };
  readonly preload?: readonly string[];
}

/** The entry script of a seat worker thread in this source tree or in the compiled package. */
const SEAT_WORKER_ENTRY = fileURLToPath(
  new URL(
    `./seat_thread_entry${fileURLToPath(import.meta.url).endsWith(".ts") ? ".ts" : ".js"}`,
    import.meta.url,
  ),
);

/** The pool of seat workers of the child. One run is active on a worker at a time. */
class SeatPool {
  readonly #idle: SeatSlot[] = [];
  readonly #slots = new Set<SeatSlot>();
  readonly #targetOf: () => SeatTarget;
  readonly #endChild: (message: string) => void;
  readonly #startWorker: SeatWorkerStarter;
  #closed = false;
  #nextSeatIndex = 0;
  #nextJobId = 1;

  constructor(targetOf: () => SeatTarget, endChild: (message: string) => void, startWorker: SeatWorkerStarter) {
    this.#targetOf = targetOf;
    this.#endChild = endChild;
    this.#startWorker = startWorker;
  }

  run(inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
    if (this.#closed) {
      return Promise.resolve(unhandledAnswer("the seat pool of the child ended before the run"));
    }

    const idle = this.#idle.pop();

    if (idle !== undefined) {
      return this.#startOnReadySlot(idle, inv);
    }

    return this.#startOnNewSlot(inv);
  }

  #startOnReadySlot(slot: SeatSlot, inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
    return new Promise<NativeTaskAnswer>((resolve) => {
      const job = this.#makeJob(inv, resolve);

      slot.current = job;
      this.#dispatch(slot, job);
    });
  }

  #startOnNewSlot(inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
    let slot: SeatSlot;

    try {
      slot = this.#spawnSlot();
    } catch (cause) {
      const message = `the seat worker did not start: ${seatFailureText(cause)}`;

      this.#endChild(message);

      return Promise.resolve(unhandledAnswer(message));
    }

    return new Promise<NativeTaskAnswer>((resolve) => {
      const job = this.#makeJob(inv, resolve);

      slot.current = job;
    });
  }

  #makeJob(inv: NativeTaskInvocation, resolve: (answer: NativeTaskAnswer) => void): ActiveJob {
    const id = this.#nextJobId;

    this.#nextJobId += 1;

    return { id, inv, resolve, timer: undefined, finished: false };
  }

  #spawnSlot(): SeatSlot {
    const stopCell = newSeatStopCell();

    const marker: SeatMarker = {
      version: SEAT_PROTOCOL_VERSION,
      seatIndex: this.#nextSeatIndex,
      stopCell: stopCell.buffer,
    };

    this.#nextSeatIndex += 1;

    const preloads = "bun" in process.versions ? bunPreloads(process.execArgv, process.env["BUN_OPTIONS"]) : [];

    const init: SeatWorkerInit = {
      workerData: {
        [SEAT_MARKER_KEY]: marker,
        [SEAT_TARGET_KEY]: this.#targetOf(),
        [SEAT_ARGV_KEY]: [...process.argv],
      },
      ...(preloads.length > 0 ? { preload: preloads } : {}),
    };

    const worker = this.#startWorker(SEAT_WORKER_ENTRY, init);
    const slot: SeatSlot = { worker, stopCell, state: "booting", current: undefined };

    this.#slots.add(slot);

    worker.on("message", (raw: unknown) => {
      this.#onMessage(slot, raw);
    });
    worker.on("messageerror", (cause: unknown) => {
      this.#onSlotLost(slot, `the seat worker sent an unreadable message: ${seatFailureText(cause)}`);
    });
    worker.on("error", (cause: unknown) => {
      this.#onSlotLost(slot, `the seat worker failed: ${seatFailureText(cause)}`);
    });
    worker.on("exit", (code: number) => {
      this.#onSlotLost(slot, `the seat worker ended with exit code ${String(code)}`);
    });
    // An idle seat worker does not keep the child alive; the child serves until its stop frame.
    worker.unref();

    return slot;
  }

  #dispatch(slot: SeatSlot, job: ActiveJob): void {
    clearSeatStopCell(slot.stopCell);
    this.#pollStop(slot, job);
    job.timer = setInterval(() => {
      this.#pollStop(slot, job);
    }, STOP_POLL_INTERVAL_MS);
    // The poll never keeps the child alive: the child ends with its host, whatever its seats hold.
    job.timer.unref();

    let metadata: NativeEnvelope<NativeAttemptMeta>;

    try {
      metadata = job.inv.attempt.metadata();
    } catch (cause) {
      slot.current = undefined;
      this.#finishJob(job, unhandledAnswer(`the metadata of the attempt failed: ${seatFailureText(cause)}`));
      this.#release(slot);

      return;
    }

    this.#post(slot, {
      kind: "run",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: job.id,
      taskName: job.inv.taskName,
      input: job.inv.input,
      metadata,
    });
  }

  #pollStop(slot: SeatSlot, job: ActiveJob): void {
    if (job.finished) {
      return;
    }

    let envelope: NativeEnvelope<NativeStopRequested | null>;

    try {
      envelope = job.inv.attempt.stopRequest();
    } catch (cause) {
      reportStopDefect(slot.stopCell, seatFailureText(cause));

      return;
    }

    switch (envelope.kind) {
      case "thrown":
        reportStopDefect(slot.stopCell, `the stop request failed: ${JSON.stringify(envelope.thrown)}`);

        return;
      case "value": {
        const request = envelope.value;

        if (request === null || request === undefined) {
          clearSeatStopCell(slot.stopCell);

          return;
        }

        const cause = request.cause;
        const requestedAtUs = request.requestedAtUs;

        if (typeof cause !== "string" || cause.length === 0 || requestedAtUs === null || requestedAtUs === undefined) {
          reportStopDefect(slot.stopCell, "a stop request of the attempt names no cause or no time");

          return;
        }

        reportStopRequested(slot.stopCell, cause, requestedAtUs);

        return;
      }

      default:
        reportStopDefect(slot.stopCell, "the stop request envelope has an unknown kind");
    }
  }

  #onMessage(slot: SeatSlot, raw: unknown): void {
    let message: SeatToMain;

    try {
      message = parseSeatToMain(raw);
    } catch (cause) {
      this.#onSlotLost(slot, `the seat worker sent a message outside its protocol: ${seatFailureText(cause)}`);

      return;
    }

    switch (message.kind) {
      case "ready":
        this.#onReady(slot);

        return;
      case "result": {
        const job = slot.current;

        if (job === undefined || job.id !== message.jobId) {
          return;
        }

        slot.current = undefined;
        this.#finishJob(job, message.answer);
        this.#release(slot);

        return;
      }

      case "wire":
        this.#serveWire(slot, message.jobId, message.id, message.meta, message.values);

        return;
      default:
        return message satisfies never;
    }
  }

  #onReady(slot: SeatSlot): void {
    if (slot.state !== "booting") {
      return;
    }

    slot.state = "ready";

    const job = slot.current;

    if (job !== undefined) {
      this.#dispatch(slot, job);
    } else {
      this.#idle.push(slot);
    }
  }

  #serveWire(slot: SeatSlot, jobId: number, id: number, meta: Uint8Array, values: Uint8Array): void {
    const job = slot.current;

    if (job === undefined || job.id !== jobId) {
      this.#post(slot, {
        kind: "wireError",
        protocol: SEAT_PROTOCOL_VERSION,
        jobId,
        id,
        message: `a seat body called the core after its run ${String(jobId)} ended`,
      });

      return;
    }

    let operation: Promise<NativeEnvelope<NativeWireReply>>;

    try {
      operation = job.inv.attempt.runWire(meta, values);
    } catch (cause) {
      this.#post(slot, {
        kind: "wireError",
        protocol: SEAT_PROTOCOL_VERSION,
        jobId,
        id,
        message: seatFailureText(cause),
      });

      return;
    }

    operation.then(
      (envelope) => {
        if (!job.finished && slot.current === job) {
          this.#post(slot, { kind: "wireReply", protocol: SEAT_PROTOCOL_VERSION, jobId, id, envelope });
        }
      },
      (cause: unknown) => {
        if (!job.finished && slot.current === job) {
          this.#post(slot, {
            kind: "wireError",
            protocol: SEAT_PROTOCOL_VERSION,
            jobId,
            id,
            message: seatFailureText(cause),
          });
        }
      },
    );
  }

  #post(slot: SeatSlot, message: MainToSeat): void {
    if (slot.state === "dead") {
      return;
    }

    try {
      slot.worker.postMessage(message);
    } catch (cause) {
      this.#onSlotLost(slot, `a message to the seat worker failed: ${seatFailureText(cause)}`);
    }
  }

  #finishJob(job: ActiveJob, answer: NativeTaskAnswer): void {
    if (job.finished) {
      return;
    }

    job.finished = true;

    if (job.timer !== undefined) {
      clearInterval(job.timer);
      job.timer = undefined;
    }

    job.resolve(answer);
  }

  #release(slot: SeatSlot): void {
    if (slot.state !== "ready" || slot.current !== undefined) {
      return;
    }

    if (!this.#idle.includes(slot)) {
      this.#idle.push(slot);
    }
  }

  #onSlotLost(slot: SeatSlot, message: string): void {
    if (slot.state === "dead") {
      return;
    }

    const job = slot.current;

    this.#retire(slot);

    if (job !== undefined) {
      // The run is lost with its seat. The child ends, so the core ends the attempts of the child as lost; no answer
      // that blames the body goes out first.
      this.#endChild(message);
      this.#finishJob(job, unhandledAnswer(message));
    }
  }

  /** Marks `slot` dead and ends its thread. A job of the slot is left to the caller. */
  #retire(slot: SeatSlot): void {
    slot.state = "dead";
    slot.current = undefined;
    this.#slots.delete(slot);

    const idleIndex = this.#idle.indexOf(slot);

    if (idleIndex >= 0) {
      this.#idle.splice(idleIndex, 1);
    }

    // A slot lost by a protocol error or a message error may still run; terminate it so its thread ends.
    void slot.worker.terminate().catch(() => undefined);
  }

  /** Ends every seat worker and every run of the pool: the child host ended, so no run is awaited any more. */
  close(): void {
    this.#closed = true;

    for (const slot of this.#slots) {
      const job = slot.current;

      this.#retire(slot);

      if (job !== undefined) {
        this.#finishJob(job, unhandledAnswer("the child host ended while the seat held the run"));
      }
    }
  }
}

/** Starts a seat worker thread on the entry script `entry` with `init`. */
export type SeatWorkerStarter = (entry: string, init: SeatWorkerInit) => SeatWorkerHandle;

function startThreadWorker(entry: string, init: SeatWorkerInit): SeatWorkerHandle {
  return new Worker(entry, init);
}

/** The seat runner of one child host. */
export interface SeatRunner {
  /** Runs one task body in a seat worker. Never rejects: its answer names the cause when the body did not run. */
  readonly run: (inv: NativeTaskInvocation) => Promise<NativeTaskAnswer>;
  /** Ends every seat worker and run; the later runs end unhandled. Call it when the child host ends. */
  readonly close: () => void;
}

/** Ends this process after a seat worker was lost with a run: the parent of the child then ends the attempts of the
 * child as lost. Effects: writes the cause to stderr and exits the process. */
function endChildProcess(message: string): void {
  process.stderr.write(`horsies child: ${message}; the child process ends so that its runs end as lost\n`);
  process.exit(SEAT_LOSS_EXIT_CODE);
}

/** What a seat runner takes from its caller besides the target. */
export interface SeatRunnerParts {
  /** Called when a seat worker cannot start or ends while it holds a run. Default: ends this process. */
  readonly endChild?: (message: string) => void;
  /** Starts a seat worker thread. Default: a `worker_threads` worker. */
  readonly startWorker?: SeatWorkerStarter;
}

/** The seat runner of one child host: it loads the target of `targetOf` in each seat worker thread of this child. The
 * target is read when the first worker starts, so a child with no thread task needs none. A worker that cannot start or
 * ends while it holds a run calls `parts.endChild`, and the run's answer then names the cause. */
export function createSeatRunner(targetOf: () => SeatTarget, parts: SeatRunnerParts = {}): SeatRunner {
  const pool = new SeatPool(targetOf, parts.endChild ?? endChildProcess, parts.startWorker ?? startThreadWorker);

  return {
    run: (inv: NativeTaskInvocation): Promise<NativeTaskAnswer> => pool.run(inv),
    close: (): void => {
      pool.close();
    },
  };
}
