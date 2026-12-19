// The seat workers of a `SHARED_THREAD` child: the main thread of the child starts a worker thread for each blocking
// task body that the core runs on a thread seat, relays the attempt's wire calls to the worker, writes the stop
// request into the worker's shared cell, and reuses a worker after its body returns. A worker that ends is replaced
// by the next run.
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
  SEAT_MARKER_KEY,
  SEAT_PROTOCOL_VERSION,
  SEAT_TARGET_KEY,
  type SeatMarker,
  type SeatTarget,
} from "./seat_marker.ts";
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
      throw cause;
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
      throw error;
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

interface SeatSlot {
  readonly worker: Worker;
  readonly stopCell: SeatStopCell;
  state: "booting" | "ready" | "dead";
  current: ActiveJob | undefined;
}

interface SeatWorkerInit {
  readonly workerData: {
    readonly [SEAT_MARKER_KEY]: SeatMarker;
    readonly [SEAT_TARGET_KEY]: SeatTarget;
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

/** The `--preload` files of `BUN_OPTIONS`. A Bun worker does not read `BUN_OPTIONS` itself, while Node's worker reads
 * `NODE_OPTIONS`; the worker takes the same preload files as its process. Pure. */
function bunPreloads(options: string | undefined): readonly string[] {
  if (options === undefined) {
    return [];
  }

  const tokens = options.split(/\s+/u).filter((token) => token.length > 0);
  const files: string[] = [];

  for (let index = 0; index < tokens.length; index += 1) {
    const token = tokens[index] ?? "";

    if (token.startsWith("--preload=")) {
      const file = token.slice("--preload=".length);

      if (file.length > 0) {
        files.push(file);
      }
    } else if (token === "--preload") {
      const next = tokens[index + 1];

      if (next !== undefined && next.length > 0) {
        files.push(next);
        index += 1;
      }
    }
  }

  return files;
}

/** The pool of seat workers of the child. One run is active on a worker at a time. */
class SeatPool {
  readonly #idle: SeatSlot[] = [];
  readonly #target: SeatTarget;
  #nextSeatIndex = 0;
  #nextJobId = 1;

  constructor(target: SeatTarget) {
    this.#target = target;
  }

  run(inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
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
      return Promise.resolve(unhandledAnswer(`the seat worker did not start: ${seatFailureText(cause)}`));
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

    const preloads = "bun" in process.versions ? bunPreloads(process.env["BUN_OPTIONS"]) : [];

    const init: SeatWorkerInit = {
      workerData: { [SEAT_MARKER_KEY]: marker, [SEAT_TARGET_KEY]: this.#target },
      ...(preloads.length > 0 ? { preload: preloads } : {}),
    };

    const worker = new Worker(SEAT_WORKER_ENTRY, init);
    const slot: SeatSlot = { worker, stopCell, state: "booting", current: undefined };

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
        this.#serveWire(slot, message.id, message.meta, message.values);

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

  #serveWire(slot: SeatSlot, id: number, meta: Uint8Array, values: Uint8Array): void {
    const job = slot.current;

    if (job === undefined) {
      this.#post(slot, {
        kind: "wireError",
        protocol: SEAT_PROTOCOL_VERSION,
        id,
        message: "a seat body called the core with no active run",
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
        id,
        message: seatFailureText(cause),
      });

      return;
    }

    operation.then(
      (envelope) => {
        if (!job.finished && slot.current === job) {
          this.#post(slot, { kind: "wireReply", protocol: SEAT_PROTOCOL_VERSION, id, envelope });
        }
      },
      (cause: unknown) => {
        if (!job.finished && slot.current === job) {
          this.#post(slot, {
            kind: "wireError",
            protocol: SEAT_PROTOCOL_VERSION,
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

    slot.state = "dead";

    const idleIndex = this.#idle.indexOf(slot);

    if (idleIndex >= 0) {
      this.#idle.splice(idleIndex, 1);
    }

    const job = slot.current;

    slot.current = undefined;

    if (job !== undefined) {
      this.#finishJob(job, unhandledAnswer(message));
    }

    // A slot lost by a protocol error or a message error may still run; terminate it so its thread ends.
    void slot.worker.terminate().catch(() => undefined);
  }
}

/** The seat runner of one child host: it loads `target` in each seat worker thread of this child. Never rejects: a
 * worker that cannot start or ends before its result gives the unhandled task answer that names the cause. */
export function createSeatRunner(
  target: SeatTarget,
): (inv: NativeTaskInvocation) => Promise<NativeTaskAnswer> {
  const pool = new SeatPool(target);

  return (inv: NativeTaskInvocation): Promise<NativeTaskAnswer> => pool.run(inv);
}
