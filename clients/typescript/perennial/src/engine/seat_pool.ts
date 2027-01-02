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
import { getAddon, unwrapSync } from "./bridge.ts";
import type {
  NativeAttemptMeta,
  NativeEndPathAnswer,
  NativeStopRequested,
  NativeSeatStartAnswer,
  NativeStopWaitEnd,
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
import { PerennialDefect } from "./results.ts";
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

/** The answer of a run whose seat did not start: no body ran. The core ends it `ATTEMPT_LOST_SEAT_START_FAILED`. */
function seatNotStartedAnswer(message: string): NativeTaskAnswer {
  return { kind: "SEAT_NOT_STARTED", message };
}

/** How a seat worker that holds a run was lost. `THREAD_ENDED`: its thread ended or failed, so the body that it ran ended
 * with it; the child ends with `SEAT_LOST`, and the core's blame rule of a lost child applies. `SEAT_DEFECT`: the seat
 * protocol broke (an unreadable message, a message outside the protocol, a failed post, a failed read of the attempt); the
 * child ends at a defect of Perennial: `DEFECT_BEFORE_ANY_BODY` (86) while no body began in the child, which blames no
 * run, else `CORE_STOPPED` (80). */
type SeatLoss = "THREAD_ENDED" | "SEAT_DEFECT";

/** How a post to a seat ended: it went out, the seat was dead already, or the post was refused and lost the seat. */
type SeatPost = "POSTED" | "SEAT_DEAD" | "POST_REFUSED";

/** Writes a defect text to the stop cell. When the text is longer than the cell, the cell gets the defect that
 * refuses it, so the seat reads which defect limits the text. */
function reportStopDefect(cell: SeatStopCell, message: string): void {
  try {
    writeSeatStopDefect(cell, message);
  } catch (cause) {
    if (!(cause instanceof PerennialDefect)) {
      throw new PerennialDefect(
        "reportStopDefect",
        `writing a defect text to the seat stop cell failed with a value that is no PerennialDefect: ${String(cause)}`,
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
    if (!(error instanceof PerennialDefect)) {
      throw new PerennialDefect(
        "reportStopRequested",
        `writing a stop request to the seat stop cell failed with a value that is no PerennialDefect: ${String(error)}`,
      );
    }

    writeSeatStopDefect(cell, error.message);
  }
}

/** What a seat worker thread needs to start: the target it loads and the preload files it keeps. */
export interface SeatSetup {
  readonly target: SeatTarget;
  readonly preloads: readonly string[];
}

/** The answer of [`checkSeatSetup`]: the setup, or why no seat can start with it. */
export type SeatSetupCheck =
  | { readonly kind: "READY"; readonly setup: SeatSetup }
  | { readonly kind: "REFUSED"; readonly message: string };

/** The facts of the process that decide the preload files of a seat worker. */
export interface SeatProcessFacts {
  readonly isBun: boolean;
  readonly execArgv: readonly string[];
  readonly bunOptions: string | undefined;
}

/** The facts of this process. */
export function currentSeatProcessFacts(): SeatProcessFacts {
  return { isBun: "bun" in process.versions, execArgv: process.execArgv, bunOptions: process.env["BUN_OPTIONS"] };
}

/** Reads the setup that every seat worker of this child starts with: the load target and, on Bun, the preload files.
 * Both are the same for every seat of the child, so a refusal is the same for every run. Reads the process facts and
 * calls `targetOf`; starts nothing. A target that cannot be named and an option text that cannot be read are `REFUSED`
 * with their cause. */
export function checkSeatSetup(targetOf: () => SeatTarget, facts: SeatProcessFacts = currentSeatProcessFacts()): SeatSetupCheck {
  try {
    const target = targetOf();
    const preloads = facts.isBun ? bunPreloads(facts.execArgv, facts.bunOptions) : [];

    return { kind: "READY", setup: { target, preloads } };
  } catch (cause) {
    return { kind: "REFUSED", message: seatFailureText(cause) };
  }
}

/** What `attempt.metadata()` of the bridge gave: its value, or the text of its failure. */
type AttemptMetadataRead =
  | { readonly kind: "READ"; readonly envelope: NativeEnvelope<NativeAttemptMeta> }
  | { readonly kind: "FAILED"; readonly message: string };

/** Reads the metadata of the attempt of `inv` from the bridge. A call that throws, and an envelope that holds a thrown
 * code, are both a failure of the bridge: the answer says `FAILED`, it never throws. */
function readAttemptMetadata(inv: NativeTaskInvocation): AttemptMetadataRead {
  let envelope: NativeEnvelope<NativeAttemptMeta>;

  try {
    envelope = inv.attempt.metadata();
  } catch (cause) {
    return { kind: "FAILED", message: `the metadata of the attempt failed: ${seatFailureText(cause)}` };
  }

  switch (envelope.kind) {
    case "value":
      return { kind: "READ", envelope };
    case "thrown":
      return { kind: "FAILED", message: `the metadata of the attempt failed: ${JSON.stringify(envelope.thrown)}` };
    default:
      return envelope satisfies never;
  }
}

/** Tells the bridge that the body of `inv` returned. Gives its answer; a call that throws is an envelope of its defect, so
 * the seat ends the run with it. Never rejects. */
async function enterEndPathOf(inv: NativeTaskInvocation): Promise<NativeEnvelope<NativeEndPathAnswer>> {
  try {
    return await inv.attempt.enterEndPath();
  } catch (cause) {
    return { kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "CoreAttempt.enterEndPath", rule: seatFailureText(cause) } };
  }
}

interface ActiveJob {
  readonly id: number;
  readonly inv: NativeTaskInvocation;
  readonly resolve: (answer: NativeTaskAnswer) => void;
  /** True once `attempt.waitStopRequest()` was started for this job and needs `endStopWait()` on finish. */
  stopWatchStarted: boolean;
  /** True once the seat was told that a stop request is in its cell. */
  isStopTold: boolean;
  finished: boolean;
}

/** The part of a worker thread that the pool uses. */
export type SeatWorkerHandle = Pick<Worker, "on" | "postMessage" | "terminate" | "unref">;

interface SeatSlot {
  readonly worker: SeatWorkerHandle;
  readonly stopCell: SeatStopCell;
  state: "booting" | "ready" | "dead";
  current: ActiveJob | undefined;
  /** Settles the wait for the start of a slot that the core asked for. `undefined`: nobody waits for the start. */
  startAsked: ((answer: NativeSeatStartAnswer) => void) | undefined;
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
  readonly #endChildAtDefect: (message: string) => void;
  readonly #noteABodyBegan: () => void;
  readonly #startWorker: SeatWorkerStarter;
  readonly #idleSeatLost: () => void;
  #closed = false;
  #nextSeatIndex = 0;
  #nextJobId = 1;

  constructor(targetOf: () => SeatTarget, parts: Required<SeatRunnerParts>) {
    this.#targetOf = targetOf;
    this.#endChild = parts.endChild;
    this.#endChildAtDefect = parts.endChildAtDefect;
    this.#noteABodyBegan = parts.noteABodyBegan;
    this.#startWorker = parts.startWorker;
    this.#idleSeatLost = parts.idleSeatLost;
  }

  run(inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
    if (this.#closed) {
      return Promise.resolve({ kind: "NOT_STARTED", message: "the seat pool of the child ended before the run" });
    }

    const idle = this.#idle.pop();

    if (idle !== undefined) {
      return this.#startOnReadySlot(idle, inv);
    }

    return this.#startOnNewSlot(inv);
  }

  /** Starts one more seat worker, and settles when it is ready or lost. The core asks for it when a run finds no free
   * seat, before the time limit of the run starts. Never rejects. */
  start(): Promise<NativeSeatStartAnswer> {
    if (this.#closed) {
      return Promise.resolve({ refused: "the seat pool of the child ended" });
    }

    const check = checkSeatSetup(this.#targetOf);

    if (check.kind === "REFUSED") {
      return Promise.resolve({ refused: check.message });
    }

    try {
      const slot = this.#spawnSlot(check.setup);

      return new Promise<NativeSeatStartAnswer>((resolve) => {
        slot.startAsked = resolve;
      });
    } catch (cause) {
      return Promise.resolve({ refused: seatFailureText(cause) });
    }
  }

  #startOnReadySlot(slot: SeatSlot, inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
    return new Promise<NativeTaskAnswer>((resolve) => {
      const job = this.#makeJob(inv, resolve);

      slot.current = job;
      this.#dispatch(slot, job);
    });
  }

  #startOnNewSlot(inv: NativeTaskInvocation): Promise<NativeTaskAnswer> {
    const check = checkSeatSetup(this.#targetOf);

    if (check.kind === "REFUSED") {
      return this.#refuseStart(check.message);
    }

    let slot: SeatSlot;

    try {
      slot = this.#spawnSlot(check.setup);
    } catch (cause) {
      return this.#refuseStart(seatFailureText(cause));
    }

    return new Promise<NativeTaskAnswer>((resolve) => {
      const job = this.#makeJob(inv, resolve);

      slot.current = job;
    });
  }

  /** A seat worker that cannot start ran no body: the run ends as a seat that did not start, and the child lives on, as
   * for a refused `start`. */
  #refuseStart(cause: string): Promise<NativeTaskAnswer> {
    return Promise.resolve(seatNotStartedAnswer(`the seat worker did not start: ${cause}`));
  }

  #makeJob(inv: NativeTaskInvocation, resolve: (answer: NativeTaskAnswer) => void): ActiveJob {
    const id = this.#nextJobId;

    this.#nextJobId += 1;

    return { id, inv, resolve, stopWatchStarted: false, isStopTold: false, finished: false };
  }

  #spawnSlot(setup: SeatSetup): SeatSlot {
    const stopCell = newSeatStopCell();

    const marker: SeatMarker = {
      version: SEAT_PROTOCOL_VERSION,
      seatIndex: this.#nextSeatIndex,
      stopCell: stopCell.buffer,
    };

    this.#nextSeatIndex += 1;

    const init: SeatWorkerInit = {
      workerData: {
        [SEAT_MARKER_KEY]: marker,
        [SEAT_TARGET_KEY]: setup.target,
        [SEAT_ARGV_KEY]: [...process.argv],
      },
      ...(setup.preloads.length > 0 ? { preload: setup.preloads } : {}),
    };

    const worker = this.#startWorker(SEAT_WORKER_ENTRY, init);
    const slot: SeatSlot = { worker, stopCell, state: "booting", current: undefined, startAsked: undefined };

    this.#slots.add(slot);

    worker.on("message", (raw: unknown) => {
      this.#onMessage(slot, raw);
    });
    worker.on("messageerror", (cause: unknown) => {
      this.#onSlotLost(slot, `the seat worker sent an unreadable message: ${seatFailureText(cause)}`, "SEAT_DEFECT");
    });
    worker.on("error", (cause: unknown) => {
      this.#onSlotLost(slot, `the seat worker failed: ${seatFailureText(cause)}`, "THREAD_ENDED");
    });
    worker.on("exit", (code: number) => {
      this.#onSlotLost(slot, `the seat worker ended with exit code ${String(code)}`, "THREAD_ENDED");
    });
    // An idle seat worker does not keep the child alive; the child serves until its stop frame.
    worker.unref();

    return slot;
  }

  #dispatch(slot: SeatSlot, job: ActiveJob): void {
    const read = readAttemptMetadata(job.inv);

    if (read.kind === "FAILED") {
      // The failure is in our bridge, not in the body: a defect of the seat, before the body of this run began. No answer
      // that blames the body goes out first.
      this.#onSlotLost(slot, read.message, "SEAT_DEFECT");

      return;
    }

    clearSeatStopCell(slot.stopCell);

    // A stop from before the run is in the cell when the body starts. The seat drops its message, which names no job that
    // it knows yet, and reads the cell.
    if (!this.#syncStop(slot, job)) {
      this.#watchStop(slot, job);
    }

    const posted = this.#post(slot, {
      kind: "run",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: job.id,
      taskName: job.inv.taskName,
      input: job.inv.input,
      metadata: read.envelope,
    });

    switch (posted) {
      case "POSTED":
        // The body begins on the seat now: a defect from here on can come from the code of the run.
        this.#noteABodyBegan();

        return;
      case "SEAT_DEAD":
      case "POST_REFUSED":
        // The run did not reach the seat, so its body did not begin, and no body is noted for it.
        return;
      default:
        return posted satisfies never;
    }
  }

  #watchStop(slot: SeatSlot, job: ActiveJob): void {
    job.stopWatchStarted = true;

    let wait: Promise<NativeEnvelope<NativeStopWaitEnd>>;

    try {
      wait = job.inv.attempt.waitStopRequest();
    } catch (cause) {
      reportStopDefect(slot.stopCell, seatFailureText(cause));

      return;
    }

    wait.then(
      (envelope) => {
        if (job.finished || slot.current !== job) {
          return;
        }

        if (envelope.kind === "thrown") {
          reportStopDefect(slot.stopCell, `the stop wait failed: ${JSON.stringify(envelope.thrown)}`);

          return;
        }

        if (envelope.value === "STOP_REQUESTED") {
          this.#syncStop(slot, job);
        }
      },
      (cause: unknown) => {
        if (!job.finished && slot.current === job) {
          reportStopDefect(slot.stopCell, seatFailureText(cause));
        }
      },
    );
  }

  /** Reads the attempt's current stop request into the shared cell. Returns `true` when a stop or defect is now in the
   * cell, `false` when no stop has been requested yet. */
  #syncStop(slot: SeatSlot, job: ActiveJob): boolean {
    if (job.finished) {
      return true;
    }

    let envelope: NativeEnvelope<NativeStopRequested | null>;

    try {
      envelope = job.inv.attempt.stopRequest();
    } catch (cause) {
      reportStopDefect(slot.stopCell, seatFailureText(cause));

      return true;
    }

    switch (envelope.kind) {
      case "thrown":
        reportStopDefect(slot.stopCell, `the stop request failed: ${JSON.stringify(envelope.thrown)}`);

        return true;
      case "value": {
        const request = envelope.value;

        if (request === null || request === undefined) {
          clearSeatStopCell(slot.stopCell);

          return false;
        }

        const cause = request.cause;
        const requestedAtUs = request.requestedAtUs;

        if (typeof cause !== "string" || cause.length === 0 || requestedAtUs === null || requestedAtUs === undefined) {
          reportStopDefect(slot.stopCell, "a stop request of the attempt names no cause or no time");

          return true;
        }

        reportStopRequested(slot.stopCell, cause, requestedAtUs);

        if (!job.isStopTold) {
          job.isStopTold = true;
          this.#post(slot, { kind: "stopRequested", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id });
        }

        return true;
      }

      default:
        return envelope satisfies never;
    }
  }

  #onMessage(slot: SeatSlot, raw: unknown): void {
    let message: SeatToMain;

    try {
      message = parseSeatToMain(raw);
    } catch (cause) {
      this.#onSlotLost(slot, `the seat worker sent a message outside its protocol: ${seatFailureText(cause)}`, "SEAT_DEFECT");

      return;
    }

    switch (message.kind) {
      case "ready":
        this.#onReady(slot);

        return;
      case "bodyReturned": {
        const job = slot.current;

        // The run of an ended job has its end already: its seat was lost, or the host ended.
        if (job !== undefined && job.id === message.jobId) {
          void this.#answerReturn(slot, job);
        }

        return;
      }

      case "endPathStep": {
        const job = slot.current;

        if (job !== undefined && job.id === message.jobId) {
          // A count that fails changes no result: the run only shows less progress. So its answer is not used.
          void job.inv.attempt.endPathStep();
        }

        return;
      }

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

  /** The body of `job` returned: asks the core what came first, the return or a stop, and gives the seat the answer. The
   * core is asked before the first `await`, so nothing of this thread runs between the message and the question. */
  async #answerReturn(slot: SeatSlot, job: ActiveJob): Promise<void> {
    const envelope = await enterEndPathOf(job.inv);

    this.#post(slot, { kind: "endPath", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id, envelope });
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
      slot.startAsked?.({});
      slot.startAsked = undefined;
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

  /** Posts `message` to the seat of `slot`, and says whether it went out. A refused post loses the seat. */
  #post(slot: SeatSlot, message: MainToSeat): SeatPost {
    if (slot.state === "dead") {
      return "SEAT_DEAD";
    }

    // The message is copied, never transferred: the input of a run and the bytes of a reply are external buffers of the
    // core, which Node and Bun refuse to transfer (`DataCloneError`), and a refused post loses the seat.
    try {
      slot.worker.postMessage(message);
    } catch (cause) {
      this.#onSlotLost(slot, `a message to the seat worker failed: ${seatFailureText(cause)}`, "SEAT_DEFECT");

      return "POST_REFUSED";
    }

    return "POSTED";
  }

  #finishJob(job: ActiveJob, answer: NativeTaskAnswer): void {
    if (job.finished) {
      return;
    }

    job.finished = true;

    if (job.stopWatchStarted) {
      job.stopWatchStarted = false;

      try {
        job.inv.attempt.endStopWait();
      } catch {
        // The attempt already ended; the host has no further use for its stop wait.
      }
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

  /** A seat worker was lost by `loss`. A run on a seat that was not ready yet ran no body: it ends as a seat that did
   * not start, and the child lives on. A run on a ready seat is lost with it: the child ends by `loss` first, so the
   * core ends the attempts of the child by its exit, and no answer that blames the body goes out first. */
  #onSlotLost(slot: SeatSlot, message: string, loss: SeatLoss): void {
    if (slot.state === "dead") {
      return;
    }

    const job = slot.current;
    const wasReady = slot.state === "ready";

    this.#retire(slot);
    slot.startAsked?.({ refused: message });
    slot.startAsked = undefined;

    if (job === undefined) {
      if (wasReady) {
        this.#idleSeatLost();
      }

      return;
    }

    if (!wasReady) {
      this.#finishJob(job, seatNotStartedAnswer(message));

      return;
    }

    // The child ends first, so this answer goes out only when the child lives on.
    switch (loss) {
      case "THREAD_ENDED":
        this.#endChild(message);
        this.#finishJob(job, { kind: "CHILD_PROCESS_ENDED", message });
        break;
      case "SEAT_DEFECT":
        this.#endChildAtDefect(message);
        this.#finishJob(job, { kind: "CLIENT_DEFECT", message });
        break;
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
      const wasReady = slot.state === "ready";

      this.#retire(slot);
      slot.startAsked?.({ refused: "the seat pool of the child ended" });
      slot.startAsked = undefined;

      if (job === undefined) {
        continue;
      }

      // A run on a seat that was not ready ran no body; a run on a ready seat may have run in part.
      this.#finishJob(
        job,
        wasReady
          ? { kind: "CHILD_PROCESS_ENDED", message: "the child host ended while the seat held the run" }
          : { kind: "NOT_STARTED", message: "the child host ended before the seat of the run was ready" },
      );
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
  /** Starts one more seat worker for a run that waits. Never rejects: its answer names the cause when the seat cannot
   * start. */
  readonly start: () => Promise<NativeSeatStartAnswer>;
  /** Ends every seat worker and run; the later runs end unhandled. Call it when the child host ends. */
  readonly close: () => void;
}

/** Ends this process after the thread of a seat worker ended with a run: the parent of the child then ends the attempts
 * of the child as lost. Effects: the addon writes the cause to stderr and ends the process at once with the core's code
 * `SEAT_LOST` (the immediate exit of a child: no exit handler of Node or Bun runs while other seats run bodies). */
function endChildProcess(message: string): void {
  getAddon().endAtSeatLoss(message);
}

/** Ends this process after the seat protocol broke while a seat held a run: a defect of Perennial. Effects: as
 * `endChildProcess`, with the core's code `DEFECT_BEFORE_ANY_BODY` (86) while no body began in this child, which blames no
 * run, else `CORE_STOPPED` (80), which blames a run alone in a fresh child. */
function endChildProcessAtDefect(message: string): void {
  getAddon().endAtSeatDefect(message);
}

/** Takes a lost idle seat out of the count of the ready seats in the core. */
function tellIdleSeatLost(): void {
  unwrapSync("idleSeatLost", () => getAddon().idleSeatLost());
}

/** Tells the core that a body begins in this child: a run is posted to a seat. */
function tellABodyBegan(): void {
  unwrapSync("noteABodyBegan", () => getAddon().noteABodyBegan());
}

/** What a seat runner takes from its caller besides the target. */
export interface SeatRunnerParts {
  /** Called when the thread of a ready seat worker ends or fails while it holds a run. Default: ends this process with
   * `SEAT_LOST`. */
  readonly endChild?: (message: string) => void;
  /** Called when the seat protocol breaks while a ready seat worker holds a run. Default: ends this process at a defect
   * of Perennial (`DEFECT_BEFORE_ANY_BODY` before any body began in it, else `CORE_STOPPED`). */
  readonly endChildAtDefect?: (message: string) => void;
  /** Starts a seat worker thread. Default: a `worker_threads` worker. */
  readonly startWorker?: SeatWorkerStarter;
  /** Called when a ready seat worker that holds no run is lost. Default: tells the core, which counts the ready seats. */
  readonly idleSeatLost?: () => void;
  /** Called right after a run is posted to a seat: a body begins in this child. Not called when the post is refused.
   * Default: tells the core, whose defect exits then blame a lone run of a fresh child. */
  readonly noteABodyBegan?: () => void;
}

/** The seat runner of one child host: it loads the target of `targetOf` in each seat worker thread of this child. The
 * target is read when the first worker starts, so a child with no thread task needs none. A worker that cannot start
 * gives its run the answer `SEAT_NOT_STARTED`. A ready worker lost while it holds a run calls `parts.endChild` (its
 * thread ended) or `parts.endChildAtDefect` (the seat protocol broke), and the run's answer then names the cause. */
export function createSeatRunner(targetOf: () => SeatTarget, parts: SeatRunnerParts = {}): SeatRunner {
  const pool = new SeatPool(targetOf, {
    endChild: parts.endChild ?? endChildProcess,
    endChildAtDefect: parts.endChildAtDefect ?? endChildProcessAtDefect,
    startWorker: parts.startWorker ?? startThreadWorker,
    idleSeatLost: parts.idleSeatLost ?? tellIdleSeatLost,
    noteABodyBegan: parts.noteABodyBegan ?? tellABodyBegan,
  });

  return {
    run: (inv: NativeTaskInvocation): Promise<NativeTaskAnswer> => pool.run(inv),
    start: (): Promise<NativeSeatStartAnswer> => pool.start(),
    close: (): void => {
      pool.close();
    },
  };
}
