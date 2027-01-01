// The seat side of a `SHARED_THREAD` child: the worker thread that runs one blocking task body at a time.
//
// The worker thread is a `worker_threads` isolate whose entry is `seat_thread_entry`; it loads the user module and app
// or the user program script from the seat target in `workerData`. Its `app.serve()` calls this module: it announces `ready`, takes each `run` message, runs the
// task body with an attempt proxy over the shared stop cell and the parent's wire relay, and posts the body's answer.

import { parentPort } from "node:worker_threads";

import type { NativeEnvelope } from "../native/call/envelope.ts";
import { runTaskBodyAttempt, taskImplementationsOf } from "./app.ts";
import type {
  NativeAttemptMeta,
  NativeCoreAttempt,
  NativeEndPathAnswer,
  NativeStopRequested,
  NativeStopWaitEnd,
  NativeTaskAnswer,
  NativeWireReply,
} from "./bridge.ts";
import { installDetachedFailureHandlers } from "./detached_failures.ts";
import { PerennialDefect } from "./results.ts";
import { readSeatMarker, SEAT_PROTOCOL_VERSION } from "./seat_marker.ts";
import {
  attachSeatStopCell,
  parseMainToSeat,
  readSeatStopCell,
  SEAT_WORKER_DEFECT_EXIT_CODE,
  type SeatStopCell,
  type SeatToMain,
  seatFailureText,
} from "./seat_protocol.ts";
import type { Definitions, ValueCodec } from "./types.ts";

/** What a seat worker runs: the definitions of the app it loaded again, and its value codec. */
export interface SeatWorkerOptions {
  readonly definitions: Definitions;
  readonly valueCodec: ValueCodec | undefined;
}

interface PendingWire {
  readonly resolve: (envelope: NativeEnvelope<NativeWireReply>) => void;
  readonly reject: (cause: Error) => void;
}

interface WorkerJob {
  readonly id: number;
  readonly metadata: NativeEnvelope<NativeAttemptMeta>;
  readonly pending: Map<number, PendingWire>;
  /** Takes the answer of the main thread to the return of the body; `undefined` while the seat does not wait for it. */
  takeEndPath: ((envelope: NativeEnvelope<NativeEndPathAnswer>) => void) | undefined;
  /** Ends the wait of the body for a stop request; `undefined` while the body does not wait for one. */
  takeStopWaitEnd: ((end: NativeStopWaitEnd) => void) | undefined;
  /** True once the result of the job is encoded: the attempt is over and its calls are refused. */
  ended: boolean;
}

/** The text of the refusal of a call that a body makes after its job ended. */
const ENDED_JOB_REFUSAL = "the attempt of this body has ended: a call that outlives its body is refused";

/** Ends this seat worker after a defect outside the body (`subject` names the protocol code that failed). The worker
 * thread ends with [`SEAT_WORKER_DEFECT_EXIT_CODE`]; the pool of the child then reads the end of a seat that holds a run as
 * the loss of the seat. The detached-failure handlers of this thread cover the work of bodies only: they never see this
 * failure. Writes one stderr line, then ends the thread; does not return. */
function endSeatWorkerOnDefect(subject: string, cause: unknown): never {
  process.stderr.write(
    `Perennial seat worker: a defect of the seat protocol code in ${subject}: ${seatFailureText(cause)}; the seat worker ends\n`,
  );

  return process.exit(SEAT_WORKER_DEFECT_EXIT_CODE);
}

/** The attempt proxy of one seat run: metadata from the run message, the stop request from the shared cell, and the
 * return of the body, the pieces of its encode and the wire calls through the parent. */
function attemptProxy(
  job: WorkerJob,
  stopCell: SeatStopCell,
  sayBodyReturned: (job: WorkerJob) => Promise<NativeEnvelope<NativeEndPathAnswer>>,
  sayEndPathStep: (job: WorkerJob) => void,
  requestWire: (job: WorkerJob, meta: Uint8Array, values: Uint8Array) => Promise<NativeEnvelope<NativeWireReply>>,
): NativeCoreAttempt {
  return {
    metadata(): NativeEnvelope<NativeAttemptMeta> {
      return job.metadata;
    },
    stopRequest(): NativeEnvelope<NativeStopRequested | null> {
      if (job.ended) {
        return {
          kind: "thrown",
          thrown: { code: "CLIENT_DEFECT", subject: "CoreAttempt.stopRequest", rule: ENDED_JOB_REFUSAL },
        };
      }

      const reading = readSeatStopCell(stopCell);

      switch (reading.kind) {
        case "none":
          return { kind: "value", value: null };
        case "requested":
          return {
            kind: "value",
            value: { cause: reading.cause, requestedAtUs: reading.requestedAtUs },
          };
        case "defect":
          return {
            kind: "thrown",
            thrown: { code: "CLIENT_DEFECT", subject: "CoreAttempt.stopRequest", rule: reading.message },
          };
        default:
          return reading satisfies never;
      }
    },
    waitStopRequest(): Promise<NativeEnvelope<NativeStopWaitEnd>> {
      return new Promise((resolve) => {
        const end = (value: NativeStopWaitEnd): void => {
          job.takeStopWaitEnd = undefined;
          resolve({ kind: "value", value });
        };

        // The message of a stop that the cell holds already can have come before this wait.
        if (readSeatStopCell(stopCell).kind === "none") {
          job.takeStopWaitEnd = end;
        } else {
          end("STOP_REQUESTED");
        }
      });
    },
    endStopWait(): NativeEnvelope<undefined> {
      job.takeStopWaitEnd?.("BODY_ENDED");

      return { kind: "value", value: undefined };
    },
    enterEndPath(): Promise<NativeEnvelope<NativeEndPathAnswer>> {
      return sayBodyReturned(job);
    },
    endPathStep(): NativeEnvelope<undefined> {
      sayEndPathStep(job);

      return { kind: "value", value: undefined };
    },
    runWire(meta: Uint8Array, values: Uint8Array): Promise<NativeEnvelope<NativeWireReply>> {
      return requestWire(job, meta, values);
    },
  };
}

/**
 * Serve `app` as a seat worker of a `SHARED_THREAD` child. Never settles: the worker waits for the runs of its
 * parent until the process ends. A thread with no seat marker, or with no parent port, is a defect.
 */
export function serveSeatWorker(options: SeatWorkerOptions): Promise<never> {
  const marker = readSeatMarker();

  if (marker === undefined) {
    throw new PerennialDefect("seatWorker", "a seat worker thread has no seat marker");
  }

  const port = parentPort;

  if (port === null) {
    throw new PerennialDefect("seatWorker", "a seat worker thread has no parent port");
  }

  // A body part that nobody awaits and that fails must not end this worker: it would end the next job of the seat.
  installDetachedFailureHandlers();

  const stopCell = attachSeatStopCell(marker.stopCell);
  const taskMap = taskImplementationsOf(options.definitions);
  let current: WorkerJob | undefined;
  let nextWireId = 1;

  // A message to the main thread is copied, never transferred: its bytes can be those that the engine keeps for a later
  // call (the stored input of an end hook, the stored retry of a step), and a transfer would empty them.
  const send = (message: SeatToMain): void => {
    port.postMessage(message);
  };

  const sayBodyReturned = (job: WorkerJob): Promise<NativeEnvelope<NativeEndPathAnswer>> =>
    new Promise((resolve) => {
      job.takeEndPath = resolve;
      send({ kind: "bodyReturned", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id });
    });

  const sayEndPathStep = (job: WorkerJob): void => {
    send({ kind: "endPathStep", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id });
  };

  const requestWire = (
    job: WorkerJob,
    meta: Uint8Array,
    values: Uint8Array,
  ): Promise<NativeEnvelope<NativeWireReply>> =>
    new Promise<NativeEnvelope<NativeWireReply>>((resolve, reject) => {
      if (job.ended) {
        reject(new Error(ENDED_JOB_REFUSAL));

        return;
      }

      const id = nextWireId;

      nextWireId += 1;
      job.pending.set(id, { resolve, reject });
      send({ kind: "wire", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id, id, meta, values });
    });

  const runJob = async (job: WorkerJob, taskName: string, input: Uint8Array): Promise<void> => {
    let answer: NativeTaskAnswer;

    try {
      const impl = taskMap.get(taskName);

      if (impl === undefined) {
        // The main thread gives a seat only a task that the app of this child registered.
        answer = { kind: "CLIENT_DEFECT", message: `task ${JSON.stringify(taskName)} is not registered in the seat` };
      } else {
        answer = await runTaskBodyAttempt({
          impl,
          definitions: options.definitions,
          valueCodec: options.valueCodec,
          nativeAttempt: attemptProxy(job, stopCell, sayBodyReturned, sayEndPathStep, requestWire),
          input,
          // The core knows no work of a body on a thread seat but the body itself, and it watches no loop there.
          callBody: (body) => body(),
        });
      }
    } catch (cause) {
      // runTaskBodyAttempt answers every throw of the body: a throw here is of the seat code.
      answer = { kind: "CLIENT_DEFECT", message: seatFailureText(cause) };
    }

    // The job ends with its result. A core call that the body did not await is refused, and a reply that comes later
    // finds no pending entry.
    job.ended = true;

    for (const pending of job.pending.values()) {
      pending.reject(new Error(ENDED_JOB_REFUSAL));
    }

    job.pending.clear();

    if (current === job) {
      current = undefined;
    }

    send({ kind: "result", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id, answer });
  };

  /** The pending call `id` of the current job `jobId`, taken out of the job; none for a call of another job. */
  const pendingOf = (jobId: number, id: number): PendingWire | undefined => {
    if (current === undefined || current.id !== jobId) {
      return undefined;
    }

    const pending = current.pending.get(id);

    current.pending.delete(id);

    return pending;
  };

  /** Handles one message of the main thread. Protocol code: a throw here is a defect outside the body. */
  const handleMessage = (raw: unknown): void => {
    const message = parseMainToSeat(raw);

    switch (message.kind) {
      case "run": {
        if (current !== undefined) {
          throw new PerennialDefect(
            "seatWorker",
            `the main thread posted the run ${String(message.jobId)} to a seat that still runs ${String(current.id)}`,
          );
        }

        const job: WorkerJob = { id: message.jobId, metadata: message.metadata, pending: new Map(), takeEndPath: undefined, takeStopWaitEnd: undefined, ended: false };

        current = job;
        // `runJob` catches what the body throws; a rejection of `runJob` itself is a defect of the protocol code.
        runJob(job, message.taskName, message.input).catch((cause: unknown) => {
          endSeatWorkerOnDefect(`the end of the run ${String(job.id)}`, cause);
        });

        return;
      }

      case "endPath": {
        const job = current;

        if (job?.takeEndPath === undefined || job.id !== message.jobId) {
          throw new PerennialDefect("seatWorker", `the main thread answered a return of the run ${String(message.jobId)} that this seat did not report`);
        }

        job.takeEndPath(message.envelope);
        job.takeEndPath = undefined;

        return;
      }

      case "stopRequested":
        // The message of a stop from before the run, and one that comes after the end of its run, change nothing.
        if (current?.id === message.jobId) {
          current.takeStopWaitEnd?.("STOP_REQUESTED");
        }

        return;
      case "wireReply": {
        const pending = pendingOf(message.jobId, message.id);

        if (pending === undefined) {
          return;
        }

        pending.resolve(message.envelope);

        return;
      }

      case "wireError": {
        const pending = pendingOf(message.jobId, message.id);

        if (pending === undefined) {
          return;
        }

        pending.reject(new Error(message.message));

        return;
      }

      default:
        return message satisfies never;
    }
  };

  port.on("message", (raw: unknown) => {
    try {
      handleMessage(raw);
    } catch (cause) {
      endSeatWorkerOnDefect("a message of the main thread", cause);
    }
  });

  send({ kind: "ready", protocol: SEAT_PROTOCOL_VERSION, seatIndex: marker.seatIndex });

  return new Promise<never>(() => undefined);
}
