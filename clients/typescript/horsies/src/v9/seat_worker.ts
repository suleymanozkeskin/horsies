// The seat side of a `SHARED_THREAD` child: the worker thread that runs one blocking task body at a time.
//
// The worker thread is a `worker_threads` isolate whose entry is `seat_thread_entry`; it loads the user module and app
// or the user program script from the seat target in `workerData`. Its `app.serve()` calls this module: it announces `ready`, takes each `run` message, runs the
// task body with an attempt proxy over the shared stop cell and the parent's wire relay, and posts the body's answer.

import { parentPort } from "node:worker_threads";

import type { NativeEnvelope } from "../native/call/envelope.ts";
import { LOOP_MARKS_OFF } from "./loop_marks.ts";
import { runTaskBodyAttempt, taskImplementationsOf } from "./app.ts";
import type {
  NativeAttemptMeta,
  NativeCoreAttempt,
  NativeStopRequested,
  NativeTaskAnswer,
  NativeWireReply,
} from "./bridge.ts";
import { HorsiesDefect } from "./results.ts";
import { readSeatMarker, SEAT_PROTOCOL_VERSION } from "./seat_marker.ts";
import {
  attachSeatStopCell,
  parseMainToSeat,
  readSeatStopCell,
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
}

/** The attempt proxy of one seat run: metadata from the run message, the stop request from the shared cell, and the
 * wire calls through the parent. */
function attemptProxy(
  job: WorkerJob,
  stopCell: SeatStopCell,
  requestWire: (job: WorkerJob, meta: Uint8Array, values: Uint8Array) => Promise<NativeEnvelope<NativeWireReply>>,
): NativeCoreAttempt {
  return {
    metadata(): NativeEnvelope<NativeAttemptMeta> {
      return job.metadata;
    },
    stopRequest(): NativeEnvelope<NativeStopRequested | null> {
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
    throw new HorsiesDefect("seatWorker", "a seat worker thread has no seat marker");
  }

  const port = parentPort;

  if (port === null) {
    throw new HorsiesDefect("seatWorker", "a seat worker thread has no parent port");
  }

  const stopCell = attachSeatStopCell(marker.stopCell);
  const taskMap = taskImplementationsOf(options.definitions);
  let current: WorkerJob | undefined;
  let nextWireId = 1;

  const send = (message: SeatToMain): void => {
    port.postMessage(message);
  };

  const requestWire = (
    job: WorkerJob,
    meta: Uint8Array,
    values: Uint8Array,
  ): Promise<NativeEnvelope<NativeWireReply>> =>
    new Promise<NativeEnvelope<NativeWireReply>>((resolve, reject) => {
      const id = nextWireId;

      nextWireId += 1;
      job.pending.set(id, { resolve, reject });
      send({ kind: "wire", protocol: SEAT_PROTOCOL_VERSION, id, meta, values });
    });

  const runJob = async (job: WorkerJob, taskName: string, input: Uint8Array): Promise<void> => {
    let answer: NativeTaskAnswer;

    try {
      const impl = taskMap.get(taskName);

      if (impl === undefined) {
        answer = { kind: "UNHANDLED", message: `task ${JSON.stringify(taskName)} is not registered in the seat` };
      } else {
        answer = await runTaskBodyAttempt({
          impl,
          definitions: options.definitions,
          valueCodec: options.valueCodec,
          nativeAttempt: attemptProxy(job, stopCell, requestWire),
          input,
          loopMarks: LOOP_MARKS_OFF,
        });
      }
    } catch (cause) {
      answer = { kind: "UNHANDLED", message: seatFailureText(cause) };
    }

    // A body that dropped a core call it did not await leaves that call unanswered; the reply, if it comes, finds no
    // pending entry. The job ends with the body.
    job.pending.clear();

    if (current === job) {
      current = undefined;
    }

    send({ kind: "result", protocol: SEAT_PROTOCOL_VERSION, jobId: job.id, answer });
  };

  port.on("message", (raw: unknown) => {
    const message = parseMainToSeat(raw);

    switch (message.kind) {
      case "run": {
        if (current !== undefined) {
          throw new HorsiesDefect(
            "seatWorker",
            `the main thread posted the run ${String(message.jobId)} to a seat that still runs ${String(current.id)}`,
          );
        }

        const job: WorkerJob = { id: message.jobId, metadata: message.metadata, pending: new Map() };

        current = job;
        void runJob(job, message.taskName, message.input);

        return;
      }

      case "wireReply": {
        const pending = current?.pending.get(message.id);

        if (pending === undefined) {
          return;
        }

        current?.pending.delete(message.id);
        pending.resolve(message.envelope);

        return;
      }

      case "wireError": {
        const pending = current?.pending.get(message.id);

        if (pending === undefined) {
          return;
        }

        current?.pending.delete(message.id);
        pending.reject(new Error(message.message));

        return;
      }

      default:
        return message satisfies never;
    }
  });

  send({ kind: "ready", protocol: SEAT_PROTOCOL_VERSION, seatIndex: marker.seatIndex });

  return new Promise<never>(() => undefined);
}
