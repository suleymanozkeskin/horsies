// The end path of a returned result in a shared async child: the walk of the result in slices, with the loop turning
// between two slices.
//
// 1. The latch (`EndPathPort.latch`): the core decides in one step between the return and a stop that came first. A
//    stop that came first (`alreadyStopped`) means no walk: what the body returned is dropped, as today.
// 2. Each slice is one call of the walker, inside one end-path bracket of the loop marks, closed before the loop turns
//    (a bracket that is open at a turn ends the child as a defect). After the slice: its text goes to the pieces of the
//    result (a result over the bound stops here), and its work goes to the core with one `endPathWork` call, which
//    also reads the run's stop. Then the loop turns once (`EndPathPort.turn`), and the next slice starts.
// 3. A stop (an operator cancel, a lost claim) ends the walk at the next slice: nothing more is written, and the
//    pieces are dropped.
//
// The pieces of the result stay in this child until the core takes text in pieces; `walkInSlices` joins them for the
// settle call of today. The walk, the bound and the work count do not depend on that.
//
// A run whose end path does not go through the core's latch (a blocking run on the main thread, a test run, a seat
// isolate) uses the `whole` host: one bracket around the whole encode and read-back, as before.

import type { JsonText } from "../codec/json-text.ts";
import { writtenTextOf } from "../codec/writer.ts";
import { ResultPieces } from "../codec/end-path-pieces.ts";
import { SliceBuffer } from "../codec/slice-buffer.ts";
import { walkResult, type WalkRefused } from "../codec/end-path-writer.ts";
import type { BodyReturnedRecord, EndPathStepRecord } from "../native/child/addon.ts";
import type { Kind } from "../wire/kinds.ts";
import { ClientDefect } from "../thrown-errors.ts";
import type { LoopMarks } from "./run-table.ts";
import type { CancelCause } from "./runtime.ts";

/** The answer of the latch, as the adapter uses it. */
export type EndPathLatch =
  /** The body returned first; the result text has `resultBytesBound` bytes at most. */
  | { readonly kind: "latched"; readonly resultBytesBound: number }
  /** A stop came first with `cause`: no walk. */
  | { readonly kind: "alreadyStopped"; readonly cause: CancelCause }
  /** The run's end path does not go through the latch of the core: the `whole` host handles it. */
  | { readonly kind: "notSliced" };

/** What one slice of work found. */
export type EndPathProgress = { readonly kind: "continue" } | { readonly kind: "stopped"; readonly cause: CancelCause };

/** The calls that the sliced end path makes: the latch, the work of a slice, and the turn of the loop. */
export interface EndPathPort {
  latch(): EndPathLatch;
  work(units: number): EndPathProgress;
  turn(): Promise<void>;
}

/** How the end path of a run goes: the whole encode in one bracket, or in slices through a port. */
export type EndPathHost =
  | { readonly kind: "whole" }
  | { readonly kind: "sliced"; readonly port: EndPathPort };

/** The end path of a test run or a seat isolate: no latch, no slices. */
export const WHOLE_END_PATH: EndPathHost = Object.freeze({ kind: "whole" });

/** The calls of the addon that the port of a child makes. */
export interface EndPathNative {
  bodyReturned(runKey: bigint): BodyReturnedRecord;
  endPathWork(runKey: bigint, work: number): EndPathStepRecord;
}

/** One turn of the loop: a macrotask. */
export const loopTurn = (): Promise<void> =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });

/** The port of the run `runKey` on the addon. A call that the core answers with a run it does not know is a defect. */
export function addonEndPathPort(native: EndPathNative, runKey: bigint, turn: () => Promise<void>): EndPathPort {
  return {
    latch: () => {
      const answer = native.bodyReturned(runKey);

      switch (answer.kind) {
        case "latched":
          return { kind: "latched", resultBytesBound: answer.resultBytesBound };
        case "alreadyStopped":
          return { kind: "alreadyStopped", cause: answer.cause };
        case "notAnAsyncRun":
          return { kind: "notSliced" };
        case "unknownRun":
          throw new ClientDefect({ subject: "bodyReturned", rule: "the core does not know a run whose body returned" });
        default: {
          const unexpected: never = answer;

          throw new TypeError(`bodyReturned: an answer outside its type: ${String(unexpected)}`);
        }
      }
    },
    work: (units) => {
      const answer = native.endPathWork(runKey, units);

      switch (answer.kind) {
        case "continue":
          return { kind: "continue" };
        case "stopped":
          return { kind: "stopped", cause: answer.cause };
        case "notAnAsyncRun":
        case "unknownRun":
          throw new ClientDefect({ subject: "endPathWork", rule: `the core answers ${answer.kind} to the work of a latched end path` });
        default: {
          const unexpected: never = answer;

          throw new TypeError(`endPathWork: an answer outside its type: ${String(unexpected)}`);
        }
      }
    },
    turn,
  };
}

/** How the walk of a result in slices ended. */
export type SlicedEnd =
  | { readonly kind: "written"; readonly text: JsonText }
  | { readonly kind: "refused"; readonly refused: WalkRefused }
  | { readonly kind: "overBound" }
  | { readonly kind: "stopped"; readonly cause: CancelCause };

/** What the walk of a result needs. */
export type SlicedWalk = {
  readonly marks: LoopMarks;
  readonly port: EndPathPort;
  readonly kind: Kind;
  readonly value: unknown;
  /** The most bytes of text that the result may have. */
  readonly bound: number;
};

/**
 * Walk `walk.value` under `walk.kind` in slices. After the latch answered `latched`. Effects: the loop turns between
 * two slices; the work of each slice goes to the core. Throws what a user callback of the result kind throws, and a
 * defect of the port; the end-path bracket is closed then.
 */
export async function walkInSlices(walk: SlicedWalk): Promise<SlicedEnd> {
  const buffer = new SliceBuffer();
  const pieces = new ResultPieces(walk.bound);
  const steps = walkResult(walk.kind, walk.value, buffer);

  for (;;) {
    // One bracket per slice: it closes when `next` returns, before the loop turns.
    const step = walk.marks.endPath(() => steps.next());
    const slice = buffer.take();

    if (step.done && !step.value.ok) {
      const refusedProgress = walk.port.work(slice.work);

      return refusedProgress.kind === "stopped"
        ? { kind: "stopped", cause: refusedProgress.cause }
        : { kind: "refused", refused: step.value.error };
    }

    if (slice.text.length > 0 && pieces.append(slice.text).kind === "overBound") {
      return { kind: "overBound" };
    }

    const progress = walk.port.work(slice.work);

    if (progress.kind === "stopped") {
      return { kind: "stopped", cause: progress.cause };
    }

    if (step.done) {
      return { kind: "written", text: writtenTextOf(pieces.pieces) };
    }

    await walk.port.turn();
  }
}
