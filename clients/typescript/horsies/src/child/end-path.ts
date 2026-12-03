// The end path of a returned result in a shared async child: the walk of the result in slices, with the loop turning
// between two slices.
//
// 1. The latch (`EndPathPort.latch`): the core decides in one step between the return and a stop that came first. A
//    stop that came first (`alreadyStopped`) means no walk: what the body returned is dropped, as today.
// 2. Each slice is one call of the walker, inside one end-path bracket of the loop marks, closed before the loop turns
//    (a bracket that is open at a turn ends the child as a defect). After the slice: its text goes to the result
//    blocks of the core in pieces of at most `END_SLICE_BYTES` bytes, in the same bracket. The addon transcodes each
//    piece into a Rust string and copies its bytes into the blocks. A result over the bound of a result stops here:
//    the core keeps nothing and ends the run with its own error. The work of the slice goes to the core with one
//    `endPathWork` call, which also reads the run's stop. Then the loop turns once (`EndPathPort.turn`), and the next
//    slice starts.
// 3. A stop (an operator cancel, a lost claim) ends the walk at the next slice: nothing more is written, and the run
//    settles with another outcome, which drops the pieces.
//
// The text of the result is never joined in JavaScript, also the text of a unit (a conversion, a checked kind, a lazy
// kind): the walker keeps it in pieces (`TextSink`), so the runtime's string limit does not bound a result.
//
// A blocking run of the core (`BLOCKING` body form) goes through the same port: the addon hands the latch and the work
// to the run's seat thread in the core, and a latch that answers `latched` opens the run's result blocks, as for an
// async run.
//
// A seat isolate of a `SHARED_THREAD` child walks in the same slices and sends the pieces of the text to the main
// thread by transfer (`EndPathTransferPort`): the isolate asks for the latch through the main thread and waits for the
// answer before it encodes; each piece is an `ArrayBuffer` that moves with no copy; at most `END_PIECES_IN_FLIGHT`
// pieces are in transit, and the isolate waits for an acknowledgement before it sends more; its work goes to the main
// thread at most twice per `END_PROGRESS_INTERVAL`, and the stop check reads what the main thread and the run's signal
// say. The main thread appends the pieces to the core, one for each turn of its loop (`seats/pool.ts`).
//
// A test run (`implementation.run`) uses the same walk through a port that keeps the pieces in JavaScript
// (`testing/run.ts`). The `whole` host encodes the whole result in one bracket, with no latch and no slices.

import { splitPieces } from "../codec/end-path-pieces.ts";
import { SliceBuffer, type TakenSlice } from "../codec/slice-buffer.ts";
import { walkResult, type WalkRefused } from "../codec/end-path-writer.ts";
import type { BodyReturnedRecord, EndPathStepRecord, ResultAppend } from "../native/child/addon.ts";
import type { Kind } from "../wire/kinds.ts";
import { ClientDefect, CoreDefect } from "../thrown-errors.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { LoopMarks } from "./run-table.ts";
import type { CancelCause } from "./runtime.ts";

/** The answer of the latch, as the adapter uses it. */
export type EndPathLatch =
  /** The body returned first. */
  | { readonly kind: "latched" }
  /** A stop came first with `cause`: no walk. */
  | { readonly kind: "alreadyStopped"; readonly cause: CancelCause };

/** What one slice of work found. */
export type EndPathProgress = { readonly kind: "continue" } | { readonly kind: "stopped"; readonly cause: CancelCause };

/** What the append of one piece of the result text found. */
export type EndPathAppend = { readonly kind: "appended" } | { readonly kind: "overBound" };

/** The calls that the sliced end path makes: the latch, a piece of the result text, the work of a slice, and the turn. */
export interface EndPathPort {
  latch(): EndPathLatch;
  /** Append one piece of the result text, of at most `END_SLICE_BYTES` bytes, to the run's result blocks. */
  append(piece: string): EndPathAppend;
  work(units: number): EndPathProgress;
  turn(): Promise<void>;
}

/**
 * The calls that the end path of a seat isolate makes. The isolate has no addon: the main thread makes each call on
 * the core, and the answer comes back as a message, so the latch and the pieces are awaited.
 */
export interface EndPathTransferPort {
  /** Ask the main thread for the latch and wait for the answer. */
  latch(): Promise<EndPathLatch>;
  /**
   * Send one piece of the result text, of at most `END_SLICE_BYTES` bytes, by transfer. Waits while
   * `END_PIECES_IN_FLIGHT` pieces are in transit. `overBound` once the core kept a piece out: nothing more goes.
   */
  send(piece: string): Promise<EndPathAppend>;
  /** Add the work of a slice; the answer reads the stop. The work reaches the main thread at most twice per interval. */
  work(units: number): EndPathProgress;
  turn(): Promise<void>;
  /** Wait until every piece in transit is acknowledged. `overBound` when the core kept one of them out. */
  drain(): Promise<EndPathAppend>;
}

/**
 * How the end path of a run goes: the whole encode in one bracket, in slices through a port, or in slices with the
 * pieces sent to the main thread by transfer.
 */
export type EndPathHost =
  | { readonly kind: "whole" }
  | { readonly kind: "sliced"; readonly port: EndPathPort }
  | { readonly kind: "transferred"; readonly port: EndPathTransferPort };

/** The end path with no latch and no slices: the whole encode and read-back in one bracket. */
export const WHOLE_END_PATH: EndPathHost = Object.freeze({ kind: "whole" });

/** The calls of the addon that the port of a child makes. */
export interface EndPathNative {
  bodyReturned(runKey: bigint): BodyReturnedRecord;
  endPathWork(runKey: bigint, work: number): EndPathStepRecord;
  appendResultPiece(runKey: bigint, text: string): ResultAppend;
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
          return { kind: "latched" };
        case "alreadyStopped":
          return { kind: "alreadyStopped", cause: answer.cause };
        case "unknownRun":
          throw new ClientDefect({ subject: "bodyReturned", rule: "the core does not know a run whose body returned" });
        default: {
          const unexpected: never = answer;

          throw new TypeError(`bodyReturned: an answer outside its type: ${String(unexpected)}`);
        }
      }
    },
    append: (piece) => {
      const answer = native.appendResultPiece(runKey, piece);

      switch (answer) {
        case "appended":
          return { kind: "appended" };
        case "overBound":
          return { kind: "overBound" };
        case "notLatched":
        case "unknownRun":
          throw new ClientDefect({ subject: "appendResultPiece", rule: `the core answers ${answer} to a piece of a latched end path` });
        default: {
          const unexpected: never = answer;

          throw new TypeError(`appendResultPiece: an answer outside its type: ${String(unexpected)}`);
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

/**
 * How the walk of a result in slices ended. After `written` and after `overBound` the run settles with its result
 * blocks (`settleBodyBlocks`): the core holds the text, or the over-bound ending of it.
 */
export type SlicedEnd =
  | { readonly kind: "written" }
  | { readonly kind: "refused"; readonly refused: WalkRefused }
  | { readonly kind: "overBound" }
  | { readonly kind: "stopped"; readonly cause: CancelCause };

/** What the walk of a result needs. */
export type SlicedWalk = {
  readonly marks: LoopMarks;
  readonly port: EndPathPort;
  readonly kind: Kind;
  readonly value: unknown;
};

/**
 * Walk `walk.value` under `walk.kind` in slices. After the latch answered `latched`. Effects: the loop turns between
 * two slices; the work of each slice goes to the core. Throws what a user callback of the result kind throws, and a
 * defect of the port; the end-path bracket is closed then.
 */
export async function walkInSlices(walk: SlicedWalk): Promise<SlicedEnd> {
  const buffer = new SliceBuffer();
  const steps = walkResult(walk.kind, walk.value, buffer);

  for (;;) {
    // One bracket per slice: the step of the walker and the copy of its text into the core. It closes before the loop
    // turns.
    const done = walk.marks.endPath(() => sliceDone(walk.port, steps, buffer));

    if (done.step.done && !done.step.value.ok) {
      const refusedProgress = walk.port.work(done.slice.work);

      return refusedProgress.kind === "stopped"
        ? { kind: "stopped", cause: refusedProgress.cause }
        : { kind: "refused", refused: done.step.value.error };
    }

    if (done.append.kind === "overBound") {
      return { kind: "overBound" };
    }

    const progress = walk.port.work(done.slice.work);

    if (progress.kind === "stopped") {
      return { kind: "stopped", cause: progress.cause };
    }

    if (done.step.done) {
      return { kind: "written" };
    }

    await walk.port.turn();
  }
}

/** What the walk of a result needs when its pieces go to the main thread by transfer. */
export type TransferredWalk = {
  readonly port: EndPathTransferPort;
  readonly kind: Kind;
  readonly value: unknown;
};

/**
 * Walk `walk.value` under `walk.kind` in slices and send each slice's text by transfer, in pieces of at most
 * `END_SLICE_BYTES` bytes with no surrogate pair cut. After the latch answered `latched`. Effects: the loop turns between
 * two slices; the pieces and the work of each slice go to the main thread. Every exit waits until the pieces in
 * transit are acknowledged, so the run's result follows its last piece. Throws what a user callback of the result kind
 * throws, after the pieces in transit are acknowledged. A defect of the port (a `CoreDefect`) leaves the walk at once. If
 * the wait after a user throw fails with a defect, that defect is thrown and its text names the user's error too.
 */
export async function walkTransferred(walk: TransferredWalk): Promise<SlicedEnd> {
  let end: SlicedEnd;

  try {
    end = await transferredSlices(walk);
  } catch (thrown) {
    if (thrown instanceof CoreDefect) {
      throw thrown;
    }

    await drainAfterUserThrow(walk.port, thrown instanceof Error ? thrown.message : String(thrown));

    throw thrown;
  }

  const drained = await walk.port.drain();

  return end.kind === "written" && drained.kind === "overBound" ? { kind: "overBound" } : end;
}

/**
 * Wait for the pieces in transit after the walk threw `userError`. Returns when they are acknowledged. If the wait
 * fails with a defect, the defect wins (a defect crashes loud) and its text names `userError`.
 */
async function drainAfterUserThrow(port: EndPathTransferPort, userError: string): Promise<void> {
  try {
    await port.drain();
  } catch (drainFailure) {
    if (!(drainFailure instanceof CoreDefect)) {
      throw drainFailure;
    }

    throw new ClientDefect({
      subject: "seat end path",
      rule: `the wait for the pieces in transit failed (${drainFailure.message}) after the walk of the result threw (${userError})`,
    });
  }
}

async function transferredSlices(walk: TransferredWalk): Promise<SlicedEnd> {
  const buffer = new SliceBuffer();
  const steps = walkResult(walk.kind, walk.value, buffer);

  for (;;) {
    const step = steps.next();
    const slice = buffer.take();

    if (step.done && !step.value.ok) {
      const refusedProgress = walk.port.work(slice.work);

      return refusedProgress.kind === "stopped"
        ? { kind: "stopped", cause: refusedProgress.cause }
        : { kind: "refused", refused: step.value.error };
    }

    for (const text of slice.pieces) {
      for (const piece of splitPieces(text)) {
        if ((await walk.port.send(piece)).kind === "overBound") {
          return { kind: "overBound" };
        }
      }
    }

    const progress = walk.port.work(slice.work);

    switch (progress.kind) {
      case "stopped":
        return { kind: "stopped", cause: progress.cause };
      case "continue":
        break;
      default:
        return unreachable(progress, "transferredSlices");
    }

    if (step.done) {
      return { kind: "written" };
    }

    await walk.port.turn();
  }
}

/** The result of one slice of the walk: the step of the walker, its text and work, and the copy of the text. */
type SliceDone = {
  readonly step: ReturnType<ReturnType<typeof walkResult>["next"]>;
  readonly slice: TakenSlice;
  readonly append: EndPathAppend;
};

/**
 * Run one step of the walker, take the slice that it wrote, and append the slice's text to the result blocks of the
 * core in pieces of at most `END_SLICE_BYTES` bytes with no surrogate pair cut. A refused walk appends nothing. Stops at
 * the first piece that the core keeps out. Effects: the buffer; the run's result blocks.
 */
function sliceDone(port: EndPathPort, steps: ReturnType<typeof walkResult>, buffer: SliceBuffer): SliceDone {
  const step = steps.next();
  const slice = buffer.take();
  const refused = step.done === true && !step.value.ok;

  return { step, slice, append: refused ? APPENDED : appendSlice(port, slice.pieces) };
}

const APPENDED: EndPathAppend = Object.freeze({ kind: "appended" });

/** Append the text of a slice, `texts`, in pieces of at most `END_SLICE_BYTES` bytes. Stops at the first piece kept out. */
function appendSlice(port: EndPathPort, texts: readonly string[]): EndPathAppend {
  for (const text of texts) {
    for (const piece of splitPieces(text)) {
      const appended = port.append(piece);

      switch (appended.kind) {
        case "appended":
          break;
        case "overBound":
          return appended;
        default:
          return unreachable(appended, "appendSlice");
      }
    }
  }

  return APPENDED;
}
