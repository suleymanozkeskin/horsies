// The end path of a run in a seat isolate, as the isolate sees it: the calls that need the core go to the main thread
// as messages, because the isolate never loads the addon.
//
// 1. The latch: `latch` asks the main thread and waits for `latchAnswer`. The isolate encodes only after `latched`.
// 2. The pieces: `send` encodes one piece of the result text into an `ArrayBuffer` and moves it to the main thread in
//    the transfer list of the post (no copy, no structured clone of a string). At most `END_PIECES_IN_FLIGHT` pieces
//    are in transit; `send` waits for a `pieceAck` before it sends another. The main thread appends one piece to the
//    core for each turn of its loop. After a `pieceAck` of `overBound` nothing more goes.
// 3. The work: `work` adds the work of a slice and posts it at most `END_WORK_POSTS_PER_INTERVAL` times per
//    `END_PROGRESS_INTERVAL_MS`. The stop check reads the run's signal (the `cancel` message of the main thread aborts
//    it) and the stop that a `workAck` carried.
// 4. `drain` waits until every piece in transit is acknowledged, so the `result` of the run follows its last piece.
//
// One value of this class serves one run. Its answers come from the main thread through `SeatRuns`.

import { type EndPathAppend, type EndPathLatch, type EndPathProgress, type EndPathTransferPort } from "../child/end-path.ts";
import type { CancelCauseName } from "../native/child/addon.ts";
import { ClientDefect } from "../thrown-errors.ts";
import { unreachable } from "../wire/unreachable.ts";
import {
  END_PIECES_IN_FLIGHT,
  END_PROGRESS_INTERVAL_MS,
  END_WORK_POSTS_PER_INTERVAL,
  SEAT_PROTOCOL_VERSION,
  type SeatLatchAnswer,
  type SeatPieceAnswer,
  type SeatProgress,
  type SeatToMain,
} from "./protocol.ts";

/** The gap between two `work` posts of one run. */
export const END_WORK_POST_GAP_MS: number = END_PROGRESS_INTERVAL_MS / END_WORK_POSTS_PER_INTERVAL;

/** The most work that one `work` message carries: the core's count saturates there (a `u32` of the addon call). */
const WORK_MESSAGE_BOUND = 0xffff_ffff;

/** What the end path of a run needs from its isolate. */
export interface EndPathLink {
  /** Post `message` to the main thread; each buffer in `transfer` moves with it. */
  readonly post: (message: SeatToMain, transfer: readonly ArrayBuffer[]) => void;
  /** A monotonic clock, in milliseconds. */
  readonly clock: () => number;
  /** One turn of the isolate's loop. */
  readonly turn: () => Promise<void>;
  /** The cause of a stop that reached the run's signal, or `undefined` while none did. */
  readonly stopCause: () => CancelCauseName | undefined;
}

/** Whether the latch was asked, and the wait for its answer. */
type LatchState =
  | { readonly kind: "notAsked" }
  | { readonly kind: "asked"; readonly answer: PromiseWithResolvers<EndPathLatch> };

/** Whether the core still takes pieces. */
type Space = "open" | "overBound";

/** The stop that the main thread reported, if any. */
type ReportedStop = { readonly kind: "none" } | { readonly kind: "stopped"; readonly cause: CancelCauseName };

/** The wait for the next acknowledgement, if a call waits. */
type AckWait = { readonly kind: "nobody" } | { readonly kind: "waiting"; readonly resolve: () => void };

/** The work that no `work` message carried yet, and the time of the last `work` message. */
type WorkAccount = { readonly pending: number; readonly lastPostAt: number | undefined };

/** The end path of the run `runKey` in a seat isolate. */
export class SeatEndPath implements EndPathTransferPort {
  readonly #runKey: bigint;
  readonly #link: EndPathLink;
  readonly #encoder = new TextEncoder();
  #latch: LatchState = { kind: "notAsked" };
  #inFlight = 0;
  #space: Space = "open";
  #reportedStop: ReportedStop = { kind: "none" };
  #ackWait: AckWait = { kind: "nobody" };
  #work: WorkAccount = { pending: 0, lastPostAt: undefined };

  constructor(runKey: bigint, link: EndPathLink) {
    this.#runKey = runKey;
    this.#link = link;
  }

  latch(): Promise<EndPathLatch> {
    if (this.#latch.kind === "asked") {
      throw endPathDefect("the isolate asked for the latch twice in one run");
    }

    const answer = Promise.withResolvers<EndPathLatch>();

    this.#latch = { kind: "asked", answer };
    this.#link.post({ kind: "latch", protocol: SEAT_PROTOCOL_VERSION, runKey: this.#runKey }, NO_BUFFERS);

    return answer.promise;
  }

  async send(piece: string): Promise<EndPathAppend> {
    while (this.#inFlight >= END_PIECES_IN_FLIGHT && this.#space === "open") {
      await this.#nextAck();
    }

    if (this.#space === "overBound") {
      return { kind: "overBound" };
    }

    const bytes = this.#pieceBuffer(piece);

    this.#inFlight += 1;
    this.#link.post({ kind: "piece", protocol: SEAT_PROTOCOL_VERSION, runKey: this.#runKey, bytes }, [bytes]);

    return { kind: "appended" };
  }

  work(units: number): EndPathProgress {
    this.#work = { ...this.#work, pending: this.#work.pending + units };

    const stop = this.#stop();

    if (stop !== undefined) {
      return { kind: "stopped", cause: stop };
    }

    const now = this.#link.clock();
    const last = this.#work.lastPostAt;

    if (last === undefined || now - last >= END_WORK_POST_GAP_MS) {
      const carried = Math.min(this.#work.pending, WORK_MESSAGE_BOUND);

      this.#work = { pending: 0, lastPostAt: now };
      this.#link.post({ kind: "work", protocol: SEAT_PROTOCOL_VERSION, runKey: this.#runKey, units: carried }, NO_BUFFERS);
    }

    return { kind: "continue" };
  }

  turn(): Promise<void> {
    return this.#link.turn();
  }

  async drain(): Promise<EndPathAppend> {
    while (this.#inFlight > 0) {
      await this.#nextAck();
    }

    return this.#space === "overBound" ? { kind: "overBound" } : { kind: "appended" };
  }

  /** The main thread answered the latch. An answer to a latch that nobody asked is a defect. */
  latchAnswer(answer: SeatLatchAnswer): void {
    const state = this.#latch;

    if (state.kind !== "asked") {
      throw endPathDefect("the main thread answered a latch that the isolate did not ask for");
    }

    switch (answer.kind) {
      case "latched":
        state.answer.resolve({ kind: "latched" });

        return;
      case "alreadyStopped":
        state.answer.resolve({ kind: "alreadyStopped", cause: answer.cause });

        return;
      default:
        unreachable(answer, "SeatEndPath.latchAnswer");
    }
  }

  /** The main thread appended one piece. An acknowledgement with no piece in transit is a defect. */
  pieceAck(answer: SeatPieceAnswer): void {
    if (this.#inFlight === 0) {
      throw endPathDefect("the main thread acknowledged a piece that is not in transit");
    }

    this.#inFlight -= 1;

    if (answer === "overBound") {
      this.#space = "overBound";
    }

    const wait = this.#ackWait;

    this.#ackWait = { kind: "nobody" };

    if (wait.kind === "waiting") {
      wait.resolve();
    }
  }

  /** The main thread added the work and read the run's stop: a stop is kept. */
  workAck(progress: SeatProgress): void {
    switch (progress.kind) {
      case "continue":
        return;
      case "stopped":
        if (this.#reportedStop.kind === "none") {
          this.#reportedStop = { kind: "stopped", cause: progress.cause };
        }

        return;
      default:
        unreachable(progress, "SeatEndPath.workAck");
    }
  }

  /** The cause of the stop that the run knows: the main thread's report, else the run's signal. */
  #stop(): CancelCauseName | undefined {
    return this.#reportedStop.kind === "stopped" ? this.#reportedStop.cause : this.#link.stopCause();
  }

  /** Wait for the next `pieceAck`. One call waits at a time: `send` and `drain` run one after the other. */
  #nextAck(): Promise<void> {
    if (this.#ackWait.kind === "waiting") {
      throw endPathDefect("two calls of one run's end path wait for an acknowledgement at once");
    }

    const waited = Promise.withResolvers<void>();

    this.#ackWait = { kind: "waiting", resolve: waited.resolve };

    return waited.promise;
  }

  /** The bytes of `piece` as an `ArrayBuffer` of their own, ready to move. */
  #pieceBuffer(piece: string): ArrayBuffer {
    const bytes = this.#encoder.encode(piece);
    const buffer = bytes.buffer;

    return buffer instanceof ArrayBuffer && bytes.byteOffset === 0 && bytes.byteLength === buffer.byteLength
      ? buffer
      : bytes.slice().buffer;
  }
}

/** The transfer list of a post that moves no buffer. */
const NO_BUFFERS: readonly ArrayBuffer[] = Object.freeze([]);

function endPathDefect(rule: string): ClientDefect {
  return new ClientDefect({ subject: "seat end path", rule });
}
