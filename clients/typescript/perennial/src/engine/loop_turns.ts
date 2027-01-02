// The turns of the event loop of this thread, for the code of the bodies that the core sets going.
//
// The core can start many bodies, and answer the calls of many bodies, while the loop is busy: a child has up to 1,000 seats.
// The runtime hands all of these over in one turn. The bodies would then hold the loop together for the sum of their times:
// timers, cancels and other answers wait, and after 5 s the worker counts the loop as blocked and kills the child with every run
// in it. So each start of a body, and each answer to a call of a body, waits here for a turn of its own.
//
// A turn that code of one run asks for goes to code of any run. So each later turn runs outside the async context of the code
// that asked for it: what one run keeps in an `AsyncLocalStorage` reaches no other run, and the marks of the loop name no run for
// code of another one (`loop_marks.ts`).

import { AsyncLocalStorage } from "node:async_hooks";
import timers from "node:timers";

import { PerennialDefect } from "../defect.ts";

/** What a step did with its turn: it set a body going, or it found nothing to do. */
export type TurnUse = "TAKEN" | "NOT_TAKEN";

/** Sets one body going. It never throws. */
export type LoopStep = () => TurnUse;

/** The `setImmediate` of the runtime, not the global one: a body or the fake timers of a test runner can replace that, and the
 * timers of a body count as its own work. */
const setNextTurn = timers.setImmediate;

/** Calls a function in the async context in which this module was loaded: no run has begun then. */
const outsideEachRun = AsyncLocalStorage.snapshot();

/** Runs `turn` in the next turn of the loop, outside each run. */
function nextTurn(turn: () => void): void {
  outsideEachRun(() => {
    setNextTurn(turn);
  });
}

/** While bodies wait for a turn, one piece of the work on returned values runs in this time. Engine tuning: a piece holds the loop
 * for about 5 ms, so all of this work together takes about a quarter of a busy loop. A smaller value ends large values sooner and
 * makes the bodies wait longer. The results are the same. It has a limit: many large values together take long on a loop that is full
 * all the time. 64 values of 100 ms take 26 s there, and a wake-up counts that wait. */
const PIECE_EACH_MS = 20;

/** How often the work that waits for its turn counts as progress. Engine tuning, below the second in which the core reports the
 * progress of an end path (`END_PROGRESS_INTERVAL`): a smaller value only makes more calls. */
const PROGRESS_EACH_MS = 250;

/** Work in pieces that waits for its next turn. */
interface WaitingPiece {
  readonly comes: () => void;
  readonly fails: (cause: unknown) => void;
  readonly showProgress: (() => void) | undefined;
}

/** The steps of one event loop, in the order in which they came. A step that finds no other step in its turn runs at once, so a
 * body that comes alone waits for nothing. */
export class LoopTurns {
  /** The steps that wait for a turn. The core bounds them: each one is a pending call of its table or an open call of a body. */
  readonly #waiting = new Set<LoopStep>();
  /** The work in pieces that waits for its next turn: at most one entry for each body that returned. */
  readonly #pieces = new Set<WaitingPiece>();
  #lastPieceAt = Number.NEGATIVE_INFINITY;
  #progressShownAt = 0;
  readonly #now: () => number;
  /** `TAKEN` from a step that took its turn until the next turn found no waiting step. */
  #turn: "FREE" | "TAKEN" = "FREE";

  /** `now` gives the time in ms. A test gives a clock of its own. */
  constructor(now: () => number = () => performance.now()) {
    this.#now = now;
  }

  /** Runs `step` now, or in a later turn behind the steps that wait. A step that waits already is a defect of the caller. */
  add(step: LoopStep): void {
    if (this.#turn === "TAKEN") {
      if (this.#waiting.has(step)) {
        throw new PerennialDefect("LoopTurns.add", "THE_STEP_WAITS_ALREADY");
      }

      this.#waiting.add(step);

      return;
    }

    this.#run(step);
  }

  /** Takes a turn for code that goes on after this call: `undefined` when the turn is free, else a promise of the turn. */
  take(): Promise<void> | undefined {
    if (this.#turn === "TAKEN") {
      return new Promise((resolve) => {
        this.#waiting.add(() => {
          resolve();

          return "TAKEN";
        });
      });
    }

    this.#run(() => "TAKEN");

    return undefined;
  }

  /** Gives a promise of a later turn for work in pieces, which holds the loop again and again. A piece goes after the bodies that
   * wait, but the work ends also when bodies come without end: one piece has its turn in each `PIECE_EACH_MS`. The work that waits
   * is served in its order. `showProgress` runs now and again until the turn comes: the loop goes on. */
  later(showProgress?: () => void): Promise<void> {
    if (this.#turn === "FREE") {
      this.#run(() => "TAKEN");
    }

    if (this.#pieces.size === 0) {
      this.#progressShownAt = this.#now();
    }

    return new Promise((resolve, reject) => {
      this.#pieces.add({ comes: resolve, fails: reject, showProgress });
    });
  }

  /** Runs `step`. When it takes the turn, the next step waits for the next one. */
  #run(step: LoopStep): TurnUse {
    this.#turn = "TAKEN";

    const use = step();

    switch (use) {
      case "TAKEN":
        nextTurn(() => {
          this.#runNext();
        });

        return use;
      case "NOT_TAKEN":
        this.#turn = "FREE";

        return use;
    }
  }

  #runNext(): void {
    this.#turn = "FREE";

    if (this.#pieces.size > 0) {
      const now = this.#now();

      this.#showProgress(now);

      if (now - this.#lastPieceAt >= PIECE_EACH_MS && this.#runPiece(now)) {
        return;
      }
    }

    for (const step of this.#waiting) {
      this.#waiting.delete(step);

      if (this.#run(step) === "TAKEN") {
        return;
      }
    }

    this.#runPiece(this.#now());
  }

  /** Gives the turn to the work that waits longest, when there is any. */
  #runPiece(now: number): boolean {
    for (const piece of this.#pieces) {
      this.#pieces.delete(piece);
      this.#lastPieceAt = now;
      this.#run(() => {
        piece.comes();

        return "TAKEN";
      });

      return true;
    }

    return false;
  }

  #showProgress(now: number): void {
    if (now - this.#progressShownAt < PROGRESS_EACH_MS) {
      return;
    }

    this.#progressShownAt = now;

    for (const piece of this.#pieces) {
      try {
        piece.showProgress?.();
      } catch (cause) {
        this.#pieces.delete(piece);
        piece.fails(cause);
      }
    }
  }
}
