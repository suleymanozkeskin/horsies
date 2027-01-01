// Work on a value that can hold very many others, done in pieces.
//
// The encode and the read of a value run on the event loop of a body. In one step they would hold the loop for as long as the
// value is large: the other runs of the process stand still, and after 5 s the loop counts as blocked and its process is killed.
// So the walk over a value pauses after a few milliseconds, and the drivers here run it to its end.

import timers from "node:timers";

/** Work on a value that pauses at each `yield`, and returns a `T`. */
export type Pieces<T> = Generator<undefined, T, undefined>;

/** A walk pauses at the first look at the clock after this time. Engine tuning: a caller that lets its event loop turn at each
 * pause holds it for about this time. A smaller value gives more pauses, and the result of the walk is the same. */
const WALK_PAUSES_AFTER_MS = 5;

/** Parts between two looks at the clock. Engine tuning: a larger value makes a piece of parts that take long run past
 * `WALK_PAUSES_AFTER_MS`. */
const WALK_LOOKS_EVERY = 16;

/** The `setImmediate` of the runtime, not the global one: a body or the fake timers of a test runner can replace that, and the
 * timers of a body count as its own work. */
const nextTurn = timers.setImmediate;

/** What one walk over a value has done, and where it stops. The walk writes it. */
export class WalkWork {
  /** The most UTF-8 bytes that the JSON text of an encode may have. `undefined`: the walk stops at no size. */
  readonly limitBytes: number | undefined;
  /** Optional hook invoked once for each non-null object visited during a wire walk (e.g. graph binding check). */
  readonly onObject: ((value: object) => void) | undefined;
  /** A lower bound of the UTF-8 bytes of the text of the parts that an encode went over, each one with its separator. */
  textAtLeast = 0;
  #parts = 0;
  #pieceBegan = -1;

  constructor(limitBytes: number | undefined, onObject?: (value: object) => void) {
    this.limitBytes = limitBytes;
    this.onObject = onObject;
  }

  /** Counts one part, and answers whether the walk pauses now. */
  pausesAfterPart(): boolean {
    this.#parts += 1;

    if (this.#parts % WALK_LOOKS_EVERY !== 0) {
      return false;
    }

    const now = performance.now();

    if (this.#pieceBegan < 0) {
      this.#pieceBegan = now;

      return false;
    }

    return now - this.#pieceBegan >= WALK_PAUSES_AFTER_MS;
  }

  /** A new piece begins: the caller took the walk up again. */
  goesOn(): void {
    this.#pieceBegan = performance.now();
  }
}

/** Runs `pieces` to their end on this thread. `afterPiece` runs at each pause. */
export function atOnce<T>(pieces: Pieces<T>, afterPiece?: () => void): T {
  for (let step = pieces.next(); ; step = pieces.next()) {
    if (step.done === true) {
      return step.value;
    }

    afterPiece?.();
  }
}

/** `atOnce` on an event loop: at each pause the loop turns, so the other runs of the process go on. */
export async function inTurns<T>(pieces: Pieces<T>, afterPiece?: () => void): Promise<T> {
  for (let step = pieces.next(); ; step = pieces.next()) {
    if (step.done === true) {
      return step.value;
    }

    afterPiece?.();
    await aTurn();
  }
}

/**
 * `inTurns` for the work on a value that a body returned. Many bodies can return at once, and each piece holds the loop: so before
 * each next piece the bodies that wait to begin or to go on have their turns. `laterTurn` gives the turn behind them (`LoopTurns.later`).
 * `afterPiece` runs after each piece, and `laterTurn` runs it while the work waits: a run whose body returned must show progress.
 */
export async function inLaterTurns<T>(pieces: Pieces<T>, laterTurn: (showProgress?: () => void) => Promise<void>, afterPiece?: () => void): Promise<T> {
  for (let step = pieces.next(); ; step = pieces.next()) {
    if (step.done === true) {
      return step.value;
    }

    afterPiece?.();
    await laterTurn(afterPiece);
  }
}

function aTurn(): Promise<void> {
  return new Promise((resolve) => {
    nextTurn(resolve);
  });
}
