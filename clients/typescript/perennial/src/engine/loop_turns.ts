// The turns of the event loop of this thread, for the code of the bodies that the core sets going.
//
// The core can start many bodies, and answer the calls of many bodies, while the loop is busy: a child has up to 1,000 seats.
// The runtime hands all of these over in one turn. The bodies would then hold the loop together for the sum of their times:
// timers, cancels and other answers wait, and after 5 s the worker counts the loop as blocked and kills the child with every run
// in it. So each start of a body, and each answer to a call of a body, waits here for a turn of its own.

import timers from "node:timers";

import { PerennialDefect } from "../defect.ts";

/** What a step did with its turn: it set a body going, or it found nothing to do. */
export type TurnUse = "TAKEN" | "NOT_TAKEN";

/** Sets one body going. It never throws. */
export type LoopStep = () => TurnUse;

/** The `setImmediate` of the runtime, not the global one: a body or the fake timers of a test runner can replace that, and the
 * timers of a body count as its own work. */
const nextTurn = timers.setImmediate;

/** The steps of one event loop, in the order in which they came. A step that finds no other step in its turn runs at once, so a
 * body that comes alone waits for nothing. */
export class LoopTurns {
  /** The steps that wait for a turn. The core bounds them: each one is a pending call of its table or an open call of a body. */
  readonly #waiting = new Set<LoopStep>();
  /** `TAKEN` from a step that took its turn until the next turn found no waiting step. */
  #turn: "FREE" | "TAKEN" = "FREE";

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

  /** Gives a promise of a later turn, behind the steps that wait now: for work in pieces, which holds the loop again and again.
   * A step that comes later waits behind it, so both the steps and the work go on. */
  later(): Promise<void> {
    if (this.#turn === "FREE") {
      this.#run(() => "TAKEN");
    }

    return new Promise((resolve) => {
      this.#waiting.add(() => {
        resolve();

        return "TAKEN";
      });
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

    for (const step of this.#waiting) {
      this.#waiting.delete(step);

      if (this.#run(step) === "TAKEN") {
        return;
      }
    }
  }
}
