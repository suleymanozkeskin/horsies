// One start of a body for each turn of the event loop.
//
// The core can start many bodies while the loop is busy: a child has up to 1,000 seats. The runtime hands all of their calls over
// in one turn. The bodies would then hold the loop together for the sum of their times: timers, cancels and answers wait, and
// after 5 s the worker counts the loop as blocked and kills the child with every run in it. So a start waits here for a turn of
// its own.

/** What a start did: it started its body, or it found that the core had ended the call before. */
export type StartEnd = "STARTED" | "NOT_STARTED";

/** Starts one body. It never throws. */
export type BodyStart = () => StartEnd;

/** The `setImmediate` of the runtime: a body can replace the global one, and its timers count as its own work. */
const nextTurn = globalThis.setImmediate;

/** The starts of bodies on one event loop, in the order of their calls. A start that finds no other start in its turn runs at
 * once, so a body that comes alone waits for nothing. */
export class BodyStarts {
  /** The starts that wait for a turn. The core bounds them: each one is a pending call of its table. */
  readonly #waiting = new Set<BodyStart>();
  /** `TAKEN` from the start of a body until the next turn found no waiting start. */
  #turn: "FREE" | "TAKEN" = "FREE";

  /** Runs `start` now, or in a later turn behind the starts that wait. */
  add(start: BodyStart): void {
    if (this.#turn === "TAKEN") {
      this.#waiting.add(start);

      return;
    }

    this.#run(start);
  }

  /** Runs `start`. A started body takes the turn; a start that started nothing leaves it to the next one. */
  #run(start: BodyStart): StartEnd {
    this.#turn = "TAKEN";

    const end = start();

    switch (end) {
      case "STARTED":
        nextTurn(() => {
          this.#startNext();
        });

        return end;
      case "NOT_STARTED":
        this.#turn = "FREE";

        return end;
    }
  }

  #startNext(): void {
    this.#turn = "FREE";

    for (const start of this.#waiting) {
      this.#waiting.delete(start);

      if (this.#run(start) === "STARTED") {
        return;
      }
    }
  }
}
