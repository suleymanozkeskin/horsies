// The mark of whose code the JavaScript loop runs now, in memory of the core (`HolderCell` of core `holder_cell.rs`, which
// states the words of the memory and the rule of their writer). The watch of the loop reads it on a thread of the core.
// A body is marked at each of its continuations, so a mark is a few writes of numbers and no call into the addon.

import type { NativeLoopHolderCell, NativeLoopOccupant } from "./bridge.ts";

/** Code of no run and of no wake-up. */
interface Nobody {
  readonly kind: "NOBODY";
}

/** Code of a run or of a wake-up, in the form that the memory takes: the code of its state, and its id as four numbers of
 * 32 bits, in the order of the digits. */
export interface MarkedOccupant {
  readonly kind: "OCCUPANT";
  readonly code: number;
  readonly firstWord: number;
  readonly secondWord: number;
  readonly thirdWord: number;
  readonly fourthWord: number;
}

/** Whose code the loop runs. */
export type LoopMark = Nobody | MarkedOccupant;

const NOBODY: Nobody = Object.freeze({ kind: "NOBODY" });

/** The value of a hexadecimal digit by its character code. The low four bits of `0` to `9` are the value, and those of `a`
 * to `f` are 9 below it. Pure. */
function valueOfDigit(code: number): number {
  return (code & 15) + (code >> 6) * 9;
}

/** The number of the four hexadecimal digits of `text` from `start`. Pure. */
function fourDigits(text: string, start: number): number {
  let number = 0;

  for (let place = start; place < start + 4; place += 1) {
    number = (number << 4) | valueOfDigit(text.charCodeAt(place));
  }

  return number;
}

/** The 32 bits of the four digits from `high` and the four from `low`, as an `Int32Array` holds them. Pure. */
function wordOf(text: string, high: number, low: number): number {
  return (fourDigits(text, high) << 16) | fourDigits(text, low);
}

/** The occupant with the state `code` and the id `text`, a UUID as the addon writes it: in lower case, with hyphens. It makes
 * no text of its own, because each call of a body reads one id. Pure. */
function markedOccupant(code: number, text: string): MarkedOccupant {
  return {
    kind: "OCCUPANT",
    code,
    firstWord: wordOf(text, 0, 4),
    secondWord: wordOf(text, 9, 14),
    thirdWord: wordOf(text, 19, 24),
    fourthWord: wordOf(text, 28, 32),
  };
}

/** The mark of the loop of this process. It is the one writer of its memory. */
export class LoopHolder {
  readonly #cell: NativeLoopHolderCell;
  readonly #words: Int32Array;
  /** The state without its code: it grows by one step for each new id, and comes round as a number of 32 bits. */
  #version = 0;
  /** Whose id the words have. */
  #written: LoopMark = NOBODY;
  #current: LoopMark = NOBODY;

  constructor(cell: NativeLoopHolderCell) {
    this.#cell = cell;
    this.#words = new Int32Array(cell.memory);
  }

  /** The mark of `occupant`. Writes nothing. */
  markOf(occupant: NativeLoopOccupant): MarkedOccupant {
    switch (occupant.kind) {
      case "taskRun":
        return markedOccupant(this.#cell.run, occupant.taskRunId);
      case "wakeUp":
        return markedOccupant(this.#cell.wakeUp, occupant.workflowRunId);
    }
  }

  /** Whose code the loop runs, as the last mark says. */
  get current(): LoopMark {
    return this.#current;
  }

  /** Marks that the loop runs code of `next` from now on, and gives whose code it ran before. */
  mark(next: LoopMark): LoopMark {
    const before = this.#current;

    if (next !== before) {
      this.#current = next;
      this.#write(next);
    }

    return before;
  }

  #write(mark: LoopMark): void {
    switch (mark.kind) {
      case "NOBODY":
        this.#writeState(this.#cell.noRun);

        return;
      case "OCCUPANT":
        if (mark !== this.#written) {
          this.#writeId(mark);
        }

        this.#writeState(mark.code);
    }
  }

  /** Each number goes with `Atomics.store`, in this order: a reader that sees a word of the new id then finds another state.
   * The bridge says why the store has an order in this memory, which is not a shared buffer (`HolderMemory`). */
  #writeId(occupant: MarkedOccupant): void {
    this.#version = (this.#version + this.#cell.versionStep) | 0;
    this.#writeState(this.#cell.beingWritten);
    Atomics.store(this.#words, 1, occupant.firstWord);
    Atomics.store(this.#words, 2, occupant.secondWord);
    Atomics.store(this.#words, 3, occupant.thirdWord);
    Atomics.store(this.#words, 4, occupant.fourthWord);
    this.#written = occupant;
  }

  #writeState(code: number): void {
    Atomics.store(this.#words, 0, this.#version + code);
  }
}
