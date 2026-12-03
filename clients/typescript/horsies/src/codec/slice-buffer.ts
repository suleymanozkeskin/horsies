// The account of one slice of the end path: the credits it spent, the text it wrote, and the work it did. The walker
// and the sliced reader spend into it and read `spent()` to know where a slice ends. The driver takes the slice after
// each `next()` of the walker.

import { END_SLICE_BYTES, END_SLICE_VALUES } from "./end-path-bounds.ts";

/** The text and the work of a finished slice. */
export type TakenSlice = { readonly text: string; readonly work: number };

/** The slice that runs. Effects: its own fields. */
export class SliceBuffer {
  #text = "";
  #credits = 0;
  #work = 0;

  /** Write `text` and spend `credits`; the text counts as work, and so does `values` (JSON values it holds). */
  write(text: string, credits: number, values: number): void {
    this.#text += text;
    this.#credits += credits;
    this.#work += text.length + values;
  }

  /** Write `text` that holds no value of its own (a bracket, a comma, a key). It costs no credit. */
  writeFraming(text: string): void {
    this.#text += text;
    this.#work += text.length;
  }

  /**
   * Write the opening bracket of a container and spend one credit for it. The credit stands for the CPU of opening the
   * container; it adds no work beyond the character.
   */
  writeOpening(text: string): void {
    this.#text += text;
    this.#credits += 1;
    this.#work += text.length;
  }

  /** Spend one credit for a member that the walk examined: it adds no text and no work. */
  spendExamined(): void {
    this.#credits += 1;
  }

  /** Whether the slice used its credits or its characters: the walker yields at its next safe point. */
  spent(): boolean {
    return this.#credits >= END_SLICE_VALUES || this.#text.length >= END_SLICE_BYTES;
  }

  /** Add `units` of work that wrote no text: a pass of the read-back that handled that many characters. */
  addWork(units: number): void {
    this.#work += units;
  }

  /** Give the slice and start the next one. */
  take(): TakenSlice {
    const slice = { text: this.#text, work: this.#work };

    this.#text = "";
    this.#credits = 0;
    this.#work = 0;

    return slice;
  }
}
