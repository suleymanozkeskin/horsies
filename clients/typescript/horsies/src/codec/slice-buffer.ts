// The account of one slice of the end path: the credits it spent, the text it wrote, and the work it did. The walker
// and the sliced reader spend into it and read `spent()` to know where a slice ends. The driver takes the slice after
// each `next()` of the walker. The text of a slice is kept in pieces (`TextSink`), never joined.

import { END_SLICE_BYTES, END_SLICE_VALUES } from "./end-path-bounds.ts";
import { TextSink } from "./text-sink.ts";

/** The text of a finished slice, in pieces, and its work. */
export type TakenSlice = { readonly pieces: readonly string[]; readonly work: number };

/** The slice that runs. Effects: its own fields. */
export class SliceBuffer {
  readonly #sink = new TextSink();
  #credits = 0;
  #work = 0;

  /** Write `text` and spend `credits`; the text counts as work, and so does `values` (JSON values it holds). */
  write(text: string, credits: number, values: number): void {
    this.#sink.append(text);
    this.#credits += credits;
    this.#work += text.length + values;
  }

  /**
   * Write the text of a unit, in `pieces` of `length` characters in all, and spend `credits`; the text counts as work,
   * and so does `values`.
   */
  writePieces(pieces: readonly string[], length: number, credits: number, values: number): void {
    this.#sink.appendPieces(pieces);
    this.#credits += credits;
    this.#work += length + values;
  }

  /** Write `text` that holds no value of its own (a bracket, a comma, a key). It costs no credit. */
  writeFraming(text: string): void {
    this.#sink.append(text);
    this.#work += text.length;
  }

  /**
   * Write the opening bracket of a container and spend one credit for it. The credit stands for the CPU of opening the
   * container; it adds no work beyond the character.
   */
  writeOpening(text: string): void {
    this.#sink.append(text);
    this.#credits += 1;
    this.#work += text.length;
  }

  /** Spend one credit for a member that the walk examined: it adds no text and no work. */
  spendExamined(): void {
    this.#credits += 1;
  }

  /** Whether the slice used its credits or its characters: the walker yields at its next safe point. */
  spent(): boolean {
    return this.#credits >= END_SLICE_VALUES || this.#sink.length >= END_SLICE_BYTES;
  }

  /** Add `units` of work that wrote no text: a pass of the read-back that handled that many characters. */
  addWork(units: number): void {
    this.#work += units;
  }

  /** Give the slice and start the next one. */
  take(): TakenSlice {
    const slice = { pieces: this.#sink.takePieces(), work: this.#work };

    this.#credits = 0;
    this.#work = 0;

    return slice;
  }
}
