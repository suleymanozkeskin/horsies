// The text of one write, in pieces. The writer adds fragments (a bracket, a key, a scalar text, a chunk of a long
// string) and never joins them into one string, so a text of any length is written with no JavaScript string longer
// than one piece. The runtime's string limit (V8: 2^29 - 24 UTF-16 code units) does not bound the text.
//
// A fragment is never cut: the open piece closes before a fragment that would take it over `pieceCharacters`. A
// string longer than `pieceCharacters` is written in chunks of at most `pieceCharacters` characters
// (`appendStringText`), and each chunk escapes to at most 6 characters per character, so the longest fragment of a
// string is `6 x pieceCharacters + 2` characters (a whole short string adds its 2 quotes).

import { ClientDefect } from "../thrown-errors.ts";
import { ok, type Result } from "../wire/result.ts";
import { END_SLICE_BYTES } from "./end-path-bounds.ts";
import { pieceEnd } from "./end-path-pieces.ts";
import { type ScalarRefused, stringText } from "./scalar-text.ts";

/**
 * The fewest characters at which a piece closes: one surrogate pair, which a chunk of a long string never cuts. Under
 * it, a chunk would pass the bound, or make no progress at 0.
 */
export const MIN_PIECE_CHARACTERS = 2;

/** The text that one call builds, in pieces. Never shared between calls. Effects: its own fields. */
export class TextSink {
  readonly #pieceCharacters: number;
  #closed: string[] = [];
  #open = "";
  #length = 0;

  /**
   * A sink whose pieces close at `pieceCharacters` characters.
   *
   * Throws a `ClientDefect` for a `pieceCharacters` under `MIN_PIECE_CHARACTERS`.
   */
  constructor(pieceCharacters: number = END_SLICE_BYTES) {
    if (pieceCharacters < MIN_PIECE_CHARACTERS) {
      throw new ClientDefect({
        subject: "TextSink",
        rule: `a piece bound of ${String(pieceCharacters)} characters is under ${String(MIN_PIECE_CHARACTERS)}`,
      });
    }

    this.#pieceCharacters = pieceCharacters;
  }

  /** The characters at which a piece closes, and the most characters of one chunk of a long string. */
  get pieceCharacters(): number {
    return this.#pieceCharacters;
  }

  /** The characters written so far. */
  get length(): number {
    return this.#length;
  }

  /** Add `fragment` at the end. The open piece closes first when the fragment would take it over its bound. */
  append(fragment: string): void {
    if (this.#open.length > 0 && this.#open.length + fragment.length > this.#pieceCharacters) {
      this.#closed.push(this.#open);
      this.#open = "";
    }

    this.#open += fragment;
    this.#length += fragment.length;
  }

  /** Add each of `pieces` at the end, as a fragment. */
  appendPieces(pieces: readonly string[]): void {
    for (const piece of pieces) {
      this.append(piece);
    }
  }

  /** The pieces in order, none empty. The sink is empty after. */
  takePieces(): readonly string[] {
    const pieces = this.#closed;

    if (this.#open.length > 0) {
      pieces.push(this.#open);
    }

    this.#closed = [];
    this.#open = "";
    this.#length = 0;

    return pieces;
  }
}

const STRING_WRITTEN: Result<true, ScalarRefused> = Object.freeze(ok<true>(true));

/**
 * Write the stored text of the string `value` into `sink`: `stringText` of the whole string when it has at most
 * `sink.pieceCharacters` characters, else the same text in chunks that never cut a surrogate pair. A chunk escapes as
 * the whole string escapes it, so the text is the same. Fails with `LoneSurrogate`; the sink then holds a part of the
 * text, and the caller drops it.
 */
export function appendStringText(sink: TextSink, value: string): Result<true, ScalarRefused> {
  if (value.length <= sink.pieceCharacters) {
    const text = stringText(value);

    if (!text.ok) {
      return text;
    }

    sink.append(text.value);

    return STRING_WRITTEN;
  }

  sink.append('"');

  for (let start = 0; start < value.length; ) {
    const end = pieceEnd(value, start, sink.pieceCharacters);
    const chunk = stringText(value.slice(start, end));

    if (!chunk.ok) {
      return chunk;
    }

    sink.append(chunk.value.slice(1, -1));
    start = end;
  }

  sink.append('"');

  return STRING_WRITTEN;
}
