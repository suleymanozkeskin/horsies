// The text of an end path in pieces: the walker writes text per slice; the pieces go to the result blocks of the core
// one at a time, each of at most `END_SLICE_BYTES` bytes of UTF-8 and with no surrogate pair cut in two.

import { ClientDefect } from "../thrown-errors.ts";
import { END_SLICE_BYTES } from "./end-path-bounds.ts";

const HIGH_SURROGATE_FIRST = 0xd800;
const HIGH_SURROGATE_LAST = 0xdbff;
const LOW_SURROGATE_FIRST = 0xdc00;
const LOW_SURROGATE_LAST = 0xdfff;

function isHighSurrogate(code: number): boolean {
  return code >= HIGH_SURROGATE_FIRST && code <= HIGH_SURROGATE_LAST;
}

function isLowSurrogate(code: number): boolean {
  return code >= LOW_SURROGATE_FIRST && code <= LOW_SURROGATE_LAST;
}

/**
 * The end of the piece of `text` that starts at `start` and has `length` characters at most (`length` is at least 1):
 * no surrogate pair is cut. A piece that would end between the two halves of a pair ends before the pair; a piece of
 * one character that is the first half of a pair takes the whole pair, so it has 2 characters. Pure.
 */
export function pieceEnd(text: string, start: number, length: number): number {
  const end = Math.min(start + length, text.length);

  if (end < text.length && isHighSurrogate(text.charCodeAt(end - 1)) && isLowSurrogate(text.charCodeAt(end))) {
    return end - 1 > start ? end - 1 : end + 1;
  }

  return end;
}

/** The fewest bytes of one piece: one surrogate pair is 4 bytes of UTF-8, and a pair is never cut. */
export const MIN_PIECE_BYTES = 4;

/**
 * The pieces of `text`, each of at most `maxBytes` bytes of UTF-8 and none cutting a surrogate pair. A text of ASCII
 * gives pieces of `maxBytes` characters. Pure; the pieces joined are `text`.
 *
 * Throws a `ClientDefect` for a `maxBytes` under `MIN_PIECE_BYTES`: a pair would not fit in one piece.
 */
export function splitPieces(text: string, maxBytes: number = END_SLICE_BYTES): readonly string[] {
  if (maxBytes < MIN_PIECE_BYTES) {
    throw new ClientDefect({ subject: "splitPieces", rule: `a piece bound of ${String(maxBytes)} bytes is under ${String(MIN_PIECE_BYTES)}` });
  }

  const pieces: string[] = [];
  let start = 0;

  while (start < text.length) {
    let end = pieceEnd(text, start, maxBytes);
    let piece = text.slice(start, end);
    let bytes = Buffer.byteLength(piece, "utf8");

    // Each round keeps the share of the piece that fits, so the piece gets shorter. It ends at one character (at most
    // 3 bytes) or one surrogate pair (4 bytes), and both fit in `maxBytes`.
    while (bytes > maxBytes) {
      end = pieceEnd(text, start, Math.max(1, Math.floor(((end - start) * maxBytes) / bytes) - 1));
      piece = text.slice(start, end);
      bytes = Buffer.byteLength(piece, "utf8");
    }

    pieces.push(piece);
    start = end;
  }

  return pieces;
}
