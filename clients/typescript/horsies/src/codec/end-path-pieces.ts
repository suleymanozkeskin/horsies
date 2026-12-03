// The text of an end path in pieces: the walker writes text per slice; the pieces go to the result blocks of the core
// one at a time, each of at most `END_SLICE_BYTES` bytes of UTF-8 and with no surrogate pair cut in two.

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
 * The end of the piece of `text` that starts at `start` and has `length` characters at most: no surrogate pair is cut.
 * Pure.
 */
export function pieceEnd(text: string, start: number, length: number): number {
  const end = Math.min(start + length, text.length);

  if (end < text.length && end > start + 1 && isHighSurrogate(text.charCodeAt(end - 1)) && isLowSurrogate(text.charCodeAt(end))) {
    return end - 1;
  }

  return end;
}

/**
 * The pieces of `text`, each of at most `maxBytes` bytes of UTF-8 (at least 4: one surrogate pair) and none cutting a
 * surrogate pair. A text of ASCII gives pieces of `maxBytes` characters. Pure; the pieces joined are `text`.
 */
export function splitPieces(text: string, maxBytes: number = END_SLICE_BYTES): readonly string[] {
  const pieces: string[] = [];
  let start = 0;

  while (start < text.length) {
    let end = pieceEnd(text, start, maxBytes);
    let piece = text.slice(start, end);
    let bytes = Buffer.byteLength(piece, "utf8");

    // The shrink never loops for long: each round keeps the share of the piece that fits, and a piece of one
    // character has at most 3 bytes, and the bound is at least 4.
    while (bytes > maxBytes && end - start > 1) {
      end = pieceEnd(text, start, Math.max(1, Math.floor(((end - start) * maxBytes) / bytes) - 1));
      piece = text.slice(start, end);
      bytes = Buffer.byteLength(piece, "utf8");
    }

    pieces.push(piece);
    start = end;
  }

  return pieces;
}
