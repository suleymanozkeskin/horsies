// The sliced walker: the writer of a returned result, in slices. It writes the same text as `encodeValue`, and it
// reads back each unit, so its text and its refusals are those of `encodeWithReadBack` (the differential test of
// `end-path-writer.test.ts` pins it).
//
// The walker is a generator. It yields at a safe point once the slice that runs is spent (`SliceBuffer.spent()`):
// between two items of an array, two entries of a record, two members of an object, and two chunks of a long string.
// The driver takes the slice after each `next()`, and the loop turns before it calls `next()` again. Between two
// slices, code of the run may change the value (the owner of the result is horsies from its return; the docs say so):
// an array that changed its length ends the walk (`ChangedWhileEncoding`); an object, a record and a string are read
// in one step, so a key is never written twice.
//
// Positions (`end-path-plan.ts`): plain leaves and walked containers are written by the walker; every other kind is a
// unit: one call of the writer for the value into a `TextSink`, then the read-back of its text (`readBackUnit`). The
// text of a unit stays in pieces: the read-back parses the pieces in place, writes the read value into a second sink,
// and compares the two texts piece by piece. No step joins the text of a unit into one string.

import { unreachable } from "../wire/unreachable.ts";
import type { ArrayKind, Kind, NullableKind, ObjectKind, RecordKind } from "../wire/kinds.ts";
import { STRING_KIND } from "../wire/kinds.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { END_SLICE_BYTES, END_SLICE_UNIT_WEIGHT } from "./end-path-bounds.ts";
import { classify } from "./end-path-plan.ts";
import { pieceEnd } from "./end-path-pieces.ts";
import { readTreeInSlices } from "./number-text.ts";
import { decodeNode } from "./reader.ts";
import { firstDifference, readBackChanged, readBackRefused } from "./read-back.ts";
import {
  encodeRefused,
  type EncodeRefusalKind,
  type EncodeRefused,
  entryPath,
  itemPath,
  memberPath,
  type ReadBackChanged,
  type ReadBackRefused,
  refusalText,
  ROOT_PATH,
} from "./refusal.ts";
import type { SliceBuffer } from "./slice-buffer.ts";
import { stringText } from "./scalar-text.ts";
import { isArray, isPlainObject, isString } from "./values.ts";
import { TextSink } from "./text-sink.ts";
import { enter, notContainer, writeKey, writtenPiecesOf, writeValue } from "./writer.ts";

/** A list that changed its length between two slices. `detail` names the rule, never a value. */
export type ChangedWhileEncoding = {
  readonly kind: "changedWhileEncoding";
  readonly path: string;
  readonly detail: string;
};

/** Why the walk of a result stops with no text. */
export type WalkRefused = EncodeRefused | ReadBackRefused | ReadBackChanged | ChangedWhileEncoding;

/** The outcome of a walk: the text is in the slices, or the first refusal. */
export type Walked = Result<true, WalkRefused>;

const WALKED: Walked = Object.freeze(ok<true>(true));

/** The depth of a value at the top: it is inside no array or object. */
const TOP_DEPTH = 0;

function refuse(kind: EncodeRefusalKind, path: string, detail: string): Walked {
  return err(encodeRefused(kind, path, detail));
}

function changed(path: string): Walked {
  return err(
    Object.freeze({
      kind: "changedWhileEncoding",
      path,
      detail: "the returned value changed while horsies encoded it",
    }),
  );
}

/** The text of `value` under `kind`, in slices: the generator yields at each end of a slice. Effects: `buffer`. */
export function* walkResult(kind: Kind, value: unknown, buffer: SliceBuffer): Generator<void, Walked> {
  return yield* walkNode(buffer, kind, value, ROOT_PATH, TOP_DEPTH);
}

function* walkNode(buffer: SliceBuffer, kind: Kind, value: unknown, path: string, depth: number): Generator<void, Walked> {
  if (value === undefined) {
    return refuse("ExplicitUndefined", path, "undefined is not a stored value; leave the key out");
  }

  const classified = classify(kind);

  switch (classified.position) {
    case "plainLeaf":
      return kind.node === "string" ? yield* walkString(buffer, value, path, depth) : walkWhole(buffer, kind, value, path, depth, 1);
    case "unit":
      return yield* walkUnit(buffer, classified.kind, value, path, depth);
    case "nullable":
      return yield* walkNullable(buffer, classified.kind, value, path, depth);
    case "array":
      return yield* walkArray(buffer, classified.kind, value, path, depth);
    case "record":
      return yield* walkRecord(buffer, classified.kind, value, path, depth);
    case "object":
      return yield* walkObject(buffer, classified.kind, value, path, depth);
    default:
      return unreachable(classified, "walkNode");
  }
}

/** A value that one call of the writer writes: its text, at `credits`. */
function walkWhole(buffer: SliceBuffer, kind: Kind, value: unknown, path: string, depth: number, credits: number): Walked {
  const sink = new TextSink();
  const written = writeValue(kind, value, path, depth, sink);

  if (!written.ok) {
    return written;
  }

  const length = sink.length;

  buffer.writePieces(sink.takePieces(), length, credits, 1);

  return WALKED;
}

/** A string: short ones in one call, a long one in chunks that never cut a surrogate pair. */
function* walkString(buffer: SliceBuffer, value: unknown, path: string, depth: number): Generator<void, Walked> {
  if (!isString(value) || value.length <= END_SLICE_BYTES) {
    return walkWhole(buffer, STRING_KIND, value, path, depth, 1);
  }

  buffer.write('"', 1, 1);
  let start = 0;

  while (start < value.length) {
    const end = pieceEnd(value, start, END_SLICE_BYTES);
    const escaped = stringText(value.slice(start, end));

    if (!escaped.ok) {
      return refuse(escaped.error.kind, path, escaped.error.detail);
    }

    buffer.writeFraming(escaped.value.slice(1, -1));
    start = end;

    // Each chunk is `END_SLICE_BYTES` characters of input: the slice is spent after it.
    if (start < value.length) {
      yield;
    }
  }

  buffer.writeFraming('"');

  return WALKED;
}

function* walkNullable(
  buffer: SliceBuffer,
  kind: NullableKind,
  value: unknown,
  path: string,
  depth: number,
): Generator<void, Walked> {
  if (value === null) {
    buffer.write("null", 1, 1);

    return WALKED;
  }

  return yield* walkNode(buffer, kind.inner, value, path, depth);
}

function* walkArray(buffer: SliceBuffer, kind: ArrayKind, value: unknown, path: string, depth: number): Generator<void, Walked> {
  if (!isArray(value)) {
    return notContainer(value, path, "an array");
  }

  const level = enter(depth, path);

  if (!level.ok) {
    return level;
  }

  const length = value.length;

  buffer.writeOpening("[");

  for (let index = 0; index < length; index += 1) {
    if (buffer.spent()) {
      yield;
    }

    if (value.length !== length) {
      return changed(path);
    }

    buffer.writeFraming(index > 0 ? "," : "");
    const written = yield* walkNode(buffer, kind.item, value[index], itemPath(path, index), level.value);

    if (!written.ok) {
      return written;
    }
  }

  if (value.length !== length) {
    return changed(path);
  }

  buffer.writeFraming("]");

  return WALKED;
}

function* walkRecord(buffer: SliceBuffer, kind: RecordKind, value: unknown, path: string, depth: number): Generator<void, Walked> {
  if (!isPlainObject(value)) {
    return notContainer(value, path, "an object");
  }

  const level = enter(depth, path);

  if (!level.ok) {
    return level;
  }

  // One call reads all keys, so a key is never written twice, whatever runs between the slices.
  const keys = Object.keys(value);
  const at = entryPath(path);

  buffer.writeOpening("{");

  for (const [index, key] of keys.entries()) {
    if (buffer.spent()) {
      yield;
    }

    const keySink = new TextSink();
    const keyWritten = writeKey(key, at, keySink);

    if (!keyWritten.ok) {
      return keyWritten;
    }

    buffer.writeFraming(index > 0 ? "," : "");

    for (const piece of keySink.takePieces()) {
      buffer.writeFraming(piece);
    }

    buffer.writeFraming(":");
    const written = yield* walkNode(buffer, kind.value, value[key], at, level.value);

    if (!written.ok) {
      return written;
    }
  }

  buffer.writeFraming("}");

  return WALKED;
}

function* walkObject(buffer: SliceBuffer, kind: ObjectKind, value: unknown, path: string, depth: number): Generator<void, Walked> {
  if (!isPlainObject(value)) {
    return notContainer(value, path, "an object");
  }

  for (const key of Object.keys(value)) {
    if (!kind.byName.has(key)) {
      return refuse("UnknownMember", entryPath(path), "a key that the type does not declare");
    }
  }

  const level = enter(depth, path);

  if (!level.ok) {
    return level;
  }

  buffer.writeOpening("{");
  let first = true;

  for (const member of kind.members) {
    if (buffer.spent()) {
      yield;
    }

    buffer.spendExamined();
    const at = memberPath(path, member.name);

    if (!Object.hasOwn(value, member.name)) {
      switch (member.presence.mode) {
        case "required":
          return refuse("MissingMember", at, "a required member is missing");
        case "optional":
        case "defaulted":
          // An absent member writes nothing and adds no work; it cost one credit above.
          continue;
        default:
          return unreachable(member.presence, "walkObject");
      }
    }

    buffer.writeFraming(`${first ? "" : ","}${JSON.stringify(member.name)}:`);
    first = false;
    const written = yield* walkNode(buffer, member.kind, value[member.name], at, level.value);

    if (!written.ok) {
      return written;
    }
  }

  buffer.writeFraming("}");

  return WALKED;
}

/** A unit: one call of the writer into a sink, then the read-back of its own text in pieces. */
function* walkUnit(buffer: SliceBuffer, kind: Kind, value: unknown, path: string, depth: number): Generator<void, Walked> {
  const sink = new TextSink();
  const written = writeValue(kind, value, path, depth, sink);

  if (!written.ok) {
    return written;
  }

  const length = sink.length;
  const pieces = sink.takePieces();

  if (length > END_SLICE_BYTES) {
    // The pass that wrote the text is a slice of its own.
    buffer.addWork(length);
    yield;
  }

  const readBack = yield* readBackUnit(buffer, kind, { pieces, length }, path, depth);

  if (!readBack.ok) {
    return readBack;
  }

  buffer.writePieces(pieces, length, END_SLICE_UNIT_WEIGHT, 1);

  return WALKED;
}

type ReadBackEnd = Result<true, ReadBackRefused | ReadBackChanged>;

/** The text of a unit that the writer built: its pieces, and its characters in all. */
type UnitText = { readonly pieces: readonly string[]; readonly length: number };

/**
 * The read-back of one unit on its own text: parse its pieces, decode the tree in the worker form and in the stored
 * form, write the stored value again into a second sink, and compare the two texts piece by piece. A text of more than
 * `END_SLICE_BYTES` is parsed and compared in slices, and the walker yields between the passes, so each pass adds its
 * work before the loop turns; a decode and a write of the unit are one call each. Every pass adds the characters it
 * handled to the work of the slice.
 */
function* readBackUnit(
  buffer: SliceBuffer,
  kind: Kind,
  text: UnitText,
  path: string,
  depth: number,
): Generator<void, ReadBackEnd> {
  const large = text.length > END_SLICE_BYTES;

  // Our own parse follows both slice bounds at any size; it yields only when one is reached.
  const tree = yield* readTreeInSlices(writtenPiecesOf(text.pieces), (characters) => {
    buffer.addWork(characters);
  });

  if (large) {
    yield;
  }

  const worker = decodeNode(kind, tree, path, depth, "worker");

  buffer.addWork(text.length);

  if (!worker.ok) {
    return err(readBackRefused(worker.error, path));
  }

  if (large) {
    yield;
  }

  const stored = decodeNode(kind, tree, path, depth, "stored");

  buffer.addWork(text.length);

  if (!stored.ok) {
    return err(readBackRefused(stored.error, path));
  }

  if (large) {
    yield;
  }

  const again = new TextSink();
  const rewritten = writeValue(kind, stored.value, path, depth, again);

  buffer.addWork(text.length);

  if (!rewritten.ok) {
    return err(readBackChanged(`the read value does not write again: ${refusalText(rewritten.error)}`, path));
  }

  if (large) {
    yield;
  }

  const compared = yield* comparePieces(buffer, text.pieces, again.takePieces(), large);

  switch (compared.kind) {
    case "same":
      return ok(true);
    case "differs":
      return err(readBackChanged(`the read value writes another text; first difference at offset ${compared.offset}`, path));
    default:
      return unreachable(compared, "readBackUnit");
  }
}

/** How two texts in pieces compare: the same, or different from `offset` on. */
type Compared = { readonly kind: "same" } | { readonly kind: "differs"; readonly offset: number };

const SAME: Compared = Object.freeze({ kind: "same" });

/** A place in a text in pieces. Effects: its own fields. */
class PieceCursor {
  readonly #pieces: readonly string[];
  #index = 0;
  #at = 0;

  constructor(pieces: readonly string[]) {
    this.#pieces = pieces;
    this.#settle();
  }

  /** The characters left in the piece at the place; 0 only at the end of the text. */
  available(): number {
    const piece = this.#pieces[this.#index];

    return piece === undefined ? 0 : piece.length - this.#at;
  }

  /** The next `count` characters, all in the piece at the place (`count` is at most `available()`). */
  take(count: number): string {
    const piece = this.#pieces[this.#index] ?? "";
    const text = piece.slice(this.#at, this.#at + count);

    this.#at += count;
    this.#settle();

    return text;
  }

  /** Move past the end of each piece that has no character left. Bounded by the count of pieces. */
  #settle(): void {
    while (this.#index < this.#pieces.length && this.#at >= (this.#pieces[this.#index]?.length ?? 0)) {
      this.#index += 1;
      this.#at = 0;
    }
  }
}

/**
 * Compare two texts in pieces, in chunks of at most `END_SLICE_BYTES` characters, with no join. When `large`, each
 * chunk adds its characters to the work of the slice, and the walker yields between two chunks.
 */
function* comparePieces(
  buffer: SliceBuffer,
  first: readonly string[],
  second: readonly string[],
  large: boolean,
): Generator<void, Compared> {
  const left = new PieceCursor(first);
  const right = new PieceCursor(second);
  let offset = 0;
  let inChunk = 0;

  for (;;) {
    const span = Math.min(left.available(), right.available(), END_SLICE_BYTES - inChunk);

    if (span > 0) {
      const leftText = left.take(span);
      const rightText = right.take(span);

      if (leftText !== rightText) {
        return { kind: "differs", offset: offset + firstDifference(leftText, rightText) };
      }

      offset += span;
      inChunk += span;
      continue;
    }

    if (large) {
      buffer.addWork(inChunk);
    }

    if (left.available() === 0 || right.available() === 0) {
      return left.available() === right.available() ? SAME : { kind: "differs", offset };
    }

    inChunk = 0;

    if (large) {
      yield;
    }
  }
}
