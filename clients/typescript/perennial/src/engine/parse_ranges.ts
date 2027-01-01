// The parse of a long JSON text in ranges, with a pause after each one.
//
// `JSON.parse` cannot stop inside a text. So the core check gives split points: places between two members, and the long
// string values, each with the containers that are open there. The parse closes these containers after a range and opens
// them again before the next one, so each range is JSON text of its own. What a range adds to an open container then goes
// into the container that the ranges before it made.

import { defineMember } from "./json_text.ts";
import type { Pieces } from "./pieces.ts";

/** The words of the split record, as `core/model/src/core/codec/type_plan/parse_ranges.rs` writes them. */
const SPLIT_AT_COMMA = 0;
const OPEN_ARRAY = 0;
const OPEN_OBJECT_AT_MEMBER = 1;

const QUOTE_BYTES = 2;
const SHORT_ESCAPE_BYTES = 2;
const UNICODE_ESCAPE_BYTES = 6;

const COMMA = 0x2c;
const BACKSLASH = 0x5c;
const LOWER_U = 0x75;
const CONTINUATION_MASK = 0xc0;
const CONTINUATION = 0x80;

/** A slice of a string can begin with U+FEFF, which is a character of the value and no byte order mark. */
const RANGE_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** A container that is open at a split. `OBJECT_AT_MEMBER`: the split is inside the value of its member `key`. */
type OpenFrame =
  | { readonly kind: "ARRAY" }
  | { readonly kind: "OBJECT_AT_MEMBER"; readonly key: string }
  | { readonly kind: "OBJECT_BETWEEN_MEMBERS" };

const ARRAY_FRAME: OpenFrame = Object.freeze({ kind: "ARRAY" });
const OBJECT_FRAME: OpenFrame = Object.freeze({ kind: "OBJECT_BETWEEN_MEMBERS" });

/** One split. `AT_COMMA`: between two members. `AROUND_STRING`: the string literal from `start` to `end` is a range. */
type Split =
  | { readonly kind: "AT_COMMA"; readonly at: number; readonly frames: readonly OpenFrame[] }
  | { readonly kind: "AROUND_STRING"; readonly start: number; readonly end: number; readonly frames: readonly OpenFrame[] };

/** Sets a member that a text names. The key `__proto__` is a member like any other, never the prototype. */
export function setMember(target: Record<string, unknown>, key: string, value: unknown): void {
  if (key === "__proto__") {
    defineMember(target, key, value);
  } else {
    target[key] = value;
  }
}

/** Reads the splits of a check, one at a time, in the order of the text. */
class SplitReader {
  readonly #words: Uint32Array;
  readonly #keys: readonly string[];
  #at = 0;

  constructor(words: Uint32Array, keys: readonly string[]) {
    this.#words = words;
    this.#keys = keys;
  }

  get isAtEnd(): boolean {
    return this.#at >= this.#words.length;
  }

  next(): Split {
    if (this.#word() === SPLIT_AT_COMMA) {
      return { kind: "AT_COMMA", at: this.#word(), frames: this.#frames() };
    }

    return { kind: "AROUND_STRING", start: this.#word(), end: this.#word(), frames: this.#frames() };
  }

  #word(): number {
    // SAFETY: the core writes whole groups of words, and `isAtEnd` is read before each group.
    const word = this.#words[this.#at] as number;

    this.#at += 1;

    return word;
  }

  #frames(): readonly OpenFrame[] {
    return Array.from({ length: this.#word() }, () => this.#frame());
  }

  #frame(): OpenFrame {
    const kind = this.#word();

    if (kind === OPEN_ARRAY) {
      return ARRAY_FRAME;
    }

    if (kind === OPEN_OBJECT_AT_MEMBER) {
      // SAFETY: the core writes an index into the key table of the same check.
      return { kind: "OBJECT_AT_MEMBER", key: this.#keys[this.#word()] as string };
    }

    return OBJECT_FRAME;
  }
}

/** The text that opens `frames` again before a range. The range begins between two members of the innermost one. */
function openingText(frames: readonly OpenFrame[]): string {
  let text = "";

  for (const [depth, frame] of frames.entries()) {
    text += frame.kind === "ARRAY" ? "[" : "{";

    if (frame.kind === "OBJECT_AT_MEMBER" && depth < frames.length - 1) {
      text += `${JSON.stringify(frame.key)}:`;
    }
  }

  return text;
}

/** The text that completes a range before `split`: `null` stands for a string that is parsed alone. */
function closingText(split: Split): string {
  let text = split.kind === "AROUND_STRING" ? "null" : "";

  for (let depth = split.frames.length - 1; depth >= 0; depth -= 1) {
    // SAFETY: `depth` counts down inside the array.
    text += (split.frames[depth] as OpenFrame).kind === "ARRAY" ? "]" : "}";
  }

  return text;
}

/** The child of `container` that `frame` holds open: the last item of an array, the named member of an object. */
function openChild(container: unknown, frame: OpenFrame): unknown {
  if (frame.kind === "ARRAY") {
    // SAFETY: the core named this container an array.
    return (container as readonly unknown[]).at(-1);
  }

  // SAFETY: the core named this container an object. A frame that is not the innermost one has its key.
  return frame.kind === "OBJECT_AT_MEMBER" ? (container as Readonly<Record<string, unknown>>)[frame.key] : undefined;
}

/** The containers of `root` that are open at a split, from the outermost. */
function openContainers(root: unknown, frames: readonly OpenFrame[]): readonly unknown[] {
  const containers: unknown[] = [];
  let container = root;

  for (const frame of frames) {
    containers.push(container);
    container = openChild(container, frame);
  }

  return containers;
}

/** Moves what `parsed` holds into the containers that were open before its range. The first child of each opened container,
 * except the innermost one, is the part of a container that is open already. */
function addRange(containers: readonly unknown[], frames: readonly OpenFrame[], parsed: unknown): void {
  let part = parsed;

  for (const [depth, frame] of frames.entries()) {
    const isInnermost = depth === frames.length - 1;

    if (frame.kind === "ARRAY") {
      // SAFETY: `openingText` opened an array here.
      const items = part as readonly unknown[];
      // SAFETY: the core named the container at this depth an array.
      const target = containers[depth] as unknown[];

      for (let index = isInnermost ? 0 : 1; index < items.length; index += 1) {
        target.push(items[index]);
      }

      part = items[0];
      continue;
    }

    // SAFETY: `openingText` opened an object here.
    const members = part as Readonly<Record<string, unknown>>;
    // SAFETY: the core named the container at this depth an object.
    const target = containers[depth] as Record<string, unknown>;
    const holdsOpenPart = frame.kind === "OBJECT_AT_MEMBER" && !isInnermost;

    for (const key of Object.keys(members)) {
      if (!holdsOpenPart || key !== frame.key) {
        setMember(target, key, members[key]);
      }
    }

    part = holdsOpenPart ? members[frame.key] : undefined;
  }
}

/** Puts `text` in the place of the `null` that stood for it. */
function putString(container: unknown, frame: OpenFrame, text: string): void {
  if (frame.kind === "ARRAY") {
    // SAFETY: the core named this container an array, and its last item is the `null`.
    const items = container as unknown[];

    items[items.length - 1] = text;
  } else if (frame.kind === "OBJECT_AT_MEMBER") {
    // SAFETY: the core named this container an object.
    setMember(container as Record<string, unknown>, frame.key, text);
  }
}

/** Whether the backslash at `at` begins an escape: an even count of backslashes stands before it. */
function beginsEscape(bytes: Uint8Array, start: number, at: number): boolean {
  let first = at;

  while (first > start && bytes[first - 1] === BACKSLASH) {
    first -= 1;
  }

  return (at - first) % 2 === 0;
}

/** The end of the slice of a string that begins at `start`: at most `sliceBytes` on, inside no escape and no character. */
function sliceEnd(bytes: Uint8Array, start: number, end: number, sliceBytes: number): number {
  let cut = start + sliceBytes;

  if (cut >= end) {
    return end;
  }

  for (let at = cut - 1; at > cut - UNICODE_ESCAPE_BYTES && at >= start; at -= 1) {
    if (bytes[at] === BACKSLASH && beginsEscape(bytes, start, at)) {
      const escapeBytes = bytes[at + 1] === LOWER_U ? UNICODE_ESCAPE_BYTES : SHORT_ESCAPE_BYTES;

      if (at + escapeBytes > cut) {
        cut = at;
      }

      break;
    }
  }

  // SAFETY: `cut < end`, and the core checked that the bytes are UTF-8 text.
  while (((bytes[cut] as number) & CONTINUATION_MASK) === CONTINUATION) {
    cut -= 1;
  }

  return cut;
}

/** Parses the string literal from `start` to `end`, in slices when it is longer than one range. */
function* parseString(bytes: Uint8Array, start: number, end: number, rangeMaximum: number): Pieces<string> {
  const contentEnd = end - 1;
  let from = start + 1;
  let text = "";

  while (from < contentEnd) {
    if (text !== "") {
      yield;
    }

    const to = sliceEnd(bytes, from, contentEnd, rangeMaximum - QUOTE_BYTES);

    // SAFETY: the parse of a string literal is a string.
    text += JSON.parse(`"${RANGE_DECODER.decode(bytes.subarray(from, to))}"`) as string;
    from = to;
  }

  return text;
}

/** Where the member after the string that ends at `end` begins, or the end of the container of the string. */
function afterString(bytes: Uint8Array, end: number): number {
  let at = end;

  while (bytes[at] === 0x20 || bytes[at] === 0x09 || bytes[at] === 0x0a || bytes[at] === 0x0d) {
    at += 1;
  }

  return bytes[at] === COMMA ? at + 1 : at;
}

/** The value of the checked JSON text `bytes`, as `JSON.parse` gives it. `splits` and `keys` are of the check of the same
 * bytes, for ranges of at most `rangeMaximum` bytes. Pauses after each range. */
export function* parseInRanges(
  bytes: Uint8Array,
  splits: Uint32Array,
  keys: readonly string[],
  rangeMaximum: number,
): Pieces<unknown> {
  const reader = new SplitReader(splits, keys);
  let frames: readonly OpenFrame[] = [];
  let containers: readonly unknown[] = [];
  let root: unknown;
  let from = 0;

  const parseRange = (to: number, closing: string): void => {
    const text = `${openingText(frames)}${RANGE_DECODER.decode(bytes.subarray(from, to))}${closing}`;
    const parsed: unknown = JSON.parse(text);

    if (frames.length === 0) {
      root = parsed;
    } else {
      addRange(containers, frames, parsed);
    }
  };

  while (!reader.isAtEnd) {
    const split = reader.next();

    parseRange(split.kind === "AT_COMMA" ? split.at : split.start, closingText(split));
    ({ frames } = split);
    containers = openContainers(root, frames);
    yield;

    if (split.kind === "AT_COMMA") {
      from = split.at + 1;
      continue;
    }

    const text = yield* parseString(bytes, split.start, split.end, rangeMaximum);
    const innermost = frames.at(-1);

    if (innermost === undefined) {
      return text;
    }

    putString(containers.at(-1), innermost, text);
    from = afterString(bytes, split.end);
    yield;
  }

  parseRange(bytes.byteLength, "");

  return root;
}
