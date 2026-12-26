// The JSON text of a stored value: a strict reader and a writer that keep what `JSON.parse` and `JSON.stringify` lose.
//
// - An integer outside the safe range is a `bigint` (`JSON.parse` rounds it).
// - A float literal with an integral value (`7.0`, `1e2`, `-0.0`) is an `IntegralFloat`: the core reads `7.0` for an
//   integer as a refusal, and no `number` tells `7.0` from `7`.
// - An object with a key that JavaScript lists first (`"10"`, `"2"`) carries its key order under `KEY_ORDER`: a
//   `number`-like key moves to the front of `Object.keys`, and a stored map keeps the order of its text.
//
// The reader follows the strict read rule of the core (`core/src/core/codec/strict_read.rs`): no repeated key, no
// `NaN` or `Infinity`, no number outside the finite binary64 range, no lone surrogate escape, no data after the value.
// The depth and the integer length are bounds of the core; the reader and the writer take no bound of their own and
// use no recursion, so a deep text cannot overflow the stack.

import { HorsiesDefect } from "../defect.ts";
import { WalkWork, atOnce } from "./pieces.ts";
import type { Pieces } from "./pieces.ts";

/** The most levels of a stored JSON text: `STORED_JSON_NESTING_MAXIMUM`, the core `MAX_JSON_DEPTH`
 * (core/src/core/codec/strict_read.rs). */
export const MAX_STORED_JSON_DEPTH = 300;

/** The key order of an object that has a key which `Object.keys` would move: the keys in the order of the text. */
export const KEY_ORDER: unique symbol = Symbol("horsies.keyOrder");

/** A float literal whose value is a whole number: `7.0`, `1e2` or `-0.0`. It is no integer. */
export class IntegralFloat {
  readonly value: number;

  constructor(value: number) {
    this.value = value;
    Object.freeze(this);
  }
}

/** A JSON value in the form that the writer takes: a number is finite, an object is acyclic. */
export type WireValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | readonly WireValue[]
  | { readonly [key: string]: WireValue };

/** The answer of the reader: the parsed value, or the cause that the text is no strict JSON. */
export type JsonParse =
  | { readonly ok: true; readonly value: unknown }
  | { readonly ok: false; readonly message: string };

/** The keys of an object: first the keys of its text that it still has, in the order of the text (`KEY_ORDER`), then the
 * keys that came after the read. An object with no carried order gives the order of `Object.keys`. */
export function keysInTextOrder(object: object): readonly string[] {
  // SAFETY: the symbol is set only by `defineKeyOrder`, with an array of keys.
  const carried = (object as { readonly [KEY_ORDER]?: readonly string[] })[KEY_ORDER];
  const present = Object.keys(object);

  if (carried === undefined) {
    return present;
  }

  const inText = new Set(carried);
  const inObject = new Set(present);

  return [...carried.filter((key) => inObject.has(key)), ...present.filter((key) => !inText.has(key))];
}

/** Whether `Object.keys` lists this key before the keys that are no array index (`0..4294967294`). */
function movesInObjectKeys(key: string): boolean {
  const len = key.length;

  if (len === 0 || len > 10) {
    return false;
  }

  const first = key.charCodeAt(0);

  if (len === 1) {
    return first >= 0x30 && first <= 0x39;
  }

  if (first < 0x31 || first > 0x39) {
    return false;
  }

  for (let i = 1; i < len; i += 1) {
    const c = key.charCodeAt(i);

    if (c < 0x30 || c > 0x39) {
      return false;
    }
  }

  return len < 10 || Number(key) < 4_294_967_295;
}

/** Sets `key` as an own member (a key `__proto__` is a member, never the prototype). */
export function defineMember(target: Record<string, unknown>, key: string, value: unknown): void {
  if (key === "__proto__") {
    Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
  } else {
    target[key] = value;
  }
}

/** Records the key order of `object` beside its members, when `Object.keys` would list the keys in another order. */
export function defineKeyOrder(object: object, keys: readonly string[]): void {
  for (let i = 0; i < keys.length; i += 1) {
    const key = keys[i];

    if (key !== undefined && movesInObjectKeys(key)) {
      Object.defineProperty(object, KEY_ORDER, { value: Object.freeze([...keys]), enumerable: false });

      return;
    }
  }
}

class JsonRefused extends Error {}

/** The value of stored JSON text that the core wrote. A text that is no strict JSON is a defect of the store: it
 * throws `HorsiesDefect` with the subject. */
export function parseStoredJson(text: string, subject: string): unknown {
  const parsed = parseJsonText(text);

  if (!parsed.ok) {
    throw new HorsiesDefect(subject, `stored text is not strict JSON: ${parsed.message}`);
  }

  return parsed.value;
}

type ReadFrame =
  | { readonly kind: "ARRAY"; readonly items: unknown[] }
  | { readonly kind: "OBJECT"; readonly members: Record<string, unknown>; readonly keys: string[]; key: string | null };

const NUMBER_TEXT = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/uy;

const QUOTE = 0x22;
const BACKSLASH = 0x5c;
const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

/** The first character code that is no control character. */
const FIRST_PRINTABLE = 0x20;

function isHighSurrogate(unit: number): boolean {
  return unit >= 0xd800 && unit <= 0xdbff;
}

function isLowSurrogate(unit: number): boolean {
  return unit >= 0xdc00 && unit <= 0xdfff;
}

/** The number of a number literal: an integer as `number` (or `bigint` above the safe range), a float as `number` (or
 * an `IntegralFloat` for a whole value). */
function numberOfLiteral(literal: string): unknown {
  let isFloat = false;

  for (let i = 0; i < literal.length; i += 1) {
    const c = literal.charCodeAt(i);

    if (c === 0x2e || c === 0x65 || c === 0x45) {
      isFloat = true;
      break;
    }
  }

  if (!isFloat) {
    if (literal.length <= 15) {
      return Number(literal) + 0;
    }

    const integer = BigInt(literal);

    return integer >= MIN_SAFE_BIGINT && integer <= MAX_SAFE_BIGINT ? Number(integer) : integer;
  }

  const float = Number(literal);

  if (!Number.isFinite(float)) {
    throw new JsonRefused("JSON number is outside the finite binary64 range");
  }

  return Number.isInteger(float) ? new IntegralFloat(float) : float;
}

class Reader {
  position = 0;
  readonly text: string;

  constructor(text: string) {
    this.text = text;
  }

  skipSpace(): void {
    const text = this.text;
    const len = text.length;
    let pos = this.position;

    while (pos < len) {
      const c = text.charCodeAt(pos);

      if (c !== 0x20 && c !== 0x09 && c !== 0x0a && c !== 0x0d) {
        break;
      }

      pos += 1;
    }

    this.position = pos;
  }

  peek(): string {
    return this.text.charAt(this.position);
  }

  expect(literal: string): void {
    if (!this.text.startsWith(literal, this.position)) {
      throw new JsonRefused(`expected ${literal} at character ${this.position}`);
    }

    this.position += literal.length;
  }

  number(): unknown {
    NUMBER_TEXT.lastIndex = this.position;
    const match = NUMBER_TEXT.exec(this.text);

    if (match === null) {
      throw new JsonRefused(`not a JSON value at character ${this.position}`);
    }

    this.position += match[0].length;

    return numberOfLiteral(match[0]);
  }

  hex4(): number {
    const pos = this.position;

    if (pos + 4 > this.text.length) {
      throw new JsonRefused(`a bad \\u escape at character ${pos}`);
    }

    let value = 0;

    for (let i = 0; i < 4; i += 1) {
      const c = this.text.charCodeAt(pos + i);
      let digit: number;

      if (c >= 0x30 && c <= 0x39) {
        digit = c - 0x30;
      } else if (c >= 0x41 && c <= 0x46) {
        digit = c - 0x41 + 10;
      } else if (c >= 0x61 && c <= 0x66) {
        digit = c - 0x61 + 10;
      } else {
        throw new JsonRefused(`a bad \\u escape at character ${pos}`);
      }

      value = (value << 4) | digit;
    }

    this.position = pos + 4;

    return value;
  }

  /** Reads and validates the escape after a backslash. A bad escape and a lone surrogate are refused. */
  readEscape(): string {
    if (this.position >= this.text.length) {
      throw new JsonRefused(`a bad escape at character ${this.position}`);
    }

    const code = this.text.charCodeAt(this.position);

    this.position += 1;

    switch (code) {
      case 0x22:
        return '"';
      case 0x5c:
        return "\\";
      case 0x2f:
        return "/";
      case 0x62:
        return "\b";
      case 0x66:
        return "\f";
      case 0x6e:
        return "\n";
      case 0x72:
        return "\r";
      case 0x74:
        return "\t";
      case 0x75: {
        const unit = this.hex4();

        if (isLowSurrogate(unit)) {
          throw new JsonRefused("JSON string holds a lone surrogate");
        }

        if (!isHighSurrogate(unit)) {
          return String.fromCharCode(unit);
        }

        if (!this.text.startsWith("\\u", this.position)) {
          throw new JsonRefused("JSON string holds a lone surrogate");
        }

        this.position += 2;

        const low = this.hex4();

        if (!isLowSurrogate(low)) {
          throw new JsonRefused("JSON string holds a lone surrogate");
        }

        return String.fromCharCode(unit, low);
      }

      default:
        throw new JsonRefused(`a bad escape at character ${this.position - 1}`);
    }
  }

  /** Reads a strict JSON string directly without per-string `JSON.parse` calls. */
  string(): string {
    const text = this.text;
    const len = text.length;

    this.position += 1;

    let segStart = this.position;
    let parts: string[] | undefined;

    while (this.position < len) {
      const code = text.charCodeAt(this.position);

      if (code < FIRST_PRINTABLE) {
        throw new JsonRefused(`a control character in a string at character ${this.position}`);
      }

      if (code === QUOTE) {
        const end = this.position;

        this.position = end + 1;

        if (parts === undefined) {
          return text.slice(segStart, end);
        }

        if (end > segStart) {
          parts.push(text.slice(segStart, end));
        }

        return parts.join("");
      }

      if (code === BACKSLASH) {
        const bsPos = this.position;

        if (parts === undefined) {
          parts = [];
        }

        if (bsPos > segStart) {
          parts.push(text.slice(segStart, bsPos));
        }

        this.position = bsPos + 1;
        parts.push(this.readEscape());
        segStart = this.position;
        continue;
      }

      this.position += 1;
    }

    throw new JsonRefused("a string with no end");
  }
}

/** Reads a scalar or opens an array or object: the frame to push for a container, or the value of a scalar. */
function readValueStart(reader: Reader): { readonly frame: ReadFrame } | { readonly scalar: unknown } {
  reader.skipSpace();
  const letter = reader.peek();

  switch (letter) {
    case "[":
      reader.position += 1;

      return { frame: { kind: "ARRAY", items: [] } };
    case "{":
      reader.position += 1;

      return { frame: { kind: "OBJECT", members: {}, keys: [], key: null } };
    case '"':
      return { scalar: reader.string() };
    case "t":
      reader.expect("true");

      return { scalar: true };
    case "f":
      reader.expect("false");

      return { scalar: false };
    case "n":
      reader.expect("null");

      return { scalar: null };
    default:
      return { scalar: reader.number() };
  }
}

/** Reads the key and the colon of the next member of an object frame. */
function readMemberKey(reader: Reader, frame: Extract<ReadFrame, { kind: "OBJECT" }>): void {
  reader.skipSpace();

  if (reader.peek() !== '"') {
    throw new JsonRefused(`expected a member name at character ${reader.position}`);
  }

  const at = reader.position;
  const key = reader.string();

  if (Object.hasOwn(frame.members, key)) {
    throw new JsonRefused(`a repeated member name at character ${at}`);
  }

  reader.skipSpace();

  if (reader.peek() !== ":") {
    throw new JsonRefused(`expected : at character ${reader.position}`);
  }

  reader.position += 1;
  frame.key = key;
}

function finishedValue(frame: ReadFrame): unknown {
  switch (frame.kind) {
    case "ARRAY":
      return frame.items;
    case "OBJECT":
      defineKeyOrder(frame.members, frame.keys);

      return frame.members;
  }
}

function addValue(frame: ReadFrame, value: unknown): void {
  switch (frame.kind) {
    case "ARRAY":
      frame.items.push(value);

      return;
    case "OBJECT":
      if (frame.key === null) {
        throw new JsonRefused("a value with no member name");
      }

      defineMember(frame.members, frame.key, value);
      frame.keys.push(frame.key);
      frame.key = null;
  }
}

/** Moves past the separator after a value in `frame`. True when the container is closed. */
function closesAfterValue(reader: Reader, frame: ReadFrame): boolean {
  reader.skipSpace();
  const close = frame.kind === "ARRAY" ? "]" : "}";
  const letter = reader.peek();

  if (letter === close) {
    reader.position += 1;

    return true;
  }

  if (letter !== ",") {
    throw new JsonRefused(`expected , or ${close} at character ${reader.position}`);
  }

  reader.position += 1;

  return false;
}

/** True when the container closes right after its opening bracket. */
function closesAtOnce(reader: Reader, frame: ReadFrame): boolean {
  reader.skipSpace();
  const close = frame.kind === "ARRAY" ? "]" : "}";

  if (reader.peek() === close) {
    reader.position += 1;

    return true;
  }

  return false;
}

function* readDocument(text: string, work: WalkWork): Pieces<unknown> {
  if (text.length === 0) {
    throw new JsonRefused("the text is empty");
  }

  const reader = new Reader(text);
  const stack: ReadFrame[] = [];
  let value: unknown;

  for (;;) {
    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    const top = stack.at(-1);

    if (top?.kind === "OBJECT") {
      readMemberKey(reader, top);
    }

    const start = readValueStart(reader);

    if ("frame" in start) {
      if (closesAtOnce(reader, start.frame)) {
        value = finishedValue(start.frame);
      } else {
        stack.push(start.frame);
        continue;
      }
    } else {
      value = start.scalar;
    }

    for (;;) {
      const parent = stack.at(-1);

      if (parent === undefined) {
        reader.skipSpace();

        if (reader.position !== text.length) {
          throw new JsonRefused(`data after the value at character ${reader.position}`);
        }

        return value;
      }

      addValue(parent, value);

      if (!closesAfterValue(reader, parent)) {
        break;
      }

      stack.pop();
      value = finishedValue(parent);
    }
  }
}

/** Reads JSON text with the strict rule of the core. Pure. */
export function parseJsonText(text: string): JsonParse {
  return atOnce(parseJsonTextInPieces(text, new WalkWork(undefined)));
}

/** `parseJsonText` in pieces. */
export function* parseJsonTextInPieces(text: string, work: WalkWork): Pieces<JsonParse> {
  try {
    return { ok: true, value: yield* readDocument(text, work) };
  } catch (error) {
    if (error instanceof JsonRefused) {
      return { ok: false, message: error.message };
    }

    throw error;
  }
}

type WriteFrame =
  | { readonly kind: "ARRAY"; readonly items: readonly WireValue[]; index: number }
  | {
      readonly kind: "OBJECT";
      readonly members: { readonly [key: string]: WireValue };
      readonly keys: readonly string[];
      index: number;
    };

/** The text of a scalar. `-0` is the float text `-0.0`, as the other clients write it: `JSON.stringify` loses its sign. */
function scalarText(value: null | boolean | number | bigint | string): string {
  if (Object.is(value, -0)) {
    return "-0.0";
  }

  return typeof value === "bigint" ? value.toString() : JSON.stringify(value);
}

function frameOf(value: readonly WireValue[] | { readonly [key: string]: WireValue }): WriteFrame {
  if (Array.isArray(value)) {
    return { kind: "ARRAY", items: value, index: 0 };
  }

  // SAFETY: `Array.isArray` ruled out the array form.
  const members = value as { readonly [key: string]: WireValue };

  return { kind: "OBJECT", members, keys: keysInTextOrder(members), index: 0 };
}

/** Writes a JSON value as compact text. A `bigint` is written with its digits; an object is written in the order of
 * `keysInTextOrder`. The value must be acyclic. Pure. */
export function writeJsonText(value: WireValue): string {
  const text = atOnce(writeJsonTextInPieces(value, Number.MAX_SAFE_INTEGER, new WalkWork(undefined)));

  if (text === undefined) {
    throw new HorsiesDefect("writeJsonText", "the text of the value is past the longest string of the runtime");
  }

  return text;
}

/** The UTF-8 length of `text`, a part of a JSON text: it has no lone surrogate, as a stored value has none. Pure. */
function utf8Length(text: string): number {
  let length = text.length;

  for (let at = 0; at < text.length; at += 1) {
    const unit = text.charCodeAt(at);

    // One byte up to 0x7F, two up to 0x7FF, then three; a surrogate pair is two units and four bytes.
    if (unit > 0x7f) {
      length += unit > 0x7ff && (unit < 0xd800 || unit > 0xdfff) ? 2 : 1;
    }
  }

  return length;
}

/** The text of `scalar`, or `undefined` when it is longer than `maximum` units. A text whose escaped form is past the longest
 * string of the runtime makes `JSON.stringify` throw a `RangeError`: it is longer than every bound of a stored value. */
function scalarTextWithin(scalar: null | boolean | number | bigint | string, maximum: number): string | undefined {
  if (typeof scalar === "string" && scalar.length > maximum) {
    return undefined;
  }

  try {
    return scalarText(scalar);
  } catch (error) {
    if (error instanceof RangeError) {
      return undefined;
    }

    throw error;
  }
}

/** `writeJsonText` in pieces, but `undefined` as soon as the text is longer than `maximum` UTF-8 bytes, before its parts are
 * joined. The join of the parts is one piece. */
export function* writeJsonTextInPieces(value: WireValue, maximum: number, work: WalkWork): Pieces<string | undefined> {
  if (value === null || typeof value !== "object") {
    const text = scalarTextWithin(value, maximum);

    return text === undefined || utf8Length(text) > maximum ? undefined : text;
  }

  const parts: string[] = [];
  const stack: WriteFrame[] = [frameOf(value)];

  parts.push(Array.isArray(value) ? "[" : "{");
  let length = 1;

  /** Adds `part`; `false` when the text is then longer than `maximum`. */
  const add = (part: string): boolean => {
    parts.push(part);
    length += utf8Length(part);

    return length <= maximum;
  };

  while (stack.length > 0) {
    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    const frame = stack[stack.length - 1];

    if (frame === undefined) {
      break;
    }

    const count = frame.kind === "ARRAY" ? frame.items.length : frame.keys.length;

    if (frame.index >= count) {
      if (!add(frame.kind === "ARRAY" ? "]" : "}")) {
        return undefined;
      }

      stack.pop();
      continue;
    }

    if (frame.index > 0 && !add(",")) {
      return undefined;
    }

    let member: WireValue;

    if (frame.kind === "ARRAY") {
      // SAFETY: `frame.index` is below the length of the items.
      member = frame.items[frame.index] as WireValue;
    } else {
      // SAFETY: `frame.index` is below the number of keys, and each key names a member of `frame.members`.
      const key = frame.keys[frame.index] as string;

      const keyText = scalarTextWithin(key, maximum);

      if (keyText === undefined || !add(keyText) || !add(":")) {
        return undefined;
      }

      // SAFETY: the key names a member of `frame.members`.
      member = frame.members[key] as WireValue;
    }

    frame.index += 1;

    if (member === null || typeof member !== "object") {
      const text = scalarTextWithin(member, maximum);

      if (text === undefined || !add(text)) {
        return undefined;
      }

      continue;
    }

    if (!add(Array.isArray(member) ? "[" : "{")) {
      return undefined;
    }

    stack.push(frameOf(member));
  }

  return parts.join("");
}
