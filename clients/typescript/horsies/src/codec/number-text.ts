// The reader of a JSON text that keeps what the declared type needs from each number text.
//
// `JSON.parse` gives one `number` for `7` and `7.0`, and rounds an integer outside the safe range. The typed decode
// must refuse `7.0` under `h.int()` and keep every digit under `h.bigint()`, so this reader builds a tree in which:
// - an integer text in the safe range is a `number` (`-0` becomes `0`, as Python's `int`);
// - an integer text outside the safe range is a `bigint`, with every digit;
// - a float text (`.`, `e` or `E`) with a non-integral value is a `number`;
// - a float text with an integral value (`7.0`, `1e+16`, `-0.0`) is an `IntegralFloat`.
//
// Precondition: the text is a `JsonText`, or `JsonPieces` whose joined text is one (see `json-text.ts`). A text that is
// not JSON, or deeper than the core's bound, is a defect of the path that made it: the reader throws a `TypeError`.
// The reader does not look for repeated keys (the last one wins) or lone surrogate escapes: the core refuses them
// first.
//
// The reader reads pieces in place, through a window: the characters from its place to the end of the last piece it
// took. It takes the next piece only when a step needs more characters than the window holds (a word, a number, an
// escape, or the end of the window), so the text is never one string.

import { MAX_JSON_DEPTH } from "../_catalog/codec_bounds.ts";
import { END_SLICE_BYTES, END_SLICE_VALUES } from "./end-path-bounds.ts";
import { unreachable } from "../wire/unreachable.ts";
import { type JsonPieces, type JsonText, piecesOfJsonText } from "./json-text.ts";

/** A float text whose value is an integer: `h.float()` takes `value`, `h.int()` refuses it. */
export class IntegralFloat {
  readonly value: number;

  constructor(value: number) {
    this.value = value;
    Object.freeze(this);
  }
}

/** A JSON object of the tree: no prototype, so a key `__proto__` is an own member like any other. */
export type TreeObject = { readonly [key: string]: TreeValue };

/** A JSON value with the number facts of its text. */
export type TreeValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | IntegralFloat
  | readonly TreeValue[]
  | TreeObject;

const NUMBER_TEXT = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
const HEX_DIGITS = /^[0-9a-fA-F]{4}$/;

const SPACE = 32;
const LINE_FEED = 10;
const CARRIAGE_RETURN = 13;
const TAB = 9;
const QUOTE = 34;
const BACKSLASH = 92;
const SLASH = 47;
const COMMA = 44;
const COLON = 58;
const OPEN_BRACE = 123;
const CLOSE_BRACE = 125;
const OPEN_BRACKET = 91;
const CLOSE_BRACKET = 93;
const LOWER_B = 98;
const LOWER_F = 102;
const LOWER_N = 110;
const LOWER_R = 114;
const LOWER_T = 116;
const LOWER_U = 117;
const DOT = 46;
const MINUS = 45;
const PLUS = 43;
const DIGIT_ZERO = 48;
const DIGIT_NINE = 57;
const LOWER_E = 101;
const UPPER_E = 69;
const UNICODE_ESCAPE_LENGTH = 6;
const SHORT_ESCAPE_LENGTH = 2;

/** The tree of `text`. Throws a `TypeError` when the text is not JSON (a defect; see the file comment). Pure. */
export function readTree(text: JsonText): TreeValue {
  return readTreeOfPieces(piecesOfJsonText(text));
}

/** The tree of the text in `text`, read across its pieces: the tree of `readTree` of the joined text. Pure. */
export function readTreeOfPieces(text: JsonPieces): TreeValue {
  const reader = new TreeReader(text.pieces);
  const value = reader.value(0);

  reader.skipSpace();

  if (!reader.reachedEnd()) {
    reader.fail("data after the value");
  }

  return value;
}

/** An open container of the sliced reader: an array with its items, or an object with the key that waits for a value. */
type OpenContainer =
  | { readonly kind: "array"; readonly items: TreeValue[] }
  | { readonly kind: "object"; readonly object: Record<string, TreeValue>; key: string };

/** What the sliced reader does next: read a value, or give a finished value to the container that holds it. */
type ReadStep =
  | { readonly kind: "readValue" }
  | { readonly kind: "readKey" }
  | { readonly kind: "scanString"; readonly role: StringRole; readonly scan: StringScan }
  | { readonly kind: "finished"; readonly value: TreeValue };

/** What a string literal of the sliced reader is: a value, or the key of the object on top of the stack. */
type StringRole = "value" | "key";

/** A string literal that the sliced reader scans in parts: the text built so far. The reader's place is the scan's. */
type StringScan = { built: string };

/**
 * The tree of `text`, read in slices: the same tree as `readTree`, with an explicit stack in place of recursion. It
 * yields after it read `END_SLICE_BYTES` characters (also inside one long string or key) or `END_SLICE_VALUES` values,
 * whichever comes first; `addWork` gets the characters read since the last yield, before each yield and at the end.
 * Precondition and failure as `readTree`. Pure but for `addWork`.
 */
export function* readTreeInSlices(text: JsonPieces, addWork: (characters: number) => void): Generator<void, TreeValue> {
  const reader = new TreeReader(text.pieces);
  const stack: OpenContainer[] = [];
  let step: ReadStep = { kind: "readValue" };
  let sliceStart = 0;
  let sliceValues = 0;

  for (;;) {
    switch (step.kind) {
      case "readValue":
        step = reader.readValueStart(stack);
        break;
      case "readKey":
        step = reader.beginKey();
        break;
      case "scanString":
        step = reader.scanStep(stack, step, Math.max(1, END_SLICE_BYTES - (reader.offset() - sliceStart)));
        break;
      case "finished":
        step = reader.attach(stack, step.value);
        break;
      default:
        return unreachable(step, "readTreeInSlices");
    }

    if (step.kind === "finished") {
      sliceValues += 1;

      if (stack.length === 0) {
        reader.skipSpace();

        if (!reader.reachedEnd()) {
          reader.fail("data after the value");
        }

        addWork(reader.offset() - sliceStart);

        return step.value;
      }
    }

    if (sliceValues >= END_SLICE_VALUES || reader.offset() - sliceStart >= END_SLICE_BYTES) {
      addWork(reader.offset() - sliceStart);
      sliceStart = reader.offset();
      sliceValues = 0;

      yield;
    }
  }
}

/** Whether a tree value is an array. Pure. */
export function isTreeArray(node: TreeValue): node is readonly TreeValue[] {
  return Array.isArray(node);
}

/** Whether a tree value is an object. Pure. */
export function isTreeObject(node: TreeValue): node is TreeObject {
  return typeof node === "object" && node !== null && !Array.isArray(node) && !(node instanceof IntegralFloat);
}

/** Whether a number text is an integer text: no `.`, `e` or `E`. Pure. */
export function isIntegerText(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    const code = text.charCodeAt(index);

    if (code === DOT || code === LOWER_E || code === UPPER_E) {
      return false;
    }
  }

  return true;
}

/** The tree value of one number text. Pure. */
export function numberNode(text: string): number | bigint | IntegralFloat {
  const parsed = Number(text);

  if (isIntegerText(text)) {
    if (Number.isSafeInteger(parsed)) {
      return parsed === 0 ? 0 : parsed;
    }

    return BigInt(text);
  }

  return Number.isInteger(parsed) ? new IntegralFloat(parsed) : parsed;
}

/** The members of `node` except `key`, as a tree object with no prototype. Pure. */
export function treeObjectWithout(node: TreeObject, key: string): TreeObject {
  const kept = newTreeObject();

  for (const [name, value] of Object.entries(node)) {
    if (name !== key) {
      kept[name] = value;
    }
  }

  return kept;
}

function newTreeObject(): Record<string, TreeValue> {
  // SAFETY: `Object.create(null)` returns an empty object with no prototype; it has no member until one is set.
  return Object.create(null) as Record<string, TreeValue>;
}

/** Whether `code` can be a character of a number text. */
function isNumberCharacter(code: number): boolean {
  const digit = code >= DIGIT_ZERO && code <= DIGIT_NINE;

  return digit || code === MINUS || code === PLUS || code === DOT || code === LOWER_E || code === UPPER_E;
}

/**
 * One pass over one text in pieces. `text` is the window and `at` the offset of the next character in it; the window
 * starts at `base` in the whole text.
 */
class TreeReader {
  readonly #pieces: readonly string[];
  /** The index of the first piece that the window has not taken. */
  #next = 1;
  /** The offset in the whole text of the first character of the window. */
  #base = 0;
  text: string;
  at = 0;

  constructor(pieces: readonly string[]) {
    this.#pieces = pieces;
    this.text = pieces[0] ?? "";
  }

  /** The offset of the next character in the whole text. */
  offset(): number {
    return this.#base + this.at;
  }

  /** Whether every character was read. It may take an empty piece, which moves nothing. */
  reachedEnd(): boolean {
    return this.at >= this.text.length && !this.#grow();
  }

  /**
   * Drop the characters before `at` from the window and add the next piece that has characters. False when no piece
   * with characters is left; the window is unchanged then. Bounded by the count of pieces.
   */
  #grow(): boolean {
    while (this.#next < this.#pieces.length) {
      const piece = this.#pieces[this.#next] ?? "";

      this.#next += 1;

      if (piece.length > 0) {
        this.#base += this.at;
        this.text = this.text.slice(this.at) + piece;
        this.at = 0;

        return true;
      }
    }

    return false;
  }

  /** Make the window hold `count` characters from `at`, or every character that is left. */
  #ensure(count: number): void {
    let grown = true;

    while (grown && this.text.length - this.at < count) {
      grown = this.#grow();
    }
  }

  /** Make the window hold the number characters from `at` and the character after them, or every character left. */
  #ensureNumberText(): void {
    let end = this.at;

    for (;;) {
      while (end < this.text.length && isNumberCharacter(this.text.charCodeAt(end))) {
        end += 1;
      }

      const reached = end - this.at;

      if (end < this.text.length || !this.#grow()) {
        return;
      }

      end = this.at + reached;
    }
  }

  fail(cause: string): never {
    throw new TypeError(
      `readTree: the JsonText is not JSON at offset ${this.offset()} (${cause}); ` +
        "the path that made it skipped the core's strict read rule",
    );
  }

  skipSpace(): void {
    for (;;) {
      let code = this.text.charCodeAt(this.at);

      while (code === SPACE || code === LINE_FEED || code === CARRIAGE_RETURN || code === TAB) {
        this.at += 1;
        code = this.text.charCodeAt(this.at);
      }

      if (this.at < this.text.length || !this.#grow()) {
        return;
      }
    }
  }

  /**
   * The sliced reader's first step on a value: a scalar is a finished value; a container opens (an empty one is a
   * finished value) and the next step reads its first value.
   */
  readValueStart(stack: OpenContainer[]): ReadStep {
    this.skipSpace();

    switch (this.text.charCodeAt(this.at)) {
      case OPEN_BRACE:
        return this.openObject(stack);
      case OPEN_BRACKET:
        return this.openArray(stack);
      case QUOTE:
        return { kind: "scanString", role: "value", scan: this.beginString() };
      case LOWER_T:
        return { kind: "finished", value: this.word("true", true) };
      case LOWER_F:
        return { kind: "finished", value: this.word("false", false) };
      case LOWER_N:
        return { kind: "finished", value: this.word("null", null) };
      default:
        return { kind: "finished", value: this.number() };
    }
  }

  private openArray(stack: OpenContainer[]): ReadStep {
    this.enter(stack.length);
    this.at += 1;
    this.skipSpace();

    if (this.text.charCodeAt(this.at) === CLOSE_BRACKET) {
      this.at += 1;

      return { kind: "finished", value: [] };
    }

    stack.push({ kind: "array", items: [] });

    return { kind: "readValue" };
  }

  private openObject(stack: OpenContainer[]): ReadStep {
    this.enter(stack.length);
    this.at += 1;
    this.skipSpace();

    if (this.text.charCodeAt(this.at) === CLOSE_BRACE) {
      this.at += 1;

      return { kind: "finished", value: newTreeObject() };
    }

    stack.push({ kind: "object", object: newTreeObject(), key: "" });

    return { kind: "readKey" };
  }

  /**
   * Give `value` to the container on top of the stack, then read the separator: a comma opens the next value of the
   * container; its closing character finishes the container, which is the next value to give.
   */
  attach(stack: OpenContainer[], value: TreeValue): ReadStep {
    const top = stack.at(-1);

    if (top === undefined) {
      return { kind: "finished", value };
    }

    switch (top.kind) {
      case "array":
        top.items.push(value);
        break;
      case "object":
        top.object[top.key] = value;
        break;
      default:
        return this.fail("an open container outside its type");
    }

    this.skipSpace();
    const code = this.text.charCodeAt(this.at);

    this.at += 1;

    if (code === COMMA) {
      return { kind: top.kind === "object" ? "readKey" : "readValue" };
    }

    if (code === (top.kind === "array" ? CLOSE_BRACKET : CLOSE_BRACE)) {
      stack.pop();

      return { kind: "finished", value: top.kind === "array" ? top.items : top.object };
    }

    return this.fail(
      top.kind === "array" ? "an array without a comma or a closing bracket" : "an object without a comma or a closing brace",
    );
  }

  value(depth: number): TreeValue {
    this.skipSpace();

    switch (this.text.charCodeAt(this.at)) {
      case OPEN_BRACE:
        return this.object(this.enter(depth));
      case OPEN_BRACKET:
        return this.array(this.enter(depth));
      case QUOTE:
        return this.string();
      case LOWER_T:
        return this.word("true", true);
      case LOWER_F:
        return this.word("false", false);
      case LOWER_N:
        return this.word("null", null);
      default:
        return this.number();
    }
  }

  enter(depth: number): number {
    if (depth + 1 > MAX_JSON_DEPTH) {
      this.fail(`more than ${MAX_JSON_DEPTH} levels`);
    }

    return depth + 1;
  }

  word(word: string, value: boolean | null): boolean | null {
    this.#ensure(word.length);

    if (!this.text.startsWith(word, this.at)) {
      this.fail("an unknown word");
    }

    this.at += word.length;

    return value;
  }

  number(): number | bigint | IntegralFloat {
    this.#ensureNumberText();
    NUMBER_TEXT.lastIndex = this.at;
    const match = NUMBER_TEXT.exec(this.text);

    if (match === null) {
      this.fail("not a value");
    }

    this.at += match[0].length;

    return numberNode(match[0]);
  }

  string(): string {
    const scan = this.beginString();

    this.scanChunk(scan, Number.POSITIVE_INFINITY);

    return scan.built;
  }

  /** A scan of the string literal whose opening quote is at `at`: the reader moves past the quote. */
  beginString(): StringScan {
    this.at += 1;

    return { built: "" };
  }

  /** The key that the sliced reader starts on: the object on top of the stack waits for it. */
  beginKey(): ReadStep {
    this.skipSpace();

    if (this.text.charCodeAt(this.at) !== QUOTE) {
      this.fail("an object key that is not a string");
    }

    return { kind: "scanString", role: "key", scan: this.beginString() };
  }

  /** Scan up to `limit` characters of a string literal; the step after it: the same scan, or the finished string. */
  scanStep(stack: OpenContainer[], step: Extract<ReadStep, { kind: "scanString" }>, limit: number): ReadStep {
    if (!this.scanChunk(step.scan, limit)) {
      return step;
    }

    switch (step.role) {
      case "value":
        return { kind: "finished", value: step.scan.built };
      case "key":
        return this.keyScanned(stack, step.scan.built);
      default:
        return unreachable(step.role, "scanStep");
    }
  }

  private keyScanned(stack: OpenContainer[], key: string): ReadStep {
    const top = stack.at(-1);

    if (top === undefined || top.kind !== "object") {
      return this.fail("a key outside an object");
    }

    this.skipSpace();

    if (this.text.charCodeAt(this.at) !== COLON) {
      this.fail("an object key without a colon");
    }

    this.at += 1;
    top.key = key;

    return { kind: "readValue" };
  }

  /**
   * Scan at most `limit` characters of the literal from `at`. True when the closing quote was read: `this.at` is after
   * it and `scan.built` is the string. False when the limit came first: `this.at` is the offset reached and `scan` keeps
   * the text for the next call. The window takes the next piece when fewer than one escape of characters is left in
   * it, so an escape is never cut.
   */
  scanChunk(scan: StringScan, limit: number): boolean {
    let left = limit;

    for (;;) {
      this.#ensure(UNICODE_ESCAPE_LENGTH);
      const text = this.text;
      const holdsRest = text.length - this.at < UNICODE_ESCAPE_LENGTH;
      const windowStop = holdsRest ? Number.POSITIVE_INFINITY : text.length - UNICODE_ESCAPE_LENGTH + 1;
      const stop = Math.min(windowStop, this.at + left);
      let at = this.at;
      let start = at;
      let built = scan.built;

      while (at < stop) {
        const code = text.charCodeAt(at);

        if (code === QUOTE) {
          scan.built = built + text.slice(start, at);
          this.at = at + 1;

          return true;
        }

        if (code === BACKSLASH) {
          built += text.slice(start, at) + this.escape(at);
          at += text.charCodeAt(at + 1) === LOWER_U ? UNICODE_ESCAPE_LENGTH : SHORT_ESCAPE_LENGTH;
          start = at;
          continue;
        }

        // A control character, or the end of the text (`NaN`).
        if (!(code >= SPACE)) {
          this.at = at;
          this.fail("an unterminated string or a control character");
        }

        at += 1;
      }

      scan.built = built + text.slice(start, at);
      left -= at - this.at;
      this.at = at;

      if (left <= 0) {
        return false;
      }
    }
  }

  escape(at: number): string {
    switch (this.text.charCodeAt(at + 1)) {
      case QUOTE:
        return '"';
      case BACKSLASH:
        return "\\";
      case SLASH:
        return "/";
      case LOWER_B:
        return "\b";
      case LOWER_F:
        return "\f";
      case LOWER_N:
        return "\n";
      case LOWER_R:
        return "\r";
      case LOWER_T:
        return "\t";
      case LOWER_U:
        return this.unicodeEscape(at);
      default:
        this.at = at;

        return this.fail("an unknown escape");
    }
  }

  unicodeEscape(at: number): string {
    const hex = this.text.slice(at + SHORT_ESCAPE_LENGTH, at + UNICODE_ESCAPE_LENGTH);

    if (!HEX_DIGITS.test(hex)) {
      this.at = at;
      this.fail("a \\u escape without four hex digits");
    }

    return String.fromCharCode(Number.parseInt(hex, 16));
  }

  array(depth: number): TreeValue[] {
    const items: TreeValue[] = [];

    this.at += 1;
    this.skipSpace();

    if (this.text.charCodeAt(this.at) === CLOSE_BRACKET) {
      this.at += 1;

      return items;
    }

    for (;;) {
      items.push(this.value(depth));
      this.skipSpace();
      const code = this.text.charCodeAt(this.at);

      this.at += 1;

      if (code === CLOSE_BRACKET) {
        return items;
      }

      if (code !== COMMA) {
        this.fail("an array without a comma or a closing bracket");
      }
    }
  }

  object(depth: number): TreeObject {
    const object = newTreeObject();

    this.at += 1;
    this.skipSpace();

    if (this.text.charCodeAt(this.at) === CLOSE_BRACE) {
      this.at += 1;

      return object;
    }

    for (;;) {
      const key = this.key();

      object[key] = this.value(depth);
      this.skipSpace();
      const code = this.text.charCodeAt(this.at);

      this.at += 1;

      if (code === CLOSE_BRACE) {
        return object;
      }

      if (code !== COMMA) {
        this.fail("an object without a comma or a closing brace");
      }
    }
  }

  key(): string {
    this.skipSpace();

    if (this.text.charCodeAt(this.at) !== QUOTE) {
      this.fail("an object key that is not a string");
    }

    const key = this.string();

    this.skipSpace();

    if (this.text.charCodeAt(this.at) !== COLON) {
      this.fail("an object key without a colon");
    }

    this.at += 1;

    return key;
  }
}
