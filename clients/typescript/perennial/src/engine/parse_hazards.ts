// The places of a checked text that `JSON.parse` does not keep, and their repair in the value that it gave.
//
// The core names the places in one list of records (`PackedHazardWriter` of `core/model/src/core/codec/type_plan/check.rs`).
// The numbers of a record are little-endian:
//
// - 1 byte: the kind (`HAZARD_KINDS`).
// - 4 and 4 bytes: where the text of the value begins, and its length.
// - 2 bytes: the count of the steps from the whole value to the value. Then for each step 1 byte, `0` to an item of an array
//   and `1` to a member of an object, and 4 bytes, the index of the item or the place of the member name in the key table.
// - After `INDEX_KEY_ORDER` only: 4 bytes with the count of the keys of the object, and 4 bytes for each key, its place in the
//   key table.

import { PerennialDefect } from "../defect.ts";
import { IntegralFloat, defineKeyOrder } from "./json_text.ts";
import { setMember } from "./parse_ranges.ts";
import type { Pieces, WalkWork } from "./pieces.ts";

/** Why `JSON.parse` does not keep a value. The place in the list is the number of the kind in a record. */
const HAZARD_KINDS = ["BIG_INT", "INDEX_KEY_ORDER", "INTEGRAL_FLOAT", "NEGATIVE_ZERO_INT"] as const;

type HazardKind = (typeof HAZARD_KINDS)[number];

const STEP_TO_ITEM = 0;
const SHORT_BYTES = 2;
const WORD_BYTES = 4;

/** One place that `JSON.parse` does not keep. */
interface Hazard {
  readonly kind: HazardKind;
  /** The text of the value: from the byte `start` to before the byte `end`. */
  readonly start: number;
  readonly end: number;
}

/** A value inside an array or an object: its item `key`, or its member `key`. */
interface Slot {
  readonly container: unknown;
  readonly key: number | string;
}

function valueIn(container: unknown, key: number | string): unknown {
  // SAFETY: the core named an item of an array or a member of an object, and `JSON.parse` read the same text.
  return (container as Readonly<Record<number | string, unknown>>)[key];
}

function putInto(slot: Slot, value: unknown): void {
  if (typeof slot.key === "number") {
    // SAFETY: the core named an item of an array.
    (slot.container as unknown[])[slot.key] = value;
  } else {
    // SAFETY: the core named a member of an object.
    setMember(slot.container as Record<string, unknown>, slot.key, value);
  }
}

/** Reads the records, one after the other. The parts of a record are read in their order: `next`, `slotIn`, and `keyOrder` for
 * the kind that has it. */
class HazardReader {
  readonly #records: DataView;
  readonly #keys: readonly string[];
  #at = 0;

  constructor(records: Uint8Array, keys: readonly string[]) {
    this.#records = new DataView(records.buffer, records.byteOffset, records.byteLength);
    this.#keys = keys;
  }

  get isAtEnd(): boolean {
    return this.#at >= this.#records.byteLength;
  }

  next(): Hazard {
    const kind = HAZARD_KINDS[this.#byte()];

    if (kind === undefined) {
      throw new PerennialDefect("the core check of a stored value", "it named a place with an unknown kind");
    }

    const start = this.#word();

    return { kind, start, end: start + this.#word() };
  }

  /** The slot of the named value in `root`, or `null` when it is `root` itself. */
  slotIn(root: unknown): Slot | null {
    const steps = this.#short();

    if (steps === 0) {
      return null;
    }

    let container = root;

    for (let step = 1; step < steps; step += 1) {
      container = valueIn(container, this.#stepKey());
    }

    return { container, key: this.#stepKey() };
  }

  /** The keys of the named object, in the order of the text. */
  keyOrder(): readonly string[] {
    return Array.from({ length: this.#word() }, () => this.#name());
  }

  #stepKey(): number | string {
    return this.#byte() === STEP_TO_ITEM ? this.#word() : this.#name();
  }

  #name(): string {
    // SAFETY: the core writes a place in the key table of the same check.
    return this.#keys[this.#word()] as string;
  }

  #byte(): number {
    const value = this.#records.getUint8(this.#at);

    this.#at += 1;

    return value;
  }

  #short(): number {
    const value = this.#records.getUint16(this.#at, true);

    this.#at += SHORT_BYTES;

    return value;
  }

  #word(): number {
    const value = this.#records.getUint32(this.#at, true);

    this.#at += WORD_BYTES;

    return value;
  }
}

/** What the text states at a place where `JSON.parse` gave `held`. */
function statedValue(hazard: Hazard, held: unknown, text: Buffer, reader: HazardReader): unknown {
  switch (hazard.kind) {
    case "BIG_INT":
      // The text of an integer is ASCII.
      return BigInt(text.toString("latin1", hazard.start, hazard.end));
    case "INDEX_KEY_ORDER":
      // SAFETY: the core named an object.
      defineKeyOrder(held as object, reader.keyOrder());

      return held;
    case "INTEGRAL_FLOAT":
      // SAFETY: the core named a number that a 64-bit float holds.
      return new IntegralFloat(held as number);
    case "NEGATIVE_ZERO_INT":
      // An integer has no -0.
      return 0;
  }
}

/** The value of the checked text `bytes`, from `parsed`, what `JSON.parse` gave for it. `records` and `keys` are of the check of
 * the same bytes. Repairs `parsed` in place, in pieces. */
export function* repairedInPieces(
  parsed: unknown,
  bytes: Uint8Array,
  records: Uint8Array,
  keys: readonly string[],
  work: WalkWork,
): Pieces<unknown> {
  const text = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const reader = new HazardReader(records, keys);
  let root = parsed;

  while (!reader.isAtEnd) {
    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    const hazard = reader.next();
    const slot = reader.slotIn(root);

    if (slot === null) {
      root = statedValue(hazard, root, text, reader);
    } else {
      putInto(slot, statedValue(hazard, valueIn(slot.container, slot.key), text, reader));
    }
  }

  return root;
}
