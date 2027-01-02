// The read of a checked value: `JSON.parse` gave it, and the values that JSON has no type for take their own form in place.
//
// One recursive read serves each value, short or long. A stored value has at most `MAX_STORED_JSON_DEPTH` levels, which
// bounds the calls. The read can pause after each part: it returns through its open calls, and each one saves its place.
// The next run goes down the same path again and takes the saved places up.

import { PerennialDefect } from "../defect.ts";
import { keysInTextOrder } from "./json_text.ts";
import { setMember } from "./parse_ranges.ts";
import type { WalkWork } from "./pieces.ts";
import type { SchemaFailure, SchemaResult } from "./schema.ts";
import { recordFieldsOf } from "./schema_nodes.ts";
import type { EnvelopeKind, ObjectNode, RevivalPlan, ReviveField, ReviveNode, ScalarNodeKind, UnionNode } from "./schema_plan_compile.ts";
import {
  readBase64Trusted,
  readInstantTrusted,
  readPlainDateTimeTrusted,
  readPlainDateTrusted,
  readPlainTimeTrusted,
} from "./value_kinds.ts";

/** Reads an envelope of the engine from its parsed JSON. */
export type ReviveEnvelope = (raw: unknown, kind: EnvelopeKind) => SchemaResult<unknown>;

/** The answer of a container that is not read to its end: the read paused, or an envelope was refused. */
const STOPPED = Symbol("stopped");

/** The place of a container that a pause left open: the parts before `index` are read. */
type SavedPlace =
  | { readonly kind: "ARRAY"; readonly nodeId: number; readonly index: number }
  | {
      readonly kind: "MAP";
      readonly nodeId: number;
      readonly index: number;
      readonly keys: readonly string[];
      readonly entries: Map<string, unknown>;
    }
  | { readonly kind: "OBJECT"; readonly nodeId: number; readonly index: number; readonly holdsNull: boolean };

type SavedOf<Kind extends SavedPlace["kind"]> = Extract<SavedPlace, { readonly kind: Kind }>;

type NodeOf<Kind extends ReviveNode["kind"]> = Extract<ReviveNode, { readonly kind: Kind }>;

/** Where a run of the read stopped. */
export type RevivalStop = "PAUSED" | "ENDED";

function reviveScalar(kind: ScalarNodeKind, value: unknown): unknown {
  switch (kind) {
    case "int64":
      // SAFETY: the core checked an integer. One that a number does not hold exactly is a `bigint` already.
      return typeof value === "bigint" ? value : BigInt(value as number);
    case "instant":
      // SAFETY: the core checked the text of an instant.
      return readInstantTrusted(value as string);
    case "plainDate":
      // SAFETY: the core checked the text of a date.
      return readPlainDateTrusted(value as string);
    case "plainTime":
      // SAFETY: the core checked the text of a time.
      return readPlainTimeTrusted(value as string);
    case "plainDateTime":
      // SAFETY: the core checked the text of a date and a time.
      return readPlainDateTimeTrusted(value as string);
    case "bytes":
      // SAFETY: the core checked padded base64 text.
      return readBase64Trusted(value as string);
    case "uuid":
      // SAFETY: the core checked the text of a uuid.
      return (value as string).toLowerCase();
    case "decimal":
      return typeof value === "string" ? value : String(value);
  }
}

/** The node of the member that `members` is. The core matched the object to one member. */
function memberNode(node: UnionNode, members: Readonly<Record<string, unknown>>): number {
  if (node.discriminant !== null) {
    const value = members[node.discriminant.field];

    const named =
      typeof value === "string" || typeof value === "number" ? node.discriminant.nodeByValue.get(value) : undefined;

    if (named !== undefined) {
      return named;
    }
  }

  const choice = node.union.choose(members);
  const chosen = choice.kind === "ONE" ? node.nodeByMember.get(choice.member) : undefined;

  if (chosen === undefined) {
    throw new PerennialDefect(
      `h.union of ${node.union.members.map((member) => recordFieldsOf(member).name).join(" | ")}`,
      `the core check matched an object to one member, and the read of its value found ${choice.kind}`,
    );
  }

  return chosen;
}

/** `members` in the order of the schema, with no optional member that holds `null`. */
function inSchemaOrder(node: ObjectNode, members: Readonly<Record<string, unknown>>): Record<string, unknown> {
  const kept: Record<string, unknown> = {};

  for (const { name, isOptional } of node.allFields) {
    if (Object.hasOwn(members, name) && !(isOptional && members[name] === null)) {
      setMember(kept, name, members[name]);
    }
  }

  return kept;
}

/** The read of one value. `run` goes on until the value is read, or until `work` pauses. */
export class Revival {
  readonly #plan: RevivalPlan;
  readonly #reviveEnvelope: ReviveEnvelope;
  /** The open containers of a paused read, the innermost first. */
  readonly #saved: SavedPlace[] = [];
  #failure: SchemaFailure | undefined;
  #value: unknown;

  constructor(plan: RevivalPlan, parsed: unknown, reviveEnvelope: ReviveEnvelope) {
    this.#plan = plan;
    this.#reviveEnvelope = reviveEnvelope;
    this.#value = parsed;
  }

  /** The value, or why an envelope was refused. Read it after `run` answered `ENDED`. */
  get result(): SchemaResult<unknown> {
    return this.#failure === undefined ? { ok: true, value: this.#value } : { ok: false, error: this.#failure };
  }

  /** Reads on. `null`: the read does not pause. */
  run(work: WalkWork | null): RevivalStop {
    const value = this.#read(this.#saved.at(-1)?.nodeId ?? this.#plan.root, this.#value, work);

    if (value === STOPPED) {
      return this.#failure === undefined ? "PAUSED" : "ENDED";
    }

    this.#value = value;

    return "ENDED";
  }

  /** The value of `value` at a node, or `STOPPED`. */
  #read(nodeId: number, value: unknown, work: WalkWork | null): unknown {
    // SAFETY: the compile gives each node an entry.
    const node = this.#plan.nodes[nodeId] as ReviveNode;

    switch (node.kind) {
      case "plain":
        return value;
      case "optional":
        return value === null ? undefined : this.#read(node.inner, value, work);
      case "union":
        // SAFETY: the core checked an object.
        return this.#read(memberNode(node, value as Readonly<Record<string, unknown>>), value, work);
      case "array":
        // SAFETY: the core checked an array.
        return this.#readArray(nodeId, node, value as unknown[], work);
      case "map":
        // SAFETY: the core checked an object.
        return this.#readMap(nodeId, node, value as Readonly<Record<string, unknown>>, work);
      case "object":
        // SAFETY: the core checked an object.
        return this.#readObject(nodeId, node, value as Record<string, unknown>, work);
      case "envelope": {
        const read = this.#reviveEnvelope(value, node.schemaKind);

        if (read.ok) {
          return read.value;
        }

        this.#failure = read.error;

        return STOPPED;
      }

      case "int64":
      case "instant":
      case "plainDate":
      case "plainTime":
      case "plainDateTime":
      case "bytes":
      case "uuid":
      case "decimal":
        return reviveScalar(node.kind, value);
    }
  }

  /** The value of a part. A part that a pause left open goes on at the node of its saved place. */
  #readPart(nodeId: number, value: unknown, work: WalkWork | null): unknown {
    // The look at the length alone is the usual way: it is cheaper than `at` for each part.
    return this.#saved.length === 0 ? this.#read(nodeId, value, work) : this.#read(this.#saved.at(-1)?.nodeId ?? nodeId, value, work);
  }

  /** The saved place of the container that is read now, or `undefined` for one that begins. */
  #takePlace<Kind extends SavedPlace["kind"]>(kind: Kind): SavedOf<Kind> | undefined {
    if (this.#saved.length === 0) {
      return undefined;
    }

    const place = this.#saved.pop();

    if (place !== undefined && place.kind !== kind) {
      throw new PerennialDefect("the read of a checked value", `a pause saved the place of ${place.kind}, and ${kind} goes on`);
    }

    // SAFETY: the check above leaves a place of `kind`, or none.
    return place as SavedOf<Kind> | undefined;
  }

  /** Saves the place of a container that stops. A refused read never goes on, so it saves none. */
  #stop(place: SavedPlace): typeof STOPPED {
    if (this.#failure === undefined) {
      this.#saved.push(place);
    }

    return STOPPED;
  }

  #readArray(nodeId: number, node: NodeOf<"array">, items: unknown[], work: WalkWork | null): unknown {
    for (let index = this.#takePlace("ARRAY")?.index ?? 0; index < items.length; index += 1) {
      const value = this.#readPart(node.item, items[index], work);

      if (value === STOPPED) {
        return this.#stop({ kind: "ARRAY", nodeId, index });
      }

      items[index] = value;

      if (work !== null && work.pausesAfterPart()) {
        return this.#stop({ kind: "ARRAY", nodeId, index: index + 1 });
      }
    }

    return items;
  }

  #readMap(
    nodeId: number,
    node: NodeOf<"map">,
    members: Readonly<Record<string, unknown>>,
    work: WalkWork | null,
  ): unknown {
    const place = this.#takePlace("MAP");
    const keys = place?.keys ?? keysInTextOrder(members);
    const entries = place?.entries ?? new Map<string, unknown>();

    for (let index = place?.index ?? 0; index < keys.length; index += 1) {
      // SAFETY: `index < keys.length`.
      const key = keys[index] as string;
      const value = node.valueNeedsRevival ? this.#readPart(node.value, members[key], work) : members[key];

      if (value === STOPPED) {
        return this.#stop({ kind: "MAP", nodeId, index, keys, entries });
      }

      entries.set(key, value);

      if (work !== null && work.pausesAfterPart()) {
        return this.#stop({ kind: "MAP", nodeId, index: index + 1, keys, entries });
      }
    }

    return entries;
  }

  #readObject(nodeId: number, node: ObjectNode, members: Record<string, unknown>, work: WalkWork | null): unknown {
    const { reviveFields } = node;
    const place = this.#takePlace("OBJECT");
    let holdsNull = place?.holdsNull ?? false;

    for (let index = place?.index ?? 0; index < reviveFields.length; index += 1) {
      // SAFETY: `index < reviveFields.length`.
      const field = reviveFields[index] as ReviveField;

      if (field.isOptional && !Object.hasOwn(members, field.name)) {
        continue;
      }

      const held = members[field.name];

      if (field.isOptional && held === null) {
        holdsNull = true;
      } else if (field.valueNeedsRevival) {
        const value = this.#readPart(field.node, held, work);

        if (value === STOPPED) {
          return this.#stop({ kind: "OBJECT", nodeId, index, holdsNull });
        }

        setMember(members, field.name, value);
      }

      if (work !== null && work.pausesAfterPart()) {
        return this.#stop({ kind: "OBJECT", nodeId, index: index + 1, holdsNull });
      }
    }

    return holdsNull || node.memberOrder === "ANY" ? inSchemaOrder(node, members) : members;
  }
}
