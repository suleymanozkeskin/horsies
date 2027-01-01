// The plan of one schema: the description that the core check compiles, and what the read of a checked value does at each
// node. Both lists have one entry for each node, under the same index.

import { getAddon } from "./bridge.ts";
import type { NativeTypePlanHandle } from "./bridge.ts";
import type { SchemaInternal, SchemaKind } from "./schema.ts";
import { isOptionalSchema, recordFieldsOf } from "./schema_nodes.ts";
import type { Literal, RecordUnion, Recursion } from "./schema_nodes.ts";

type KindOf<Tag extends SchemaKind["tag"]> = Extract<SchemaKind, { readonly tag: Tag }>;

/** An envelope of the engine: the core checks only that it is JSON, and the client reads it with its own reader. */
export type EnvelopeKind = KindOf<"nodeOutcome" | "runEndHookInput" | "stepEndHookInput">;

// ----------------------------------------------------------------------------------------------------------------
// The description for the core (`TypePlanDesc`)
// ----------------------------------------------------------------------------------------------------------------

type LiteralTokenJson =
  | { readonly kind: "null" }
  | { readonly kind: "int"; readonly value: string }
  | { readonly kind: "str"; readonly value: string };

interface RecordFieldDescJson {
  readonly name: string;
  readonly node: number;
  readonly required: boolean;
  readonly is_literal: boolean;
}

interface RecordUnionMemberDescJson {
  readonly node: number;
  readonly name: string;
  readonly fields: readonly string[];
  readonly required: readonly string[];
  readonly literals: readonly { readonly name: string; readonly values: readonly LiteralTokenJson[] }[];
}

type TypeNodeDescJson =
  | { readonly kind: "any" | "none" | "bool" | "float" | "str" | "bytes" | "uuid" | "decimal" }
  | { readonly kind: "datetime" | "date" | "time" | "plain_datetime" }
  | { readonly kind: "int"; readonly range: "safe_i53" | "i64" }
  | { readonly kind: "enum"; readonly name: string; readonly values: readonly LiteralTokenJson[] }
  | { readonly kind: "array"; readonly item: number }
  | { readonly kind: "map"; readonly key: number; readonly value: number; readonly key_is_plain_str: true }
  | { readonly kind: "record"; readonly name: string; readonly fields: readonly RecordFieldDescJson[] }
  | { readonly kind: "optional"; readonly inner: number }
  | { readonly kind: "record_union"; readonly members: readonly RecordUnionMemberDescJson[] }
  | { readonly kind: "opaque_passthrough"; readonly name: string };

function literalToken(value: Literal): LiteralTokenJson {
  if (value === null) {
    return { kind: "null" };
  }

  return typeof value === "string" ? { kind: "str", value } : { kind: "int", value: String(value) };
}

function unionMemberDesc(member: SchemaInternal<unknown>, node: number): RecordUnionMemberDescJson {
  const { name, fields } = recordFieldsOf(member);

  return {
    node,
    name,
    fields: fields.map((field) => field.name),
    required: fields.filter((field) => !field.optional).map((field) => field.name),
    literals: fields.flatMap((field) =>
      field.literals === null ? [] : [{ name: field.name, values: [...field.literals.keys()].map(literalToken) }],
    ),
  };
}

// ----------------------------------------------------------------------------------------------------------------
// What the read does at a node
// ----------------------------------------------------------------------------------------------------------------

/** A text or a number that becomes another value. */
export type ScalarNodeKind =
  | "int64"
  | "instant"
  | "plainDate"
  | "plainTime"
  | "plainDateTime"
  | "bytes"
  | "uuid"
  | "decimal";

/** The field that names the member of a union, when each member requires it with literal values of its own. */
export interface UnionDiscriminant {
  readonly field: string;
  readonly nodeByValue: ReadonlyMap<string | number, number>;
}

export interface UnionNode {
  readonly kind: "union";
  readonly union: RecordUnion;
  readonly nodeByMember: ReadonlyMap<SchemaInternal<unknown>, number>;
  readonly discriminant: UnionDiscriminant | null;
}

/** A field that the read visits: an optional one can hold `null`, which the read removes. */
export interface ReviveField {
  readonly name: string;
  readonly isOptional: boolean;
  /** The node of a value that is not `null`. */
  readonly node: number;
  readonly valueNeedsRevival: boolean;
}

/** The order of the members of each object in a text: the order of its schema, or any order. The read of a value gives the
 * members in the order of the schema. */
export type MemberOrder = "OF_SCHEMA" | "ANY";

export interface ObjectNode {
  readonly kind: "object";
  /** The order that the members have in the text. The read builds an object of `ANY` order again. */
  readonly memberOrder: MemberOrder;
  /** Each field of the schema, in its order. */
  readonly allFields: readonly { readonly name: string; readonly isOptional: boolean }[];
  /** The fields that the read visits. */
  readonly reviveFields: readonly ReviveField[];
}

export type ReviveNode =
  /** `JSON.parse` gave the value. */
  | { readonly kind: "plain" }
  | { readonly kind: ScalarNodeKind }
  | { readonly kind: "optional"; readonly inner: number }
  | { readonly kind: "array"; readonly item: number }
  | { readonly kind: "map"; readonly value: number; readonly valueNeedsRevival: boolean }
  | ObjectNode
  | UnionNode
  | { readonly kind: "envelope"; readonly schemaKind: EnvelopeKind };

/** What the read of a checked value does, for the texts of one member order. */
export interface RevivalPlan {
  readonly root: number;
  readonly nodes: readonly ReviveNode[];
  /** `false`: `JSON.parse` gave the whole value. */
  readonly changesValue: boolean;
}

export interface CompiledSchemaPlan {
  readonly nativePlan: NativeTypePlanHandle;
  readonly nodeSchemas: readonly SchemaInternal<unknown>[];
  /** The plan of the read for the member order that the check of the text found. */
  readonly revivalFor: (order: MemberOrder) => RevivalPlan;
}

/** The discriminant of `union`, or `null` when no field names each member. */
function discriminantOf(
  members: readonly SchemaInternal<unknown>[],
  nodeByMember: ReadonlyMap<SchemaInternal<unknown>, number>,
): UnionDiscriminant | null {
  const records = members.map((member) => ({ node: nodeByMember.get(member), fields: recordFieldsOf(member).fields }));

  for (const { name } of records[0]?.fields ?? []) {
    const nodeByValue = new Map<string | number, number>();

    const namesEachMember = records.every(({ node, fields }) => {
      const literals = fields.find((field) => field.name === name && !field.optional)?.literals ?? null;

      if (node === undefined || literals === null || literals.size === 0) {
        return false;
      }

      for (const value of literals.keys()) {
        if (value === null || nodeByValue.has(value)) {
          return false;
        }

        nodeByValue.set(value, node);
      }

      return true;
    });

    if (namesEachMember) {
      return { field: name, nodeByValue };
    }
  }

  return null;
}

// ----------------------------------------------------------------------------------------------------------------
// The build of a plan
// ----------------------------------------------------------------------------------------------------------------

interface UnmarkedField {
  readonly name: string;
  readonly isOptional: boolean;
  readonly node: number;
}

/** What the read does at a node, before it is known which nodes need revival. */
type UnmarkedNode =
  | Exclude<ReviveNode, { readonly kind: "object" | "map" }>
  | { readonly kind: "map"; readonly value: number }
  | { readonly kind: "object"; readonly fields: readonly UnmarkedField[] };

interface NodeEntry {
  readonly schema: SchemaInternal<unknown>;
  readonly desc: TypeNodeDescJson;
  readonly read: UnmarkedNode;
}

const PLAIN: UnmarkedNode = Object.freeze({ kind: "plain" });

/** Gives each schema of a graph one node, and each node its entry. */
class SchemaPlanBuilder {
  /** `undefined`: the node has its index, and its entry is being made. */
  readonly #entries: (NodeEntry | undefined)[] = [];
  readonly #nodeBySchema = new Map<SchemaInternal<unknown>, number>();
  readonly #nodeByRecursion = new Map<Recursion, number>();
  #mapKeyNode: number | undefined;

  /** The node of `schema`. A recursive schema has the node of its body, which exists before the body is entered. */
  nodeOf(schema: SchemaInternal<unknown>): number {
    const passed: Recursion[] = [];
    let at = schema;
    let node: number | undefined;

    while (at._kind.tag === "recursive" && node === undefined) {
      node = this.#nodeByRecursion.get(at._kind.recursion);
      passed.push(at._kind.recursion);
      at = at._kind.recursion.body;
    }

    node ??= this.#nodeBySchema.get(at);

    const isNew = node === undefined;
    const placed = node ?? this.#entries.push(undefined) - 1;

    for (const recursion of passed) {
      this.#nodeByRecursion.set(recursion, placed);
    }

    if (isNew) {
      this.#nodeBySchema.set(at, placed);
      this.#entries[placed] = { schema: at, ...this.#descAndRead(at) };
    }

    return placed;
  }

  /** The entries. Read them after the last call of `nodeOf`. */
  entries(): readonly NodeEntry[] {
    return this.#entries.filter((entry) => entry !== undefined);
  }

  #descAndRead(schema: SchemaInternal<unknown>): Pick<NodeEntry, "desc" | "read"> {
    const kind = schema._kind;

    switch (kind.tag) {
      case "string":
        return { desc: { kind: "str" }, read: PLAIN };
      case "json":
        return { desc: { kind: "any" }, read: PLAIN };
      case "none":
      case "bool":
      case "float":
        return { desc: { kind: kind.tag }, read: PLAIN };
      case "int":
        return { desc: { kind: "int", range: "safe_i53" }, read: PLAIN };
      case "int64":
        return { desc: { kind: "int", range: "i64" }, read: { kind: "int64" } };
      case "bytes":
      case "uuid":
      case "decimal":
        return { desc: { kind: kind.tag }, read: { kind: kind.tag } };
      case "instant":
        return { desc: { kind: "datetime" }, read: { kind: "instant" } };
      case "plainDate":
        return { desc: { kind: "date" }, read: { kind: "plainDate" } };
      case "plainTime":
        return { desc: { kind: "time" }, read: { kind: "plainTime" } };
      case "plainDateTime":
        return { desc: { kind: "plain_datetime" }, read: { kind: "plainDateTime" } };
      case "enum":
      case "intEnum":
        return {
          desc: { kind: "enum", name: `${kind.tag}(${kind.values.join("|")})`, values: kind.values.map(literalToken) },
          read: PLAIN,
        };
      case "nodeOutcome":
      case "runEndHookInput":
      case "stepEndHookInput":
        return { desc: { kind: "opaque_passthrough", name: kind.tag }, read: { kind: "envelope", schemaKind: kind } };
      case "optional":
      case "array":
      case "map":
      case "object":
      case "union":
        return this.#container(schema, kind);
      case "recursive":
        return this.#descAndRead(kind.recursion.body);
    }
  }

  /** The entry of a schema that holds other schemas. */
  #container(
    schema: SchemaInternal<unknown>,
    kind: KindOf<"optional" | "array" | "map" | "object" | "union">,
  ): Pick<NodeEntry, "desc" | "read"> {
    switch (kind.tag) {
      case "optional": {
        const inner = this.nodeOf(kind.inner);

        return { desc: { kind: "optional", inner }, read: { kind: "optional", inner } };
      }

      case "array": {
        const item = this.nodeOf(kind.item);

        return { desc: { kind: "array", item }, read: { kind: "array", item } };
      }

      case "map": {
        const key = this.#keyNodeOf(schema);
        const value = this.nodeOf(kind.value);

        return { desc: { kind: "map", key, value, key_is_plain_str: true }, read: { kind: "map", value } };
      }

      case "object":
        return this.#object(kind);
      case "union":
        return this.#union(kind);
    }
  }

  /** The node of the keys of each map. */
  #keyNodeOf(map: SchemaInternal<unknown>): number {
    this.#mapKeyNode ??= this.#entries.push({ schema: map, desc: { kind: "str" }, read: PLAIN }) - 1;

    return this.#mapKeyNode;
  }

  #object(kind: KindOf<"object">): Pick<NodeEntry, "desc" | "read"> {
    const descs: RecordFieldDescJson[] = [];
    const fields: UnmarkedField[] = [];

    for (const [name, schema] of Object.entries(kind.fields)) {
      const node = this.nodeOf(schema);
      const isOptional = isOptionalSchema(schema);
      const isLiteral = schema._kind.tag === "enum" || schema._kind.tag === "intEnum";

      descs.push({ name, node, required: !isOptional, is_literal: isLiteral });
      fields.push({ name, isOptional, node });
    }

    return { desc: { kind: "record", name: "object", fields: descs }, read: { kind: "object", fields } };
  }

  #union(kind: KindOf<"union">): Pick<NodeEntry, "desc" | "read"> {
    const { union } = kind;
    const nodeByMember = new Map(union.members.map((member) => [member, this.nodeOf(member)]));

    return {
      desc: { kind: "record_union", members: union.members.map((member) => unionMemberDesc(member, this.nodeOf(member))) },
      read: { kind: "union", union, nodeByMember, discriminant: discriminantOf(union.members, nodeByMember) },
    };
  }
}

/** Whether the read changes a value of a node. A container does when a node inside it does, over any count of levels. */
function needsRevivalOf(entries: readonly NodeEntry[], order: MemberOrder): (node: number) => boolean {
  const needing = new Set<number>();

  const needs = (read: UnmarkedNode): boolean => {
    switch (read.kind) {
      case "plain":
        return false;
      case "array":
        return needing.has(read.item);
      case "object":
        return order === "ANY" || read.fields.some((field) => field.isOptional || needing.has(field.node));
      case "union":
        return [...read.nodeByMember.values()].some((node) => needing.has(node));
      case "optional":
      case "map":
      case "envelope":
      case "int64":
      case "instant":
      case "plainDate":
      case "plainTime":
      case "plainDateTime":
      case "bytes":
      case "uuid":
      case "decimal":
        return true;
    }
  };

  // Each round adds at least one node, or it is the last one.
  for (let before = -1; before !== needing.size; ) {
    before = needing.size;

    for (const [node, { read }] of entries.entries()) {
      if (!needing.has(node) && needs(read)) {
        needing.add(node);
      }
    }
  }

  return (node) => needing.has(node);
}

/** The node of a value of `node` that is not `null`. */
function withoutOptional(entries: readonly NodeEntry[], node: number): number {
  let at = node;

  for (let read = entries[at]?.read; read?.kind === "optional"; read = entries[at]?.read) {
    at = read.inner;
  }

  return at;
}

function reviveNodeOf(
  read: UnmarkedNode,
  entries: readonly NodeEntry[],
  needs: (node: number) => boolean,
  memberOrder: MemberOrder,
): ReviveNode {
  switch (read.kind) {
    case "map":
      return { kind: "map", value: read.value, valueNeedsRevival: needs(read.value) };
    case "array":
      return needs(read.item) ? read : { kind: "plain" };
    case "object": {
      const reviveFields = read.fields.flatMap(({ name, isOptional, node }): ReviveField[] => {
        const valueNode = withoutOptional(entries, node);
        const valueNeedsRevival = needs(valueNode);

        return isOptional || valueNeedsRevival ? [{ name, isOptional, node: valueNode, valueNeedsRevival }] : [];
      });

      const allFields = read.fields.map(({ name, isOptional }) => ({ name, isOptional }));

      return reviveFields.length === 0 && memberOrder === "OF_SCHEMA"
        ? { kind: "plain" }
        : { kind: "object", memberOrder, allFields, reviveFields };
    }

    case "plain":
    case "int64":
    case "instant":
    case "plainDate":
    case "plainTime":
    case "plainDateTime":
    case "bytes":
    case "uuid":
    case "decimal":
    case "optional":
    case "union":
    case "envelope":
      return read;
  }
}

function revivalPlanOf(root: number, entries: readonly NodeEntry[], order: MemberOrder): RevivalPlan {
  const needs = needsRevivalOf(entries, order);

  return {
    root,
    nodes: entries.map((entry) => reviveNodeOf(entry.read, entries, needs, order)),
    changesValue: needs(root),
  };
}

/** Compiles the plan of `schema`. Loads the native addon at the first call. */
export function compileSchemaPlan(schema: SchemaInternal<unknown>): CompiledSchemaPlan {
  const builder = new SchemaPlanBuilder();
  const root = builder.nodeOf(schema);
  const entries = builder.entries();
  const inOrder = revivalPlanOf(root, entries, "OF_SCHEMA");
  /** The client writes the members in the order of the schema, so most schemas never need this plan. */
  let inAnyOrder: RevivalPlan | undefined;

  return {
    nativePlan: getAddon().NativeTypePlan.compile(JSON.stringify({ root, nodes: entries.map((entry) => entry.desc) })),
    nodeSchemas: entries.map((entry) => entry.schema),
    revivalFor: (order) => (order === "OF_SCHEMA" ? inOrder : (inAnyOrder ??= revivalPlanOf(root, entries, "ANY"))),
  };
}
