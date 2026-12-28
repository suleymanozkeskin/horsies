// What `h.union` and `h.recursive` rest on: the target of a recursive schema, the fields of a record member of a union,
// and the choice of the member that an object is.
//
// A schema is a graph once `h.recursive` exists. A walk that follows only `optional`, the body of a recursive schema and the
// members of a union ends: `Recursion.complete` refuses a body that reaches itself through those, and a member of a union
// is a record. A walk that also enters the fields of an object, the items of an array or the values of a map needs a set of
// the recursions that it entered, or a depth bound.

import { PerennialDefect } from "../defect.ts";
import type { SchemaInternal, SchemaKind } from "./schema.ts";

export type ObjectKind = Extract<SchemaKind, { readonly tag: "object" }>;

/** The target of `h.recursive`: the name, and the body, which is set one time when the builder function returns. */
export class Recursion {
  readonly name: string;
  #body: SchemaInternal<unknown> | undefined = undefined;
  #isUnionMember = false;

  constructor(name: string) {
    this.name = name;
  }

  /** The body. Reading it inside the builder function of this recursion is a defect of the program. */
  get body(): SchemaInternal<unknown> {
    if (this.#body === undefined) {
      throw new PerennialDefect("h.recursive", `the schema ${this.name} is used before its builder function returned`);
    }

    return this.#body;
  }

  /** Sets the body. Throws `PerennialDefect` for a body that is this schema itself, with no object, array or map between,
   * and for a body that is no record when this schema is a member of a union. */
  complete(body: SchemaInternal<unknown>): void {
    let at = body;

    for (;;) {
      const kind = at._kind;

      if (kind.tag === "optional") {
        at = kind.inner;
        continue;
      }

      if (kind.tag !== "recursive") {
        break;
      }

      if (kind.recursion === this) {
        throw new PerennialDefect("h.recursive", `the body of ${this.name} is the schema itself: it describes no value`);
      }

      const next = kind.recursion.#body;

      if (next === undefined) {
        break;
      }

      at = next;
    }

    this.#body = body;

    if (this.#isUnionMember) {
      requireRecordMember(body);
    }
  }

  /** Records that this schema is a member of a union: its body has to be a record, now or when it is set. */
  requireRecord(): void {
    if (this.#body === undefined) {
      this.#isUnionMember = true;

      return;
    }

    requireRecordMember(this.#body);
  }
}

/** Throws `PerennialDefect` unless `schema` can be a member of a union: `h.object`, or `h.recursive` of one. */
export function requireRecordMember(schema: SchemaInternal<unknown>): void {
  const kind = schema._kind;

  switch (kind.tag) {
    case "object":
      return;
    case "recursive":
      kind.recursion.requireRecord();

      return;
    case "array":
    case "bool":
    case "bytes":
    case "decimal":
    case "enum":
    case "float":
    case "instant":
    case "int":
    case "int64":
    case "intEnum":
    case "json":
    case "map":
    case "nodeOutcome":
    case "none":
    case "optional":
    case "plainDate":
    case "plainDateTime":
    case "plainTime":
    case "runEndHookInput":
    case "stepEndHookInput":
    case "string":
    case "union":
    case "uuid":
      throw new PerennialDefect("h.union", `a member is h.object or h.recursive of an object, not ${kind.tag}`);
  }
}

/** Whether a field of `schema` may be absent. Pure. */
export function isOptionalSchema(schema: SchemaInternal<unknown>): boolean {
  let at = schema;

  while (at._kind.tag === "recursive") {
    at = at._kind.recursion.body;
  }

  return at._kind.tag === "optional";
}

/** A value of a literal field: a member of `h.enumOf` or `h.intEnumOf`, or `null` for an optional one. */
export type Literal = string | number | null;

/** The values of a literal field, each with the token that the core reads for it. A token carries a kind prefix (`s:` text,
 * `i:` integer, `n` null), so the tokens `i:1` and `s:1` differ. */
export type Literals = ReadonlyMap<Literal, string>;

/** The values of a field with a closed list of values, or `null` for any other schema. An optional schema also takes
 * `null`. `h.none()` alone has no literal, as a field of Python's type `None` has none. Pure. */
function literalsOf(schema: SchemaInternal<unknown>): Literals | null {
  const kind = schema._kind;

  switch (kind.tag) {
    case "enum":
      return new Map(kind.values.map((value) => [value, `s:${value}`]));
    case "intEnum":
      return new Map(kind.values.map((value) => [value, `i:${value}`]));
    case "optional": {
      const inner = literalsOf(kind.inner);

      return inner === null ? null : new Map<Literal, string>([...inner, [null, "n"]]);
    }

    case "recursive":
      return literalsOf(kind.recursion.body);
    case "array":
    case "bool":
    case "bytes":
    case "decimal":
    case "float":
    case "instant":
    case "int":
    case "int64":
    case "json":
    case "map":
    case "nodeOutcome":
    case "none":
    case "object":
    case "plainDate":
    case "plainDateTime":
    case "plainTime":
    case "runEndHookInput":
    case "stepEndHookInput":
    case "string":
    case "union":
    case "uuid":
      return null;
  }
}

export interface FieldFacts {
  readonly name: string;
  readonly optional: boolean;
  /** The values of the field, or `null` for a field with no closed list of values. */
  readonly literals: Literals | null;
}

/** One member of a union: the name of its schema and its fields, in the order of the schema. */
export interface RecordFields {
  readonly name: string;
  readonly fields: readonly FieldFacts[];
}

/** The object kind of a member of a union. */
function objectKindOf(member: SchemaInternal<unknown>): ObjectKind {
  let at = member;

  while (at._kind.tag === "recursive") {
    at = at._kind.recursion.body;
  }

  if (at._kind.tag !== "object") {
    throw new PerennialDefect("h.union", `a member of kind ${at._kind.tag} passed the check of the builder`);
  }

  return at._kind;
}

/** The fields of the member `member` of a union. Pure. */
export function recordFieldsOf(member: SchemaInternal<unknown>): RecordFields {
  const fields = Object.entries(objectKindOf(member).fields).map(
    ([name, field]): FieldFacts => ({ name, optional: isOptionalSchema(field), literals: literalsOf(field) }),
  );

  return { name: member._kind.tag === "recursive" ? member._kind.recursion.name : "object", fields };
}

/** Which member of a union an object is. `SEVERAL`: the union is one that `check` refuses
 * (`RECORD_UNION_MEMBERS_OVERLAP`). */
export type MemberChoice =
  | { readonly kind: "ONE"; readonly member: SchemaInternal<unknown> }
  | { readonly kind: "NONE" }
  | { readonly kind: "SEVERAL" };

const NO_MEMBER: MemberChoice = Object.freeze({ kind: "NONE" });
const SEVERAL_MEMBERS: MemberChoice = Object.freeze({ kind: "SEVERAL" });

/** What the choice reads of one member, made one time for each union. */
interface Candidate {
  readonly choice: Extract<MemberChoice, { readonly kind: "ONE" }>;
  readonly literalFields: readonly { readonly name: string; readonly literals: Literals }[];
  readonly required: readonly string[];
  readonly known: ReadonlySet<string>;
}

function candidateOf(member: SchemaInternal<unknown>): Candidate {
  const { fields } = recordFieldsOf(member);

  return {
    choice: Object.freeze({ kind: "ONE", member }),
    literalFields: fields.flatMap(({ name, literals }) => (literals === null ? [] : [{ name, literals }])),
    required: fields.filter((field) => !field.optional).map((field) => field.name),
    known: new Set(fields.map((field) => field.name)),
  };
}

/** The member `name` of an object, or `undefined`; what each object inherits from `Object.prototype` is no member. */
function fieldValue(record: Readonly<Record<string, unknown>>, name: string): unknown {
  return Object.hasOwn(record, name) || !(name in Object.prototype) ? record[name] : undefined;
}

/** Whether each literal field that `record` has holds a value of the member. */
function literalsAllow(candidate: Candidate, record: Readonly<Record<string, unknown>>): boolean {
  for (const { name, literals } of candidate.literalFields) {
    const value = fieldValue(record, name);

    // SAFETY: `has` compares by value and type, so a value of another type is in no set of literals.
    if (value !== undefined && !literals.has(value as Literal)) {
      return false;
    }
  }

  return true;
}

/** Whether `record`, whose keys are `keys`, has each required field of the member and no field that it does not name. */
function namesFit(candidate: Candidate, record: Readonly<Record<string, unknown>>, keys: readonly string[]): boolean {
  for (const name of candidate.required) {
    if (fieldValue(record, name) === undefined) {
      return false;
    }
  }

  for (const key of keys) {
    if (record[key] !== undefined && !candidate.known.has(key)) {
      return false;
    }
  }

  return true;
}

/** The members of one `h.union`. */
export class RecordUnion {
  readonly members: readonly SchemaInternal<unknown>[];
  /** Made at the first value: a recursive member has its body only when its builder function returned. */
  #candidates: readonly Candidate[] | undefined = undefined;

  constructor(members: readonly SchemaInternal<unknown>[]) {
    this.members = Object.freeze([...members]);
    Object.freeze(this);
  }

  /** The one member that `record` is: by the literal values, then by the required and the known names. When the literal
   * values leave one member, that member is the choice, so that a failure names a field of it. */
  choose(record: Readonly<Record<string, unknown>>): MemberChoice {
    const candidates = (this.#candidates ??= this.members.map(candidateOf));
    let allowed: Candidate | undefined;
    let allowedCount = 0;

    for (const candidate of candidates) {
      if (literalsAllow(candidate, record)) {
        allowed = candidate;
        allowedCount += 1;
      }
    }

    if (allowedCount === 1 && allowed !== undefined) {
      return allowed.choice;
    }

    if (allowedCount === 0) {
      return NO_MEMBER;
    }

    const keys = Object.keys(record);
    let fitting: Candidate | undefined;

    for (const candidate of candidates) {
      if (literalsAllow(candidate, record) && namesFit(candidate, record, keys)) {
        if (fitting !== undefined) {
          return SEVERAL_MEMBERS;
        }

        fitting = candidate;
      }
    }

    return fitting?.choice ?? NO_MEMBER;
  }
}
