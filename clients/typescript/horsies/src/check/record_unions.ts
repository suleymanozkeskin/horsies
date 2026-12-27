// The record union records of the declared wire types: the input of the core check `RECORD_UNION_MEMBERS_OVERLAP`.
// A union declaration holds its members in declaration order.

import { asSchemaInternal } from "../engine/schema.ts";
import type { SchemaInternal } from "../engine/schema.ts";
import { recordFieldsOf } from "../engine/schema_nodes.ts";
import type { RecordFields, Recursion } from "../engine/schema_nodes.ts";
import type { Schema } from "../engine/types.ts";

export interface RecordLiteralFieldWire {
  readonly name: string;
  readonly values: readonly string[];
}

export interface RecordMemberWire {
  readonly name: string;
  readonly fields: readonly string[];
  readonly required: readonly string[];
  readonly literals: readonly RecordLiteralFieldWire[];
}

export interface RecordUnionWire {
  readonly subject: string;
  readonly location: string;
  readonly members: readonly RecordMemberWire[];
}

/** A member of a record union as the core reads it: its accepted, required and literal fields. Pure. */
function recordUnionMember(member: RecordFields): RecordMemberWire {
  const fields = [...member.fields].sort((left, right) => (left.name < right.name ? -1 : 1));

  const literals = fields.flatMap(({ name, literals: values }) =>
    values === null ? [] : [{ name, values: [...values.values()].sort() }],
  );

  return {
    name: member.name,
    fields: fields.map((field) => field.name),
    required: fields.filter((field) => !field.optional).map((field) => field.name),
    literals,
  };
}

/** One walk of a declared type: the check subject, the unions found, and the recursive schemas already entered. */
interface UnionWalk {
  readonly subject: string;
  readonly out: RecordUnionWire[];
  readonly entered: Set<Recursion>;
}

function walkSchema(schema: SchemaInternal<unknown>, location: string, walk: UnionWalk): void {
  const kind = schema._kind;

  switch (kind.tag) {
    case "object": {
      for (const [name, field] of Object.entries(kind.fields)) {
        walkSchema(field, `${location}.${name}`, walk);
      }

      return;
    }

    case "array":
      walkSchema(kind.item, `${location}[]`, walk);

      return;
    case "map":
      walkSchema(kind.value, `${location}{}`, walk);

      return;
    case "optional":
      walkSchema(kind.inner, location, walk);

      return;
    case "union": {
      const { members } = kind.union;

      walk.out.push({ subject: walk.subject, location, members: members.map((member) => recordUnionMember(recordFieldsOf(member))) });

      for (const member of members) {
        walkSchema(member, location, walk);
      }

      return;
    }

    case "recursive":
      if (walk.entered.has(kind.recursion)) {
        return;
      }

      walk.entered.add(kind.recursion);
      walkSchema(kind.recursion.body, `${location}<${kind.recursion.name}>`, walk);

      return;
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
    case "nodeOutcome":
    case "none":
    case "plainDate":
    case "plainDateTime":
    case "plainTime":
    case "runEndHookInput":
    case "stepEndHookInput":
    case "string":
    case "uuid":
      return;
  }
}

/** Adds the record union records of one declared type at `location` under the check subject `subject`. Pure. */
export function collectRecordUnions(
  subject: string,
  location: string,
  schema: Schema<unknown>,
  out: RecordUnionWire[],
): void {
  walkSchema(asSchemaInternal(schema), location, { subject, out, entered: new Set() });
}
