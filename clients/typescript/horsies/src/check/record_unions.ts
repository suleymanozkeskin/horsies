// The record union shapes of the declared wire types: the input of the core check `RECORD_UNION_MEMBERS_OVERLAP`.
// A record is an `object` schema; a union declaration holds its object members in declaration order. A field literal
// carries a kind prefix (`s:` text, `i:` integer, `n:` null) so the tokens `i:1` and `s:1` differ.

import { asSchemaInternal } from "../engine/schema.ts";
import type { SchemaKind } from "../engine/schema.ts";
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

type ObjectKind = Extract<SchemaKind, { readonly tag: "object" }>;

function sortedTokens(tokens: readonly string[]): readonly string[] {
  return [...new Set(tokens)].sort();
}

function literalTokens(kind: SchemaKind): readonly string[] | null {
  switch (kind.tag) {
    case "enum":
      return sortedTokens(kind.values.map((value) => `s:${value}`));
    case "intEnum":
      return sortedTokens(kind.values.map((value) => `i:${value}`));
    case "none":
      return ["n"];
    case "optional":
      return literalTokens(kind.inner._kind);
    case "union": {
      const tokens: string[] = [];

      for (const variant of kind.variants) {
        const sub = literalTokens(variant._kind);

        if (sub === null) {
          return null;
        }

        tokens.push(...sub);
      }

      return sortedTokens(tokens);
    }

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
    case "object":
    case "plainDate":
    case "plainDateTime":
    case "plainTime":
    case "runEndHookInput":
    case "stepEndHookInput":
    case "string":
    case "uuid":
      return null;
  }
}

/** The member of a record union that the object schema `kind` declares: its accepted, required and literal fields. Pure. */
function recordUnionMember(kind: ObjectKind): RecordMemberWire {
  const fields = Object.keys(kind.fields).sort();
  const required = fields.filter((name) => kind.fields[name]?._kind.tag !== "optional");
  const literals: RecordLiteralFieldWire[] = [];

  for (const name of fields) {
    const field = kind.fields[name];

    if (field === undefined) {
      continue;
    }

    const tokens = literalTokens(field._kind);

    if (tokens !== null) {
      literals.push({ name, values: tokens });
    }
  }

  return { name: "object", fields, required, literals };
}

function walkSchema(schema: Schema<unknown>, location: string, subject: string, out: RecordUnionWire[]): void {
  const kind = asSchemaInternal(schema)._kind;

  switch (kind.tag) {
    case "object": {
      for (const [name, field] of Object.entries(kind.fields)) {
        walkSchema(field, `${location}.${name}`, subject, out);
      }

      return;
    }

    case "array":
      walkSchema(kind.item, `${location}[]`, subject, out);

      return;
    case "map":
      walkSchema(kind.value, `${location}{}`, subject, out);

      return;
    case "optional":
      walkSchema(kind.inner, location, subject, out);

      return;
    case "union": {
      const records: ObjectKind[] = [];

      for (const variant of kind.variants) {
        if (variant._kind.tag === "object") {
          records.push(variant._kind);
        }
      }

      if (records.length >= 2) {
        out.push({ subject, location, members: records.map(recordUnionMember) });
      }

      for (const variant of kind.variants) {
        walkSchema(variant, location, subject, out);
      }

      return;
    }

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

/** Adds the record union shapes of one declared type at `location` under the check subject `subject`. Pure. */
export function collectRecordUnions(
  subject: string,
  location: string,
  schema: Schema<unknown>,
  out: RecordUnionWire[],
): void {
  walkSchema(schema, location, subject, out);
}
