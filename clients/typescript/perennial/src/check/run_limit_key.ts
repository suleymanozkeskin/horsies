// `RUN_LIMIT_KEY_OF_ANOTHER_INPUT`: a run limit with a key names an input field that the input of its definition does not
// have. The core reads the key of a scheduled run and of a graph node from this field of the stored input.

import type { SchemaInternal } from "../engine/schema.ts";

/** What the schema of an input says about one top-level field. */
type FieldOfInput =
  | { readonly kind: "EACH_INPUT_HAS_IT" }
  /** An input of the schema has other fields, or none. `fields` are the names that it has. */
  | { readonly kind: "AN_INPUT_LACKS_IT"; readonly fields: readonly string[] }
  /** The schema names no closed list of fields (JSON, a map, the input of an end hook). */
  | { readonly kind: "NOT_KNOWN" };

function fieldOfInput(schema: SchemaInternal<unknown>, field: string): FieldOfInput {
  const pending: SchemaInternal<unknown>[] = [schema];
  let isKnown = true;

  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    const kind = next._kind;

    switch (kind.tag) {
      case "object":
        if (!Object.hasOwn(kind.fields, field)) {
          return { kind: "AN_INPUT_LACKS_IT", fields: Object.keys(kind.fields) };
        }

        break;
      case "optional":
        pending.push(kind.inner);
        break;
      case "union":
        pending.push(...kind.union.members);
        break;
      case "recursive":
        pending.push(kind.recursion.body);
        break;
      case "json":
      case "map":
      case "nodeOutcome":
      case "runEndHookInput":
      case "stepEndHookInput":
        isKnown = false;
        break;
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
      case "none":
      case "plainDate":
      case "plainDateTime":
      case "plainTime":
      case "string":
      case "uuid":
        return { kind: "AN_INPUT_LACKS_IT", fields: [] };
    }
  }

  return { kind: isKnown ? "EACH_INPUT_HAS_IT" : "NOT_KNOWN" };
}

/** Why the key field `field` of a run limit is not a field of the input, or `undefined` when it is one or the schema does
 * not tell. Pure. */
export function wrongKeyFieldDetail(schema: SchemaInternal<unknown>, field: string): string | undefined {
  const found = fieldOfInput(schema, field);

  switch (found.kind) {
    case "EACH_INPUT_HAS_IT":
    case "NOT_KNOWN":
      return undefined;
    case "AN_INPUT_LACKS_IT": {
      const has = found.fields.length === 0 ? "it has no fields" : `it has ${found.fields.join(", ")}`;

      return `the key of the run limit is the input field \`${field}\`, and the input does not have it: ${has}`;
    }
  }
}
