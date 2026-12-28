// `ERROR_DATA_MEMBER_RESERVED`: the data of a declared error has a member `kind`. A declared error is one flat object whose
// `kind` is the code of the error, so such a member would replace the code, and a reader would see another error.

import type { SchemaInternal } from "../engine/schema.ts";
import type { AnyErrorDefinition, Schema } from "../engine/types.ts";

/** The member of a declared error that holds its code. */
const CODE_MEMBER = "kind";

/** The schema of the data of the declared error `error`; `undefined` for an error with no data. Pure. */
export function errorDataSchemaOf(error: AnyErrorDefinition): Schema<unknown> | undefined {
  // SAFETY: `defineError` builds each error definition with the schema of its data, when it has data.
  return (error as AnyErrorDefinition & { readonly _dataSchema?: Schema<unknown> | undefined })._dataSchema;
}

/** Whether a value of `schema` can have the declared top-level member `kind`. A schema that names no closed list of
 * members (JSON, a map) does not tell, and gives `false`. Pure. */
export function declaresCodeMember(schema: SchemaInternal<unknown>): boolean {
  const pending: SchemaInternal<unknown>[] = [schema];

  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    const kind = next._kind;

    switch (kind.tag) {
      case "object":
        if (Object.hasOwn(kind.fields, CODE_MEMBER)) {
          return true;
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
      case "plainDate":
      case "plainDateTime":
      case "plainTime":
      case "runEndHookInput":
      case "stepEndHookInput":
      case "string":
      case "uuid":
        break;
    }
  }

  return false;
}

/** The detail of the problem of the error with the code `code`. Pure. */
export function codeMemberDetail(code: string): string {
  return `the data of the error ${code} has the member \`${CODE_MEMBER}\`, which holds the code of the error`;
}
