// The name of the argument that a refusal of a durable body names.
//
// The core writes the argument in the snake form to the context of every client (`match_key`). A program reads the form
// of its own language: `matchKey`, the text of the catalog `CallField`, as for the calls of the app.

import type { CallField } from "../_catalog/catalog.ts";
import type { CtxUnansweredReplyFailedErrorInvalidCall } from "../_catalog/wire_context.ts";

type WireCallField = CtxUnansweredReplyFailedErrorInvalidCall["field"];

/** `max_wait` as `maxWait`: each letter after a `_` is an uppercase letter. */
type CamelText<Text extends string> = Text extends `${infer Word}_${infer Rest}` ? `${Word}${Capitalize<CamelText<Rest>>}` : Text;

/** The argument in the form of TypeScript. The return type proves that each text of the core is in the catalog. Pure. */
export function callFieldOfWire(field: WireCallField): CallField {
  const camel = field.replace(/_([a-z])/gu, (_match, letter: string) => letter.toUpperCase());

  // SAFETY: `CamelText` states the change that the line above makes.
  return camel as CamelText<WireCallField>;
}
