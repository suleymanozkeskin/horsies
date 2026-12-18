// The value types that the npm package tools share: a parsed JSON document, the outcome of a step that can fail, and the
// checks that narrow an unknown value. The tools read files and tool output, so they carry their own small types and
// import nothing from the client under test.

/** A parsed JSON document. */
export type ParsedJson =
  | null
  | boolean
  | number
  | string
  | readonly ParsedJson[]
  | { readonly [key: string]: ParsedJson };

/** The outcome of a step that can fail: the value, or one error of a closed union. */
export type Result<T, E> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: E };

/** Whether `value` is a string. Pure. */
export function isString(value: unknown): value is string {
  return typeof value === "string";
}

/** Whether `value` is an array. Pure. */
export function isArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

/**
 * Whether `value` holds data only: an object that is not an array, whose prototype is `Object.prototype` or `null`,
 * and that has no symbol key. Pure.
 */
export function isPlainObject(value: unknown): value is Readonly<Record<string, unknown>> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }

  const prototype: unknown = Object.getPrototypeOf(value);

  return (prototype === Object.prototype || prototype === null) && Object.getOwnPropertySymbols(value).length === 0;
}
