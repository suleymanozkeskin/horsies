// The schema functions of the client answer with a result. The old behaviour tests state each refusal as a throw of a
// `SchemaValidationError`: these wrappers turn a refusal of the result into that throw, with the message of the refusal.

import { decodeSchemaBytes as decodeSchemaBytesResult, encodeSchemaBytes as encodeSchemaBytesResult } from "../../perennial/src/engine/schema.ts";
import type { SchemaResult } from "../../perennial/src/engine/schema.ts";

export class SchemaValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SchemaValidationError";
  }
}

/** The stored form of `value` as `JSON.parse` reads it: for a value whose numbers that reader keeps. */
export function toWireJsonValue<T>(schema: Parameters<typeof encodeSchemaBytesResult<T>>[0], value: unknown): SchemaResult<unknown> {
  // SAFETY: the encode checks the value against the schema, so a value of another type gives a refusal.
  const encoded = encodeSchemaBytesResult(schema, value as T);

  return encoded.ok ? { ok: true, value: JSON.parse(new TextDecoder().decode(encoded.value)) as unknown } : encoded;
}

function unwrap<T>(result: SchemaResult<T>): T {
  if (!result.ok) {
    throw new SchemaValidationError(result.error.message);
  }

  return result.value;
}

export const decodeSchemaBytes = <T>(schema: Parameters<typeof decodeSchemaBytesResult<T>>[0], bytes: Uint8Array): T =>
  unwrap(decodeSchemaBytesResult(schema, bytes));

export const encodeSchemaBytes = <T>(schema: Parameters<typeof encodeSchemaBytesResult<T>>[0], value: T): Uint8Array =>
  unwrap(encodeSchemaBytesResult(schema, value));
