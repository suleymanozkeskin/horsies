//! Renders `src/_catalog/wire_common.ts`: shared wire encoder, decoder,
//! operation metadata record, and refusal record parser used by all generated
//! wire modules.

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::module_text;

/// The stem of the generated common wire helpers module.
pub const WIRE_COMMON_MODULE: &str = "wire_common";

/// The generated `wire_common.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(
        WIRE_COMMON_MODULE,
        render_wire_common_module(),
    )]
}

const WIRE_COMMON_SECTIONS: &[&str] = &[
    r#"import { HorsiesDefect } from "../defect.ts";
import { CallName, DomainRefusalCode, RetryCondition } from "./catalog.ts";
import type { RefusalCode } from "./catalog.ts";"#,
    r#"const UTF8_ENCODER: TextEncoder = new TextEncoder();
const UTF8_DECODER: TextDecoder = new TextDecoder("utf-8", { fatal: true });
const EMPTY_BYTES: Uint8Array = new Uint8Array(0);
const CANONICAL_UUID_PATTERN: RegExp = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/u;
const DECIMAL_INTEGER_PATTERN: RegExp = /^-?(?:0|[1-9]\d*)$/u;"#,
    r#"const REFUSAL_RESERVED_KEYS: ReadonlySet<string> = new Set([
  "class",
  "code",
  "retry",
  "subject",
  "detail",
  "field",
]);"#,
    r#"const CALL_NAMES: ReadonlySet<CallName> = new Set(Object.values(CallName));
const RETRY_CONDITIONS: ReadonlySet<RetryCondition> = new Set(Object.values(RetryCondition));
const DOMAIN_REFUSAL_CODES: ReadonlySet<DomainRefusalCode> = new Set(Object.values(DomainRefusalCode));"#,
    r#"/** One JSON value carried inside wire metadata. */
export type WireJson =
  | null
  | boolean
  | number
  | bigint
  | string
  | WireSlot
  | ReadonlyArray<WireJson>
  | WireJsonObject;"#,
    r#"/** One JSON object carried inside wire metadata. */
export interface WireJsonObject {
  readonly [key: string]: WireJson;
}"#,
    r#"/**
 * A defect: wire bytes from horsies-core do not match the schema that this build was generated from. The core
 * answered a shape that this build does not know (a missing member, an unknown tag or choice). `cause` names the
 * wire field or the fact.
 */
export class WireDecodeError extends HorsiesDefect {
  constructor(cause: string) {
    super("wire decode", cause);
    this.name = "WireDecodeError";
  }
}

/** A defect: a request reached the generated wire encoder in a form that the call must have refused first. */
export class WireEncodeError extends HorsiesDefect {
  constructor(cause: string) {
    super("wire encode", cause);
    this.name = "WireEncodeError";
  }
}"#,
    r#"/** One call in its wire form: UTF-8 JSON metadata plus concatenated value slots. */
export interface WireCall {
  readonly meta: Uint8Array;
  readonly values: Uint8Array;
}"#,
    r#"/** Reference to a contiguous byte range inside the value buffer of a wire call. */
export interface WireSlot {
  readonly offset: number;
  readonly length: number;
}"#,
    r#"/** Metadata of one core wire operation. */
export interface OperationMeta {
  readonly name: string;
  readonly rustType: string;
  readonly callName: CallName;
  readonly entry: "client" | "caller_transaction";
  readonly reachedFrom: "app_only" | "app_and_attempt";
  readonly refusals: ReadonlyArray<RefusalCode>;
}"#,
    r#"/** The members that every refusal record has. */
export interface RefusalFacts {
  readonly retry: RetryCondition;
  readonly call: CallName;
  readonly target: WireJsonObject | null;
  readonly detail: string;
  readonly payload: WireJsonObject;
}"#,
    r#"/** A refusal whose code is in no shared code list. horsies-core writes the name of its kind as the class, and the code
 * names the same kind. */
export interface DomainRefusalRecord extends RefusalFacts {
  readonly refusalClass: "Domain";
  readonly code: DomainRefusalCode;
}"#,
    r#"/** Decoded wire refusal record produced by horsies-core. The code of a class with a shared code list is text: the
 * client writes the refusals of its own checks in this form too, with codes that horsies-core does not have. */
export type RefusalRecord =
  | (RefusalFacts & { readonly refusalClass: "Transient" | "Deploy"; readonly code: string })
  | (RefusalFacts & { readonly refusalClass: "InvalidCall"; readonly code: string; readonly field: string })
  | DomainRefusalRecord;"#,
    r#"function isPlainObject(value: WireJson | undefined): value is WireJsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}"#,
    r#"function strictJsonReplacer(_key: string, value: WireJson): WireJson {
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new WireEncodeError("wire JSON does not allow non-finite numbers");
  }

  if (typeof value === "bigint") {
    throw new WireEncodeError("wire JSON does not allow an integer outside the safe range");
  }

  return value;
}"#,
    r#"/** Any run of digits that can be an integer above the safe range (2^53 has 16 digits, microseconds since the epoch too). */
const LONG_DIGITS = /\d{17}/;

/** A whole number in the text of a JSON number: no fraction and no exponent. */
const WHOLE_NUMBER = /^-?\d+$/;

// SAFETY: every supported runtime gives the text of a number to the reviver as `context.source`; the types of the standard
// library do not name that parameter.
const parseWithSource = JSON.parse as (
  text: string,
  reviver: (key: string, value: WireJson, context: { readonly source?: string }) => WireJson,
) => WireJson;

/** Parses JSON as `JSON.parse` does, and keeps an integer outside the safe range exact, as a `bigint`. The times of an
 * event are such integers (nanoseconds since the epoch). */
export function parseExactJson(text: string): WireJson {
  if (!LONG_DIGITS.test(text)) {
    return JSON.parse(text);
  }

  return parseWithSource(text, (_key, value, context) =>
    typeof value === "number" && !Number.isSafeInteger(value) && context.source !== undefined && WHOLE_NUMBER.test(context.source)
      ? BigInt(context.source)
      : value,
  );
}

/** Parse UTF-8 JSON metadata bytes strictly, throwing `WireDecodeError` on failure. */
export function parseWireJson(meta: Uint8Array, label: string): WireJson {
  let text: string;

  try {
    text = UTF8_DECODER.decode(meta);
  } catch (err) {
    throw new WireDecodeError(`${label} is not valid UTF-8: ${String(err)}`);
  }

  try {
    return parseExactJson(text);
  } catch (err) {
    throw new WireDecodeError(`${label} is not valid JSON: ${String(err)}`);
  }
}"#,
    r#"/** Encodes metadata and collects value-slot bytes into one contiguous buffer. */
export class WireEncoder {
  readonly #chunks: Uint8Array[] = [];
  #totalBytes: number = 0;

  slot(data: Uint8Array): WireSlot {
    const offset = this.#totalBytes;
    const length = data.byteLength;
    this.#chunks.push(data);
    this.#totalBytes += length;

    return { offset, length };
  }

  epochMicros(value: number): number {
    if (!Number.isSafeInteger(value)) {
      throw new WireEncodeError(`epoch microseconds ${value} must be a safe integer`);
    }

    return value;
  }

  micros(value: number): number {
    if (!Number.isSafeInteger(value)) {
      throw new WireEncodeError(`duration microseconds ${value} must be a safe integer`);
    }

    return value;
  }

  finish(metaObj: WireJson): WireCall {
    const json = JSON.stringify(metaObj, strictJsonReplacer);

    if (json === undefined) {
      throw new WireEncodeError("wire metadata did not serialize to JSON");
    }

    const meta = UTF8_ENCODER.encode(json);

    if (this.#chunks.length === 0) {
      return { meta, values: EMPTY_BYTES };
    }

    const only = this.#chunks[0];

    if (this.#chunks.length === 1 && only !== undefined) {
      return { meta, values: only };
    }

    const values = new Uint8Array(this.#totalBytes);
    let offset = 0;

    for (const chunk of this.#chunks) {
      values.set(chunk, offset);
      offset += chunk.byteLength;
    }

    return { meta, values };
  }
}"#,
    r#"/** Decodes parsed JSON metadata and slices value slots from a value buffer. */
export class WireDecoder {
  readonly #values: Uint8Array;

  constructor(values: Uint8Array) {
    this.#values = values;
  }

  expectJson(raw: WireJson | undefined, path: string): WireJson {
    if (raw === undefined) {
      throw new WireDecodeError(`${path}: missing JSON value`);
    }

    return raw;
  }

  expectObject(raw: WireJson | undefined, path: string): WireJsonObject {
    if (!isPlainObject(raw)) {
      throw new WireDecodeError(`${path}: expected object, got ${typeof raw}`);
    }

    return raw;
  }

  expectArray(raw: WireJson | undefined, path: string): ReadonlyArray<WireJson> {
    if (!Array.isArray(raw)) {
      throw new WireDecodeError(`${path}: expected array, got ${typeof raw}`);
    }

    return raw;
  }

  expectBool(raw: WireJson | undefined, path: string): boolean {
    if (typeof raw !== "boolean") {
      throw new WireDecodeError(`${path}: expected boolean, got ${typeof raw}`);
    }

    return raw;
  }

  expectInt(raw: WireJson | undefined, path: string): number {
    if (typeof raw !== "number" || !Number.isSafeInteger(raw)) {
      throw new WireDecodeError(`${path}: expected safe integer, got ${typeof raw}`);
    }

    return raw;
  }

  expectDecimalBigInt(raw: WireJson | undefined, path: string): bigint {
    const text = this.expectStr(raw, path);

    if (!DECIMAL_INTEGER_PATTERN.test(text)) {
      throw new WireDecodeError(`${path}: invalid decimal integer ${JSON.stringify(text)}`);
    }

    return BigInt(text);
  }

  expectStr(raw: WireJson | undefined, path: string): string {
    if (typeof raw !== "string") {
      throw new WireDecodeError(`${path}: expected string, got ${typeof raw}`);
    }

    return raw;
  }

  expectChoice<T extends string>(
    raw: WireJson | undefined,
    allowed: ReadonlySet<T> | ReadonlyArray<T>,
    path: string,
  ): T {
    const text = this.expectStr(raw, path);

    if ("has" in allowed) {
      // SAFETY: `ReadonlySet<T>.has` verifies membership in the closed choice union `T`.
      if (allowed.has(text as T)) {
        // SAFETY: membership verified on the line above.
        return text as T;
      }
    } else {
      for (let i = 0; i < allowed.length; i += 1) {
        if (allowed[i] === text) {
          // SAFETY: exact equality with a member of `ReadonlyArray<T>`.
          return text as T;
        }
      }
    }

    throw new WireDecodeError(`${path}: unexpected choice ${JSON.stringify(text)}`);
  }

  expectUuid(raw: WireJson | undefined, path: string): string {
    const text = this.expectStr(raw, path);

    if (!CANONICAL_UUID_PATTERN.test(text)) {
      throw new WireDecodeError(`${path}: invalid UUID ${JSON.stringify(text)}`);
    }

    return text;
  }

  expectEpochMicros(raw: WireJson | undefined, path: string): number {
    return this.expectInt(raw, path);
  }

  expectMicros(raw: WireJson | undefined, path: string): number {
    return this.expectInt(raw, path);
  }

  expectSlot(raw: WireJson | undefined, path: string): Uint8Array {
    const obj = this.expectObject(raw, path);
    const offset = this.expectInt(obj["offset"], `${path}.offset`);
    const length = this.expectInt(obj["length"], `${path}.length`);
    const end = offset + length;

    if (offset < 0 || length < 0 || end > this.#values.byteLength) {
      throw new WireDecodeError(
        `${path}: slot [${offset}..${end}] outside value buffer of ${this.#values.byteLength} bytes`,
      );
    }

    return this.#values.subarray(offset, end);
  }
}"#,
    r#"/** Parse `{"answer": ...}` from reply metadata bytes and return the answer value. */
export function decodeAnswerEnvelope(meta: Uint8Array): WireJson {
  const parsed = parseWireJson(meta, "answer metadata");

  if (!isPlainObject(parsed) || !Object.hasOwn(parsed, "answer")) {
    throw new WireDecodeError("answer metadata missing \"answer\" member");
  }

  const answer = parsed["answer"];

  if (answer === undefined) {
    throw new WireDecodeError("answer metadata missing \"answer\" member");
  }

  return answer;
}"#,
    r#"function decodeRefusalFacts(dec: WireDecoder, obj: WireJsonObject): RefusalFacts {
  const subject = dec.expectObject(obj["subject"], "refusal.subject");
  const rawTarget = subject["target"];
  const payload: Record<string, WireJson> = {};

  for (const [key, value] of Object.entries(obj)) {
    if (!REFUSAL_RESERVED_KEYS.has(key)) {
      payload[key] = value;
    }
  }

  return {
    retry: dec.expectChoice(obj["retry"], RETRY_CONDITIONS, "refusal.retry"),
    call: dec.expectChoice(subject["call"], CALL_NAMES, "refusal.subject.call"),
    target: rawTarget === undefined || rawTarget === null ? null : dec.expectObject(rawTarget, "refusal.subject.target"),
    detail: dec.expectStr(obj["detail"], "refusal.detail"),
    payload,
  };
}"#,
    r#"/** Parse a core refusal JSON record into a structured `RefusalRecord`. */
export function decodeRefusalRecord(meta: Uint8Array): RefusalRecord {
  const parsed = parseWireJson(meta, "refusal metadata");
  const dec = new WireDecoder(EMPTY_BYTES);
  const obj = dec.expectObject(parsed, "refusal");
  const facts = decodeRefusalFacts(dec, obj);
  const refusalClass = dec.expectStr(obj["class"], "refusal.class");

  switch (refusalClass) {
    case "Transient":
    case "Deploy":
      return { ...facts, refusalClass, code: dec.expectStr(obj["code"], "refusal.code") };
    case "InvalidCall":
      return {
        ...facts,
        refusalClass,
        code: dec.expectStr(obj["code"], "refusal.code"),
        field: dec.expectStr(obj["field"], "refusal.field"),
      };
    default:
      return { ...facts, refusalClass: "Domain", code: dec.expectChoice(obj["code"], DOMAIN_REFUSAL_CODES, "refusal.code") };
  }
}"#,
];

/// Render the full text of `wire_common.ts`. Pure.
pub fn render_wire_common_module() -> String {
    let sections: Vec<String> = WIRE_COMMON_SECTIONS
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    module_text(&sections)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_common_exports_all_required_symbols() {
        let rendered = render_wire_common_module();
        for symbol in [
            "export class WireDecodeError",
            "export class WireEncodeError",
            "export interface WireCall",
            "export interface WireSlot",
            "export interface OperationMeta",
            "export interface DomainRefusalRecord",
            "export type RefusalRecord",
            "export class WireEncoder",
            "export class WireDecoder",
            "export function decodeAnswerEnvelope",
            "export function decodeRefusalRecord",
        ] {
            assert!(rendered.contains(symbol), "missing {symbol}");
        }
    }
}
