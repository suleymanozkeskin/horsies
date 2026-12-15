//! Renders `src/_catalog/wire_common.ts`: shared wire encoder, decoder,
//! operation metadata record, and refusal record parser used by all generated
//! wire modules.

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::module_text;

/// The stem of the generated common wire helpers module.
pub const WIRE_COMMON_MODULE: &str = "wire_common";

/// The generated `wire_common.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(WIRE_COMMON_MODULE, render_wire_common_module())]
}

const WIRE_COMMON_SECTIONS: &[&str] = &[
    r#"import type { CallName, RefusalCode } from "./catalog.ts";"#,
    r#"const UTF8_ENCODER: TextEncoder = new TextEncoder();
const UTF8_DECODER: TextDecoder = new TextDecoder("utf-8", { fatal: true });
const CANONICAL_UUID_PATTERN: RegExp = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/u;
const DECIMAL_INTEGER_PATTERN: RegExp = /^-?(?:0|[1-9]\d*)$/u;
const MAX_SAFE_INTEGER_BIGINT: bigint = 9_007_199_254_740_991n;
const MIN_SAFE_INTEGER_BIGINT: bigint = -9_007_199_254_740_991n;
const NANOS_PER_MICRO: bigint = 1000n;
const NANOS_PER_MILLI: bigint = 1_000_000n;
const NANOS_PER_SECOND: bigint = 1_000_000_000n;
const NANOS_PER_MINUTE: bigint = 60_000_000_000n;
const NANOS_PER_HOUR: bigint = 3_600_000_000_000n;
const NANOS_PER_DAY: bigint = 86_400_000_000_000n;
const MICROS_PER_SECOND: number = 1_000_000;
const MICROS_PER_MILLI: number = 1000;"#,
    r#"const REFUSAL_RESERVED_KEYS: ReadonlySet<string> = new Set([
  "class",
  "code",
  "retry",
  "subject",
  "detail",
  "field",
]);"#,
    r#"/** One JSON value carried inside wire metadata. */
export type WireJson =
  | null
  | boolean
  | number
  | string
  | WireSlot
  | ReadonlyArray<WireJson>
  | WireJsonObject;"#,
    r#"/** One JSON object carried inside wire metadata. */
export interface WireJsonObject {
  readonly [key: string]: WireJson;
}"#,
    r#"/** Raised when wire bytes from horsies-core do not match the generated schema. */
export class WireDecodeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WireDecodeError";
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
    r#"/** Decoded wire refusal record produced by horsies-core. */
export interface RefusalRecord {
  readonly refusalClass: string;
  readonly code: string;
  readonly retry: string;
  readonly call: string;
  readonly target: WireJsonObject | null;
  readonly detail: string;
  readonly field: string | null;
  readonly payload: WireJsonObject;
}"#,
    r#"function isPlainObject(value: WireJson | undefined): value is WireJsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}"#,
    r#"function strictJsonReplacer(_key: string, value: WireJson): WireJson {
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new RangeError("wire JSON does not allow non-finite numbers");
  }

  return value;
}"#,
    r#"/** Parse UTF-8 JSON metadata bytes strictly, throwing `WireDecodeError` on failure. */
export function parseWireJson(meta: Uint8Array, label: string): WireJson {
  let text: string;

  try {
    text = UTF8_DECODER.decode(meta);
  } catch (err) {
    throw new WireDecodeError(`${label} is not valid UTF-8: ${String(err)}`);
  }

  try {
    return JSON.parse(text);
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

  epochMicros(value: Temporal.Instant): number {
    const nanos = value.epochNanoseconds;
    const quotient = nanos / NANOS_PER_MICRO;
    const remainder = nanos % NANOS_PER_MICRO;
    const micros = remainder < 0n ? quotient - 1n : quotient;

    if (micros < MIN_SAFE_INTEGER_BIGINT || micros > MAX_SAFE_INTEGER_BIGINT) {
      throw new RangeError(`epoch microseconds ${micros} outside safe integer range`);
    }

    return Number(micros);
  }

  micros(value: Temporal.Duration): number {
    if (value.years !== 0 || value.months !== 0 || value.weeks !== 0) {
      throw new RangeError("duration on wire must not carry years, months, or weeks");
    }

    const nanos =
      BigInt(value.days) * NANOS_PER_DAY +
      BigInt(value.hours) * NANOS_PER_HOUR +
      BigInt(value.minutes) * NANOS_PER_MINUTE +
      BigInt(value.seconds) * NANOS_PER_SECOND +
      BigInt(value.milliseconds) * NANOS_PER_MILLI +
      BigInt(value.microseconds) * NANOS_PER_MICRO +
      BigInt(value.nanoseconds);
    const micros = nanos / NANOS_PER_MICRO;

    if (micros < MIN_SAFE_INTEGER_BIGINT || micros > MAX_SAFE_INTEGER_BIGINT) {
      throw new RangeError(`duration microseconds ${micros} outside safe integer range`);
    }

    return Number(micros);
  }

  finish(metaObj: WireJson): WireCall {
    const json = JSON.stringify(metaObj, strictJsonReplacer);

    if (json === undefined) {
      throw new RangeError("wire metadata did not serialize to JSON");
    }

    const meta = UTF8_ENCODER.encode(json);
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
    allowed: ReadonlyArray<T>,
    path: string,
  ): T {
    const text = this.expectStr(raw, path);
    const matched = allowed.find((candidate) => candidate === text);

    if (matched === undefined) {
      throw new WireDecodeError(`${path}: unexpected choice ${JSON.stringify(text)}`);
    }

    return matched;
  }

  expectUuid(raw: WireJson | undefined, path: string): string {
    const text = this.expectStr(raw, path);

    if (!CANONICAL_UUID_PATTERN.test(text)) {
      throw new WireDecodeError(`${path}: invalid UUID ${JSON.stringify(text)}`);
    }

    return text;
  }

  expectEpochMicros(raw: WireJson | undefined, path: string): Temporal.Instant {
    const micros = this.expectInt(raw, path);

    return Temporal.Instant.fromEpochNanoseconds(BigInt(micros) * NANOS_PER_MICRO);
  }

  expectMicros(raw: WireJson | undefined, path: string): Temporal.Duration {
    const micros = this.expectInt(raw, path);
    const seconds = Math.trunc(micros / MICROS_PER_SECOND);
    const remMicros = micros % MICROS_PER_SECOND;
    const milliseconds = Math.trunc(remMicros / MICROS_PER_MILLI);
    const microseconds = remMicros % MICROS_PER_MILLI;

    return Temporal.Duration.from({ seconds, milliseconds, microseconds });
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

    return this.#values.slice(offset, end);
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
    r#"/** Parse a core refusal JSON record into a structured `RefusalRecord`. */
export function decodeRefusalRecord(meta: Uint8Array): RefusalRecord {
  const parsed = parseWireJson(meta, "refusal metadata");
  const dec = new WireDecoder(new Uint8Array(0));
  const obj = dec.expectObject(parsed, "refusal");
  const refusalClass = dec.expectStr(obj["class"], "refusal.class");
  const code = dec.expectStr(obj["code"], "refusal.code");
  const retry = dec.expectStr(obj["retry"], "refusal.retry");
  const subject = dec.expectObject(obj["subject"], "refusal.subject");
  const call = dec.expectStr(subject["call"], "refusal.subject.call");
  const rawTarget = subject["target"];
  const target = rawTarget === undefined || rawTarget === null ? null : dec.expectObject(rawTarget, "refusal.subject.target");
  const detail = dec.expectStr(obj["detail"], "refusal.detail");
  const rawField = obj["field"];
  const field = rawField === undefined || rawField === null ? null : dec.expectStr(rawField, "refusal.field");
  const payload: Record<string, WireJson> = {};

  for (const [key, value] of Object.entries(obj)) {
    if (!REFUSAL_RESERVED_KEYS.has(key)) {
      payload[key] = value;
    }
  }

  return {
    refusalClass,
    code,
    retry,
    call,
    target,
    detail,
    field,
    payload,
  };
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
            "export interface WireCall",
            "export interface WireSlot",
            "export interface OperationMeta",
            "export interface RefusalRecord",
            "export class WireEncoder",
            "export class WireDecoder",
            "export function decodeAnswerEnvelope",
            "export function decodeRefusalRecord",
        ] {
            assert!(rendered.contains(symbol), "missing {symbol}");
        }
    }
}
