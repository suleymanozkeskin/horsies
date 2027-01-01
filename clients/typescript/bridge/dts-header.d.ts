/* The declarations of the native addon of Perennial, written by `napi build`. */
/* eslint-disable */

/** The answer of every addon function: its value, or why it threw. */
export type NativeEnvelope<T> =
  | { kind: 'value'; value: T }
  | { kind: 'thrown'; thrown: NativeThrown }

/** The answer of a byte check: the passed check, or one refusal. A code belongs to one member of this union. */
export type NativePackedCheckResult =
  | { ok: true; hazardsBuf?: Uint8Array; pathKeys?: Array<string>; splits?: Uint32Array; otherMemberOrder?: true }
  | {
      ok: false
      code:
        | 'NOT_UTF8'
        | 'BYTES_NOT_JSON'
        | 'LONE_SURROGATE'
        | 'NON_STANDARD_CONSTANT'
        | 'NON_FINITE_FLOAT'
        | 'INTEGER_TOO_LONG'
        | 'TOO_DEEP'
        | 'ENGINE_KEY'
      reason: string
    }
  | { ok: false; code: 'DUPLICATE_KEY'; reason: string; byteOffset: number }
  | { ok: false; code: 'MEMBER_MISSING'; path: string; nodeId: number; member: string }
  | { ok: false; code: 'NO_UNION_BRANCH'; path: string; nodeId: number; ambiguous: boolean }
  | { ok: false; code: 'WRONG_KIND' | 'VALUE_REFUSED' | 'MEMBER_NOT_IN_TYPE'; path: string; nodeId: number }
