/* The declarations of the native addon of Perennial, written by `napi build`. */
/* eslint-disable */

/** The answer of every addon function: its value, or why it threw. */
export type NativeEnvelope<T> =
  | { kind: 'value'; value: T }
  | { kind: 'thrown'; thrown: NativeThrown }
