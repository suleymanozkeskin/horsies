// The arguments of a call that the wire cannot carry: a text that UTF-8 cannot encode, a count that is no whole number,
// and a time that is no valid `Date`. A call refuses them before it is built, with `InvalidCall` and the field that holds the argument. The core
// checks the bounds of every other text, count and time.

import type { WireCall } from "../_catalog/wire_common.ts";
import type { NativeWireReply } from "./bridge.ts";
import { UTF8_ENCODER } from "./ids.ts";
import { unknownOption } from "./option_keys.ts";
import { firstTextNotUtf8 } from "./text_utf8.ts";
import type { CallName } from "./types.ts";

/** The texts, the counts and the times of a call that a check reads, by the field that a refusal of each has. An absent argument
 * has nothing to check. */
export interface CheckedArguments {
  /** The options object that the program gave, with the keys that the call takes. */
  readonly options?: { readonly given: object | undefined; readonly known: Readonly<Record<string, true>> } | undefined;
  readonly texts?: Readonly<Record<string, string | null | undefined>> | undefined;
  readonly counts?: Readonly<Record<string, number | null | undefined>> | undefined;
  /** Each time as its microseconds since the Unix epoch (`timeToMicros`). An invalid `Date` has none: `NaN`. */
  readonly times?: Readonly<Record<string, number | null | undefined>> | undefined;
}

/** The first argument of a call that the wire cannot carry. */
export interface RefusedArgument {
  readonly code: "OPTION_KEY_UNKNOWN" | "TEXT_NOT_UTF8" | "COUNT_OUT_OF_RANGE" | "DUE_TIME_OVER_MAXIMUM";
  readonly field: string;
  readonly message: string;
}

/** The refusal of the count of `field` when it is no whole number of the safe integer range, or `undefined`. A count that
 * is `undefined` or `null` is absent and is not checked. Pure. */
export function countOutOfRange(field: string, count: number | null | undefined): RefusedArgument | undefined {
  return count !== undefined && count !== null && !Number.isSafeInteger(count)
    ? { code: "COUNT_OUT_OF_RANGE", field, message: `${field} ${String(count)} is not a whole number of the safe integer range` }
    : undefined;
}

/** The first text that UTF-8 cannot encode, else the first count that is no whole number of the safe range, else the first
 * time that is no safe number of microseconds, else `undefined`. Pure. */
export function firstRefusedArgument(args: CheckedArguments): RefusedArgument | undefined {
  const unknown = args.options === undefined ? undefined : unknownOption(args.options.given, args.options.known);

  if (unknown !== undefined) {
    return unknown;
  }

  if (args.texts !== undefined) {
    const notUtf8 = firstTextNotUtf8(args.texts);

    if (notUtf8 !== undefined) {
      return { code: "TEXT_NOT_UTF8", ...notUtf8 };
    }
  }

  const counts = args.counts;

  if (counts !== undefined) {
    for (const field in counts) {
      if (!Object.hasOwn(counts, field)) {
        continue;
      }

      const refused = countOutOfRange(field, counts[field]);

      if (refused !== undefined) {
        return refused;
      }
    }
  }

  const times = args.times;

  if (times !== undefined) {
    for (const field in times) {
      if (!Object.hasOwn(times, field)) {
        continue;
      }

      const micros = times[field];

      if (micros !== undefined && micros !== null && !Number.isSafeInteger(micros)) {
        return { code: "DUE_TIME_OVER_MAXIMUM", field, message: `${field} names a time that is not a safe number of microseconds` };
      }
    }
  }

  return undefined;
}

/** The refusal of an argument in the form of a reply of the core (`refusal_record.rs`): the caller reads one form for a
 * refusal of the client and for one of the core. Pure. */
export function refusedReply(call: CallName, refused: RefusedArgument): NativeWireReply {
  const record = {
    class: "InvalidCall",
    code: refused.code,
    retry: "AFTER_CALL_CHANGE",
    subject: { call, target: null },
    detail: refused.message,
    field: refused.field,
  };

  return { answered: false, meta: UTF8_ENCODER.encode(JSON.stringify(record)), values: new Uint8Array(0) };
}

/** The call that tells the core that the client refused `call` of a caller transaction itself, so that the transaction
 * can only roll back, as after a refusal of the core. Its reply is empty. Pure. */
export function callRefusedHere(call: CallName): WireCall {
  return { meta: UTF8_ENCODER.encode(JSON.stringify({ refused_by_client: call })), values: new Uint8Array(0) };
}
