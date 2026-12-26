// The options of a send or a start that the wire cannot carry: a count that is no whole number, and a time that is not
// a safe number of microseconds. The core refuses the bounds of a count and of a time; these cases never reach it.

import { itemKeys, unknownOption } from "./option_keys.ts";
import type { RetentionInternal } from "./definitions.ts";
import type { Duration, Once, Retention, StartBy } from "./types.ts";
import { hasLoneSurrogate, onceKeyText } from "./text_utf8.ts";
import { isTime, timeToMicros } from "./value_kinds.ts";
import type { Instant } from "./value_kinds.ts";

export interface SendOptionRefusal {
  readonly code: "COUNT_OUT_OF_RANGE" | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
  readonly field: string;
  readonly message: string;
}

/** The options of a send, a start and a signal-or-start that this check reads. `startBy` is an
 * option of a task call, and `deadline` one of a workflow call. */
interface CheckedOptions {
  readonly priority?: number | undefined;
  readonly retention?: Retention | undefined;
  readonly delay?: Duration | Date | Instant | undefined;
  readonly startBy?: StartBy | undefined;
  readonly deadline?: Duration | Date | Instant | undefined;
}

/** The first key that the call does not take (`known`), else the first option that the wire cannot carry, or
 * `undefined`. Pure. */
export function firstSendOptionRefusal(
  options: CheckedOptions | undefined,
  known: Readonly<Record<string, true>>,
): SendOptionRefusal | undefined {
  if (options === undefined) {
    return undefined;
  }

  const unknown = unknownOption(options, known);

  if (unknown !== undefined) {
    return unknown;
  }

  const priority = options.priority;

  if (priority !== undefined && !Number.isSafeInteger(priority)) {
    return {
      code: "COUNT_OUT_OF_RANGE",
      field: "priority",
      message: `priority ${String(priority)} is not a whole number of the safe integer range`,
    };
  }

  // SAFETY: a retention is made by `Retention`, which builds a `RetentionInternal`.
  const retention = options.retention as unknown as RetentionInternal | undefined;
  const retentionDays = retention?._days;

  if (retentionDays !== undefined && !Number.isSafeInteger(retentionDays)) {
    return {
      code: "COUNT_OUT_OF_RANGE",
      field: "retention",
      message: `retention ${String(retentionDays)} is not a whole number of the safe integer range`,
    };
  }

  return (
    timeRefusal("delay", options.delay) ??
    timeRefusal("startBy", timeOfStartBy(options.startBy)) ??
    timeRefusal("deadline", options.deadline)
  );
}

/** The first argument of a batch item that the wire cannot carry: its key text, else one of its options. Pure. */
export function firstItemRefusal(
  item: CheckedOptions & { readonly key?: Once | undefined },
  known: Readonly<Record<string, true>>,
): SendOptionRefusal | { readonly code: "TEXT_NOT_UTF8"; readonly field: string; readonly message: string } | undefined {
  const keyText = onceKeyText(item.key);

  if (keyText !== undefined && hasLoneSurrogate(keyText)) {
    return { code: "TEXT_NOT_UTF8", field: "key", message: "key has a character that UTF-8 cannot encode (a lone surrogate)" };
  }

  return firstSendOptionRefusal(item, itemKeys(known));
}

/** The time that a start bound names, or `undefined` for a bound that is a length, or for none. */
function timeOfStartBy(startBy: StartBy | undefined): Date | Instant | undefined {
  // The builders keep the time that a bound names in `_instant`; a bound that is a length has none.
  return startBy !== undefined && "_instant" in startBy && isTime(startBy._instant) ? startBy._instant : undefined;
}

/** The refusal of a time that is no valid `Date`, or whose microseconds are past the safe range. */
function timeRefusal(field: string, time: Duration | Date | Instant | undefined): SendOptionRefusal | undefined {
  return isTime(time) && !Number.isSafeInteger(timeToMicros(time))
    ? { code: "DUE_TIME_OVER_MAXIMUM", field, message: `the ${field} names a time that is not a safe number of microseconds` }
    : undefined;
}
