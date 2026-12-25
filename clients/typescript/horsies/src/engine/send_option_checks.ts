// The options of a send or a start that the wire cannot carry: a count that is no whole number, and a time that is not
// a safe number of microseconds. The core refuses the bounds of a count and of a time; these cases never reach it.

import { firstRefusedArgument } from "./call_arguments.ts";
import { itemKeys, unknownOption } from "./option_keys.ts";
import type { RetentionInternal } from "./definitions.ts";
import type { Deadline, Duration, Once, Retention } from "./types.ts";
import { firstTextNotUtf8, onceKeyText } from "./text_utf8.ts";
import { isTime, timeToMicros } from "./value_kinds.ts";
import type { Instant } from "./value_kinds.ts";

export interface SendOptionRefusal {
  readonly code: "COUNT_OUT_OF_RANGE" | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
  readonly field: string;
  readonly message: string;
}

/** The options of a send, a start and a signal-or-start that this check reads. The deadline of a workflow is a length. */
interface CheckedOptions {
  readonly priority?: number | undefined;
  readonly retention?: Retention | undefined;
  readonly delay?: Duration | Date | Instant | undefined;
  readonly deadline?: Deadline | Duration | Date | Instant | undefined;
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

  // SAFETY: a retention is made by `Retention`, which builds a `RetentionInternal`.
  const retention = options.retention as unknown as RetentionInternal | undefined;
  const count = firstRefusedArgument({ counts: { priority: options.priority, retention: retention?._days } });

  if (count !== undefined) {
    return { code: "COUNT_OUT_OF_RANGE", field: count.field, message: count.message };
  }

  return timeRefusal("delay", options.delay) ?? timeRefusal("deadline", timeOfDeadline(options.deadline));
}

/** The first argument of a batch item that the wire cannot carry: its key text, else one of its options. Pure. */
export function firstItemRefusal(
  item: CheckedOptions & { readonly key?: Once | undefined },
  known: Readonly<Record<string, true>>,
): SendOptionRefusal | { readonly code: "TEXT_NOT_UTF8"; readonly field: string; readonly message: string } | undefined {
  const notUtf8 = firstTextNotUtf8({ key: onceKeyText(item.key) });

  return notUtf8 !== undefined ? { code: "TEXT_NOT_UTF8", ...notUtf8 } : firstSendOptionRefusal(item, itemKeys(known));
}

/** The time that a deadline names, or `undefined` for a deadline that is a length, or for none. */
function timeOfDeadline(deadline: Deadline | Duration | Date | Instant | undefined): Date | Instant | undefined {
  if (deadline === undefined || isTime(deadline)) {
    return deadline;
  }

  // `Deadline` keeps the time that it names in `_instant`. A deadline that is a length, and a `Duration`, name none.
  return "_instant" in deadline && isTime(deadline._instant) ? deadline._instant : undefined;
}

/** The refusal of a time that is no valid `Date`, or whose microseconds are past the safe range. */
function timeRefusal(field: string, time: Duration | Date | Instant | undefined): SendOptionRefusal | undefined {
  return isTime(time) && !Number.isSafeInteger(timeToMicros(time))
    ? { code: "DUE_TIME_OVER_MAXIMUM", field, message: `the ${field} names a time that is not a safe number of microseconds` }
    : undefined;
}
