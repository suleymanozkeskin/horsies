// The options of a send that the wire cannot carry: a number that must be whole, and a due time that is not a safe
// number of microseconds. The core refuses the bounds of a number; these two cases never reach it as a number.

import type { RetentionInternal } from "./definitions.ts";
import type { SendOptions } from "./types.ts";

export interface SendOptionRefusal {
  readonly code: "COUNT_OUT_OF_RANGE" | "DUE_TIME_OVER_MAXIMUM";
  readonly field: string;
  readonly message: string;
}

/** The first send option that the wire cannot carry, or `undefined`. Pure. */
export function firstSendOptionRefusal(options: Pick<SendOptions, "priority" | "retention" | "delay"> | undefined): SendOptionRefusal | undefined {
  if (options === undefined) {
    return undefined;
  }

  if (options.priority !== undefined && !Number.isInteger(options.priority)) {
    return { code: "COUNT_OUT_OF_RANGE", field: "priority", message: `priority ${String(options.priority)} is not a whole number` };
  }

  // SAFETY: a retention is made by `Retention`, which builds a `RetentionInternal`.
  const retention = options.retention as unknown as RetentionInternal | undefined;

  if (retention?._days !== undefined && !Number.isInteger(retention._days)) {
    return { code: "COUNT_OUT_OF_RANGE", field: "retention", message: `retention of ${String(retention._days)} days is not a whole number` };
  }

  if (options.delay instanceof Date && !Number.isSafeInteger(options.delay.getTime() * 1_000)) {
    return { code: "DUE_TIME_OVER_MAXIMUM", field: "delay", message: "the delay names a time that is not a safe number of microseconds" };
  }

  return undefined;
}
