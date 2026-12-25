// The bound of `app.withGiveUpAfter`, checked before the client of the core takes it.

import { GIVE_UP_AFTER_MAXIMUM_MICROSECONDS } from "../_catalog/defaults.ts";
import { HorsiesDefect } from "../defect.ts";
import { DurationNotWholeMicroseconds, wholeMicrosOrRefusal } from "./units.ts";
import type { Duration } from "./units.ts";

/** `bound` in whole microseconds. A negative bound, a bound with a part below a microsecond, and a bound above what the
 * core holds are defects: the call has no refusal for them. */
export function giveUpMicros(bound: Duration): bigint {
  const micros = wholeMicrosOrRefusal(bound, "giveUpAfter");

  if (micros instanceof DurationNotWholeMicroseconds) {
    throw new HorsiesDefect("app.withGiveUpAfter", micros.message);
  }

  // The maximum is not a number of this language: a number as large as it is past it.
  if (micros < 0 || micros >= GIVE_UP_AFTER_MAXIMUM_MICROSECONDS) {
    throw new HorsiesDefect("app.withGiveUpAfter", `giveUpAfter of ${micros} microseconds is not from 0 to the longest bound of the core`);
  }

  return BigInt(micros);
}
