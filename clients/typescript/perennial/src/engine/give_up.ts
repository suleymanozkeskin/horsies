// The bound of `app.withGiveUpAfter`, checked before the client of the core takes it.

import { PerennialDefect } from "../defect.ts";
import { DurationNotWholeMicroseconds, wholeMicrosOrRefusal } from "./units.ts";
import type { Duration } from "./units.ts";

/** `bound` in whole microseconds. A negative bound and a bound with a part below a microsecond are defects: the call has
 * no refusal for them. A `Duration` is a safe integer of microseconds, far below the longest bound of the core. */
export function giveUpMicros(bound: Duration): bigint {
  const micros = wholeMicrosOrRefusal(bound, "giveUpAfter");

  if (micros instanceof DurationNotWholeMicroseconds) {
    throw new PerennialDefect("app.withGiveUpAfter", micros.message);
  }

  if (micros < 0) {
    throw new PerennialDefect("app.withGiveUpAfter", `giveUpAfter of ${micros} microseconds is below zero`);
  }

  return BigInt(micros);
}
