// The text of a code schedule pattern that the core check parses (`CRON_EXPRESSION_MALFORMED`,
// `DURATION_NOT_WHOLE_SECONDS`, `VALUE_OUT_OF_BOUND`, `TEXT_NOT_UTF8`): the check owns the pattern with the rest.

import type { SchedulePatternInternal } from "./definitions.ts";


/** The text of a pattern that the core parses: the cron text, or the JSON text of a pattern of the builder. Pure. */
export function schedulePatternText(pattern: SchedulePatternInternal): string {
  return pattern._patternText ?? pattern._patternJson;
}
