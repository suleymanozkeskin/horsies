// The problems of the pattern texts of code schedules that the core cannot parse, with the core's codes
// (`CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, `VALUE_OUT_OF_BOUND`). The core builds the rest of its
// check from parsed patterns, so `check`, `Horsies.create` and `TestRuntime.create` answer these problems before the
// core check. The core check owns every other part of a schedule: its time zone (`TIME_ZONE_UNKNOWN`), its name and
// its numbers.

import type { ConfigProblem } from "../api/types.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import type { DefinitionsInternal, SchedulePatternInternal } from "./definitions.ts";
import { configProblemOf } from "./native_problems.ts";
import { hasLoneSurrogate } from "./text_utf8.ts";
import type { Definitions } from "./types.ts";

/** The text of a pattern that the core parses: the cron text, or the JSON text of a pattern of the builder. Pure. */
export function schedulePatternText(pattern: SchedulePatternInternal): string {
  return pattern._patternText ?? pattern._patternJson;
}

/** The problems of the pattern texts of the code schedules of `definitions`, in the order of the schedules. A schedule
 * whose name or pattern text has a lone surrogate is not asked: the native layer cannot carry that text, and
 * `definitionTextProblems` refuses it. Effects: one call of the addon; reads no database. */
export function schedulePatternProblems(definitions: Definitions): readonly ConfigProblem[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const defs = definitions as DefinitionsInternal;

  const schedules = defs._schedules
    .map((schedule) => ({ name: schedule.name, text: schedulePatternText(schedule._pattern) }))
    .filter((schedule) => !hasLoneSurrogate(schedule.name) && !hasLoneSurrogate(schedule.text));

  const native = unwrapSync("schedulePatternProblems", () => getAddon().schedulePatternProblems(schedules));

  return native.map((problem) => configProblemOf(problem, "schedulePatternProblems"));
}
