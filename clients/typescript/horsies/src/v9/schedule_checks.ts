// The problems of code schedules that the client finds before it hands the definitions to the core: a text that the
// core cannot read as a schedule at all (a pattern text, a time zone; the input of a schedule is checked while the
// definitions are serialised). A number of a schedule (its catch-up count, its priority, its version) is the core's to
// refuse. `check`, `Horsies.create` and `TestRuntime.create` answer these problems as `INVALID_CONFIG`.

import type { ConfigProblem } from "../api/types.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import { configProblemOf } from "./check_problems.ts";
import type { DefinitionsInternal } from "./definitions.ts";
import { hasLoneSurrogate } from "./text_utf8.ts";
import type { Definitions } from "./types.ts";

/** The problems of the code schedules of `definitions`, in the order of the schedules. The core names the refusal of
 * each pattern text (`CRON_EXPRESSION_MALFORMED`, `DURATION_NOT_WHOLE_SECONDS`, `VALUE_OUT_OF_BOUND`); the core check
 * names the time zone (`TIME_ZONE_UNKNOWN`) and the other checks. A schedule whose name UTF-8 cannot encode is left to
 * the core check (`NAME_INVALID`). Pure; starts nothing. */
export function scheduleProblems(definitions: Definitions): readonly ConfigProblem[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const defs = definitions as DefinitionsInternal;
  const schedules = defs._schedules.filter((schedule) => !hasLoneSurrogate(schedule.name));
  const names = schedules.map((schedule) => schedule.name);
  const patterns = schedules.map((schedule) => schedule._pattern._patternText ?? schedule._pattern._patternJson);
  const problems = unwrapSync("schedulePatternProblems", () => getAddon().schedulePatternProblems(names, patterns));

  return problems.map((problem) => configProblemOf(problem, "check"));
}

