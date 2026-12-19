// The problems of code schedules that the client finds before it hands the definitions to the core: a text that the
// core cannot read as a schedule at all (a pattern text, a time zone; the input of a schedule is checked while the
// definitions are serialised). A number of a schedule (its catch-up count, its priority, its version) is the core's to
// refuse. `check`, `Horsies.create` and `TestRuntime.create` answer these problems as `INVALID_CONFIG`.

import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem } from "../api/types.ts";
import type { DefinitionsInternal, ScheduleInternal } from "./definitions.ts";
import type { Definitions } from "./types.ts";

/** The zone that a pattern is tried in when its own zone is checked on its own. */
const PROBE_TIME_ZONE = "UTC";

/** The window in which a pattern is tried: its fire times are only asked for, so any one day does. */
const PROBE_WINDOW_MS = 86_400_000;

function problem(code: ConfigProblem["code"], schedule: ScheduleInternal, detail: string): ConfigProblem {
  return { severity: "PROBLEM", code, subject: checkSubject(`schedule ${schedule.name}`), detail };
}

function patternProblem(schedule: ScheduleInternal, timeZone: string): { readonly code: string; readonly detail: string } | undefined {
  const start = new Date(0);

  const outcome = schedule._pattern.fireTimes({
    timezone: timeZone,
    start,
    end: new Date(start.getTime() + PROBE_WINDOW_MS),
    limit: 1,
  });

  return outcome.kind === "OK" ? undefined : { code: outcome.error.code, detail: outcome.error.detail };
}

function timeAndPatternProblems(schedule: ScheduleInternal): ConfigProblem[] {
  const ofPattern = patternProblem(schedule, PROBE_TIME_ZONE);

  if (ofPattern !== undefined) {
    return [problem("VALUE_OUT_OF_BOUND", schedule, `the pattern is refused (${ofPattern.code}): ${ofPattern.detail}`)];
  }

  // An empty time zone is a name problem that the core reports itself (`NAME_INVALID`).
  const ofZone = schedule._timeZone === "" ? undefined : patternProblem(schedule, schedule._timeZone);

  return ofZone === undefined
    ? []
    : [problem("VALUE_OUT_OF_BOUND", schedule, `the time zone "${schedule._timeZone}" is refused (${ofZone.code}): ${ofZone.detail}`)];
}

/** The problems of the code schedules of `definitions`, in the order of the schedules. Pure; starts nothing. */
export function scheduleProblems(definitions: Definitions): readonly ConfigProblem[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const defs = definitions as DefinitionsInternal;
  const found: ConfigProblem[] = [];

  for (const schedule of defs._schedules) {
    found.push(...timeAndPatternProblems(schedule));
  }

  return found;
}

