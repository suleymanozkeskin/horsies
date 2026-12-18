// The problems of code schedules that the client finds before it hands the definitions to the core: a value that the
// core cannot read as a schedule at all (a count outside its type, a pattern text, a time zone, an input that does not
// fit the task). `check`, `Horsies.create` and `TestRuntime.create` answer them as `INVALID_CONFIG`.

import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem } from "../api/types.ts";
import type { DefinitionsInternal, ScheduleInternal } from "./definitions.ts";
import { encodeSchemaBytes, SchemaValidationError } from "./schema.ts";
import type { Definitions } from "./types.ts";

/** The largest catch-up count: the core stores it as a signed 32-bit number. */
const CATCH_UP_MAXIMUM = 2_147_483_647;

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

function catchUpProblem(schedule: ScheduleInternal): ConfigProblem | undefined {
  const count = schedule._catchUp;

  return Number.isInteger(count) && count <= CATCH_UP_MAXIMUM
    ? undefined
    : problem("VALUE_OUT_OF_BOUND", schedule, `catchUp ${String(count)} is not a whole number of at most ${String(CATCH_UP_MAXIMUM)}`);
}

function inputProblem(schedule: ScheduleInternal): ConfigProblem | undefined {
  try {
    encodeSchemaBytes(schedule._target._signature.input, schedule._input);

    return undefined;
  } catch (error: unknown) {
    if (error instanceof SchemaValidationError) {
      return problem("SCHEDULE_INPUT_DOES_NOT_FIT", schedule, error.message);
    }

    throw error;
  }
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
    const own = [catchUpProblem(schedule), inputProblem(schedule)].filter((p): p is ConfigProblem => p !== undefined);

    found.push(...own, ...timeAndPatternProblems(schedule));
  }

  return found;
}

