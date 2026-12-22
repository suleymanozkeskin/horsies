// The problems of a check that the core gives, as the `ConfigProblem`s of the client. The core writes every field of a
// problem: a severity other than "PROBLEM" or "FINDING", or a refused check that lists no problem, is a defect.

import { checkSubject } from "../api/invalid_config.ts";
import type { CheckProblemCode, ConfigProblem, DefaultedOption, DefinitionDefaults, NoSourceCause, UsedDefault } from "../api/types.ts";
import { HorsiesDefect } from "../defect.ts";
import type { NativeCheckProblem, NativeDefinitionDefaults, NativeUsedDefault } from "./bridge.ts";

/** The severity of a problem of the core. Defect: a text that is not one of the two severities. Pure. */
function severityOf(native: NativeCheckProblem, subject: string): ConfigProblem["severity"] {
  switch (native.severity) {
    case "PROBLEM":
      return "PROBLEM";
    case "FINDING":
      return "FINDING";
    default:
      throw new HorsiesDefect(subject, `the core gave the problem ${native.code} the severity ${JSON.stringify(native.severity)}`);
  }
}

const NO_SOURCE_CAUSES: ReadonlySet<string> = new Set([
  "SERVER_SETTING",
  "RUNTIME_STATE",
  "REMOVED_FROM_THIS_BUILD",
  "BUILD_SETTING",
  "NOT_CAPTURED",
]);

function locationOf(native: NativeCheckProblem, subject: string): ConfigProblem["location"] {
  if (native.locationKind === "AT_SOURCE" && native.locationFile != null && native.locationLine != null && native.locationColumn != null) {
    return { file: native.locationFile, line: native.locationLine, column: native.locationColumn };
  }

  if (native.locationKind === "NO_SOURCE" && native.locationCause != null) {
    if (!NO_SOURCE_CAUSES.has(native.locationCause)) {
      throw new HorsiesDefect(subject, `the core gave the problem ${native.code} the no-source cause ${JSON.stringify(native.locationCause)}`);
    }

    return { cause: /* SAFETY: the check above proved the cause is one of the five no-source causes. */ native.locationCause as NoSourceCause };
  }

  return { cause: "NOT_CAPTURED" };
}

/** One problem of the core as a `ConfigProblem`. `subject`: the call that asked the core, for a defect. Pure. */
export function configProblemOf(native: NativeCheckProblem, subject: string): ConfigProblem {
  return {
    severity: severityOf(native, subject),
    code: /* SAFETY: the core gives only codes of its check catalog, and the client lists each code the core gives it. */ native.code as CheckProblemCode,
    subject: checkSubject(native.subject),
    detail: native.detail,
    location: locationOf(native, subject),
  };
}

/** `problem` as the addon takes it for a report, with its place: the reverse of `configProblemOf`. Pure. */
export function nativeProblemOf(problem: ConfigProblem): NativeCheckProblem {
  const { code, severity, detail, location } = problem;

  const place =
    "file" in location
      ? { locationKind: "AT_SOURCE", locationFile: location.file, locationLine: location.line, locationColumn: location.column }
      : { locationKind: "NO_SOURCE", locationCause: location.cause };

  return { code, severity, subject: problem.subject.text, detail, ...place };
}

/** The problems of a check that the core refused, as a non-empty list. `subject`: the call that asked the core.
 * Defect: the core refused and listed no problem (a refused check names at least one). Pure. */
export function problemsOfRefusedCheck(
  raw: ReadonlyArray<NativeCheckProblem> | null | undefined,
  subject: string,
): readonly [ConfigProblem, ...ConfigProblem[]] {
  if (raw === null || raw === undefined) {
    throw new HorsiesDefect(subject, "the core refused the check and gave no problem list");
  }

  const [first, ...rest] = raw.map((native) => configProblemOf(native, subject));

  if (first === undefined) {
    throw new HorsiesDefect(subject, "the core refused the check and listed no problem");
  }

  return [first, ...rest];
}

/** The option that the core names. Defect: a text that is not one of the four options. Pure. */
function defaultedOptionOf(native: NativeUsedDefault, subject: string): DefaultedOption {
  switch (native.option) {
    case "QUEUE":
      return "QUEUE";
    case "RETRY":
      return "RETRY";
    case "RETENTION":
      return "RETENTION";
    case "CANCEL_GRACE":
      return "CANCEL_GRACE";
    default:
      throw new HorsiesDefect(subject, `the core gave the default the option ${JSON.stringify(native.option)}`);
  }
}

/** The defaults of a passed check, as `DefinitionDefaults`. `subject`: the call that asked the core, for a defect.
 * Defect: a definition with no default listed (the core lists a definition only when it uses one). Pure. */
export function definitionDefaultsOf(
  raw: ReadonlyArray<NativeDefinitionDefaults>,
  subject: string,
): readonly DefinitionDefaults[] {
  return raw.map((native) => {
    const [first, ...rest] = native.used.map((used): UsedDefault => ({
      option: defaultedOptionOf(used, subject),
      value: used.value,
    }));

    if (first === undefined) {
      throw new HorsiesDefect(subject, `the core listed the definition ${native.subject} with no default`);
    }

    return { subject: checkSubject(native.subject), used: [first, ...rest] };
  });
}
