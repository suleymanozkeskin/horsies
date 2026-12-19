// Conversion of the check problems that the native bridge answers into the public `ConfigProblem` values. A failed
// check always names at least one problem; a missing or empty list is a defect of the core, not a problem.

import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem, CheckProblemCode } from "../api/types.ts";
import type { NativeCheckProblem } from "./bridge.ts";
import { HorsiesDefect } from "./results.ts";

/** The public problem of one native check problem. */
export function configProblemOf(p: NativeCheckProblem, subject = "app.check"): ConfigProblem {
  let severity: ConfigProblem["severity"];

  switch (p.severity) {
    case "PROBLEM":
      severity = "PROBLEM";
      break;
    case "FINDING":
      severity = "FINDING";
      break;
    default:
      throw new HorsiesDefect(subject, `core fact unknown: a check problem has severity ${JSON.stringify(p.severity)}`);
  }

  return {
    severity,
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    code: p.code as CheckProblemCode,
    subject: checkSubject(p.subject),
    detail: p.detail,
  };
}

/** The non-empty problem list of a failed check, or a defect when the core named none. */
export function convertProblemList(
  raw: ReadonlyArray<NativeCheckProblem> | null | undefined,
  subject: string,
): readonly [ConfigProblem, ...ConfigProblem[]] {
  if (raw === null || raw === undefined || raw.length === 0) {
    throw new HorsiesDefect(subject, "core fact missing: a failed configuration check gave no problems");
  }

  const list = raw.map((problem) => configProblemOf(problem, subject));
  const first = list[0];

  if (first === undefined) {
    throw new HorsiesDefect(subject, "core fact missing: a failed configuration check gave no problems");
  }

  return [first, ...list.slice(1)];
}
