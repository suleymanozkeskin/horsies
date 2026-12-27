// The `InvalidConfig` reason: one or more problems of a configuration or of definitions, all at once.

import type { CheckSubject, ConfigProblem, InvalidConfig } from "./types.ts";

/** The subject of a problem, as the core writes it (`task charge`, `schedule nightly`). The core cuts a longer text. */
export function checkSubject(text: string): CheckSubject {
  return { text };
}

/** The reason of a configuration or of definitions that hold a length of time with a part below one microsecond. */
export function invalidConfigOfFractionalDuration(detail: string, call: "CREATE" | "CHECK" | "TEST_RUNTIME"): InvalidConfig {
  return invalidConfig(
    [{ severity: "PROBLEM", code: "DURATION_NOT_WHOLE_MICROSECONDS", subject: checkSubject("a length of time"), detail, location: { cause: "NOT_CAPTURED" } }],
    call,
  );
}

/**
 * The reason that `Perennial.create`, `check` and `TestRuntime.create` give when the configuration or the definitions
 * have problems. `call`: the name of the call that found them (`"CREATE"` for `Perennial.create`, `"CHECK"` for `check`, `"TEST_RUNTIME"` for
 * a test runtime).
 */
export function invalidConfig(
  problems: readonly [ConfigProblem, ...ConfigProblem[]],
  call: "CREATE" | "CHECK" | "TEST_RUNTIME",
): InvalidConfig {
  return {
    kind: "INVALID_CONFIG",
    code: "INVALID_CONFIG",
    retry: "AFTER_CALL_CHANGE",
    subject: { call },
    detail: `${problems.length} problem${problems.length === 1 ? "" : "s"} found; the first: ${problems[0].code} (${problems[0].subject.text})`,
    problems,
  };
}
