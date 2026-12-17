// The run-time refusal of a retry policy that names `UNHANDLED_MAYBE_OUTCOME` (`RETRY_ON_UNHANDLED_MAYBE_OUTCOME`).
//
// The forgotten Maybe may be the Maybe of an unkeyed call, and a retry could write twice. The type of `Retry.on`
// (`RetryableBuiltInCode`) refuses the code; this check covers a caller that the type did not see (an untyped
// caller, a cast). `Horsies.create` and `check` run it before they serialize the definitions.
//
// WAITS FOR CORE: the core catalog does not know `RETRY_ON_UNHANDLED_MAYBE_OUTCOME` yet, so the client cannot send it
// as a host problem and the core would not refuse the policy itself. Until it does, the client refuses the call with
// this problem alone (the problems of the core are not merged in). When the core refuses it, remove this module and
// its two call sites in `app.ts`.

import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem } from "../api/types.ts";
import type { Definitions } from "./types.ts";
import type { DatabaseStepTaskDefinitionInternal, DefinitionsInternal, TaskDefinitionInternal } from "./definitions.ts";

/** What the policies of a set of definitions say about `UNHANDLED_MAYBE_OUTCOME`. */
export type RetryOnUnhandledMaybeVerdict =
  | { readonly kind: "NO_POLICY_NAMES_IT" }
  | { readonly kind: "SOME_POLICY_NAMES_IT"; readonly problems: readonly [ConfigProblem, ...ConfigProblem[]] };

const FORGOTTEN_MAYBE_CODE = "UNHANDLED_MAYBE_OUTCOME";

function namesForgottenMaybe(on: readonly unknown[]): boolean {
  return on.some((item) => item === FORGOTTEN_MAYBE_CODE);
}

function problemOf(taskName: string): ConfigProblem {
  return {
    severity: "PROBLEM",
    code: "RETRY_ON_UNHANDLED_MAYBE_OUTCOME",
    subject: checkSubject(`task ${taskName}`),
    detail: `the retry policy of task ${taskName} names ${FORGOTTEN_MAYBE_CODE}; a forgotten Maybe may be the Maybe of an unkeyed call, and a retry could write twice`,
  };
}

/** Reads the retry policy of every task and database step of `definitions`. Pure. */
export function retryOnUnhandledMaybeVerdict(definitions: Definitions): RetryOnUnhandledMaybeVerdict {
  // SAFETY: a `Definitions` value is made by this package, which builds a `DefinitionsInternal`.
  const defs = definitions as unknown as DefinitionsInternal;
  const problems: ConfigProblem[] = [];

  for (const impl of defs._tasks) {
    // SAFETY: the handle of a task or database step was made by this package with its internal metadata.
    const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown> | DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;

    if (def._retry !== undefined && namesForgottenMaybe(def._retry._on)) {
      problems.push(problemOf(def.name));
    }
  }

  const [first, ...rest] = problems;

  return first === undefined ? { kind: "NO_POLICY_NAMES_IT" } : { kind: "SOME_POLICY_NAMES_IT", problems: [first, ...rest] };
}
