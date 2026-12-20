// The exit statuses of `horsies check`: the closed `CheckExitCode` set of the core. The core decides each status and
// gives its number; this file holds no number of its own. It loads the native addon, so the command loads it only after
// the commands that need no addon (`get-docs`, `skills`, `--version`) have run.

import { getAddon, unwrapSync } from "../v9/bridge.ts";

/** The variants of the core set that the command names by text. */
type CheckExitName = "PASSED" | "APP_IMPORT_RAISED" | "USAGE_INVALID";

/** Why a live check could not run. */
export type NotRunCause = "TRANSIENT_FAULT" | "DEPLOY_REFUSAL";

/** One problem or finding, as far as the exit status reads it. */
interface Listed {
  readonly severity: "PROBLEM" | "FINDING";
}

/** The exit statuses of `horsies check`. */
export interface CheckExits {
  /** The check ran and listed nothing. */
  readonly passed: number;
  /** The module of the app raised when the command loaded it, or holds nothing to check. */
  readonly appImportRaised: number;
  /** The command line was called wrong. */
  readonly usageInvalid: number;
  /** The status of a check that listed `listed`: a problem 2, findings only 1, nothing 0. */
  ofListed(listed: readonly Listed[]): number;
  /** The status of a live check that could not run: transient 3, refused by the deployment 2. */
  ofNotRun(cause: NotRunCause): number;
}

function named(name: CheckExitName): number {
  return unwrapSync("checkExitCodeNamed", () => getAddon().checkExitCodeNamed(name));
}

/** The exit statuses of the core. Defect: the addon refuses a name that the core lists. */
export function loadCheckExits(): CheckExits {
  return {
    passed: named("PASSED"),
    appImportRaised: named("APP_IMPORT_RAISED"),
    usageInvalid: named("USAGE_INVALID"),
    ofListed(listed) {
      const problems = listed.filter((item) => item.severity === "PROBLEM").length;

      return unwrapSync("checkExitCodeOfListed", () =>
        getAddon().checkExitCodeOfListed(problems, listed.length - problems),
      );
    },
    ofNotRun(cause) {
      return unwrapSync("checkExitCodeOfNotRun", () => getAddon().checkExitCodeOfNotRun(cause));
    },
  };
}
