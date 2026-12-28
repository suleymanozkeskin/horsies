// The exit statuses of `perennial check`: the closed `CheckExitCode` set of the core. The core decides each status and
// gives its number; this file holds no number of its own. It loads the native addon, so the command loads it only after
// the commands that need no addon (`get-docs`, `skills`, `--version`) have run.

import { getAddon, unwrapAsync, unwrapSync } from "../engine/bridge.ts";
import type { NativeCheckProblem, NativeCoreClient } from "../engine/bridge.ts";

/** The variants of the core set that the command names by text. */
type CheckExitName = "PASSED" | "APP_IMPORT_RAISED" | "USAGE_INVALID";

/** Why a live check could not run. */
export type NotRunCause = "TRANSIENT_FAULT" | "DEPLOY_REFUSAL";

/** One problem or finding, as far as the exit status reads it. */
interface Listed {
  readonly severity: "PROBLEM" | "FINDING";
}

/** The exit statuses of `perennial check`. */
export interface CheckExits {
  /** The check ran and listed nothing. */
  readonly passed: number;
  /** The module of the app raised when the command loaded it, or holds nothing to check. */
  readonly appImportRaised: number;
  /** The command line was called wrong. */
  readonly usageInvalid: number;
  /** The status of a check that listed `listed`: a problem 8, findings only 7, nothing 0. */
  ofListed(listed: readonly Listed[]): number;
  /** The status of a live check that could not run: transient 4, refused by the deployment 3. */
  ofNotRun(cause: NotRunCause): number;
}

function named(name: CheckExitName): number {
  return unwrapSync("checkExitCodeNamed", () => getAddon().checkExitCodeNamed(name));
}

/** A rendered default shaped for the core report renderer. */
export interface ReportDefault {
  readonly subject: string;
  readonly option: string;
  readonly value: string;
}

/** A rendered check report from the core. */
export interface RenderedCheckReport {
  readonly lines: readonly { readonly stream: string; readonly text: string }[];
  readonly exitCode: number;
}

/** The line of the core about a lost worker of the app of `client`; `null` for an app with no worker. */
export function lostWorkerLineOf(client: NativeCoreClient): string | null {
  return unwrapSync("CoreClient.lostWorkerLine", () => client.lostWorkerLine());
}

/** The line of the core about the oldest open transaction of the server of `client`. A failed read gives a line with its cause. */
export function oldestTransactionLineOf(client: NativeCoreClient): Promise<string> {
  return unwrapAsync("CoreClient.oldestTransactionLine", () => client.oldestTransactionLine());
}

/** The findings of the check of the config of the app of `client`. */
export function configFindingsOf(client: NativeCoreClient): readonly NativeCheckProblem[] {
  return unwrapSync("CoreClient.configFindings", () => client.configFindings());
}

/** Renders a static check report through the core. `lostWorkerLine`: the line of the core about a lost worker, `null` when
 * nothing checked has a worker. */
export function renderStaticCheckReport(
  ok: boolean,
  definitions: number,
  buildersRun: number,
  problems: readonly NativeCheckProblem[],
  defaults: readonly ReportDefault[],
  lostWorkerLine: string | null,
): RenderedCheckReport {
  return unwrapSync("renderStaticCheckReport", () =>
    getAddon().renderStaticCheckReport(ok, definitions, buildersRun, problems, defaults, lostWorkerLine),
  );
}

/** Renders a live check report through the core, carrying static findings. `oldestTransactionLine`: the line of the core
 * about the oldest open transaction of the server, `null` when the live check did not run. */
export function renderLiveCheckReport(
  kind: "PASSED" | "FOUND_PROBLEMS" | "TRANSIENT_FAULT" | "DEPLOY_REFUSAL",
  installation: string | null,
  oldestTransactionLine: string | null,
  staticFindings: readonly NativeCheckProblem[],
  liveProblems: readonly NativeCheckProblem[],
  errorCode?: string,
  errorDetail?: string,
): RenderedCheckReport {
  return unwrapSync("renderLiveCheckReport", () =>
    getAddon().renderLiveCheckReport(
      kind,
      installation,
      oldestTransactionLine,
      staticFindings,
      liveProblems,
      errorCode,
      errorDetail,
    ),
  );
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
