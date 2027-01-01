// The exit statuses of `perennial worker`: the statuses of `WorkerExitCode` of the core that the command gives itself, by
// their names. The core ends the process of a worker with `SELF_STOPPED_BY_LIVENESS` (5) on its own.

import { DEPLOY_CODES_THAT_MAY_CLEAR } from "../_catalog/catalog.ts";
import type { DeployCode, ServeFaults } from "../api/types.ts";

/** The worker was refused for its settings. */
export const CONFIG_INVALID_EXIT_STATUS = 1;

/** The module holds no app, or its app names no worker configuration. */
export const WORKER_CONFIG_MISSING_EXIT_STATUS = 2;

const DEPLOYMENT_PROBLEM_EXIT_STATUS = 3;
const TRANSIENT_ERROR_EXIT_STATUS = 4;
const DEPLOYMENT_PROBLEM_MAY_CLEAR_EXIT_STATUS = 9;

/** The deployment codes whose cause can pass with no change of the deployment, as the core decides them. */
const MAY_CLEAR: ReadonlySet<DeployCode> = new Set(DEPLOY_CODES_THAT_MAY_CLEAR);

/** A defect ended the worker: `serve` threw, for example because a service loop of the worker died. The settings were
 * accepted, and a start of the worker again can repair it. 70 is `EX_SOFTWARE` of `sysexits.h`, `WORKER_DEFECT` of the
 * table of the core. It is a constant here, because the crash handler reads it, and the addon that has the table can be
 * the part that failed; a unit test pins it to `workerExitCodeNamed("WORKER_DEFECT")`. */
export const WORKER_DEFECT_EXIT_STATUS = 70;

/** The exit status of `perennial worker` for the refusal of `serve`. Pure. */
export function workerExitStatusOf(refusal: ServeFaults): number {
  switch (refusal.kind) {
    case "TRANSIENT_ERROR":
      return TRANSIENT_ERROR_EXIT_STATUS;
    case "DEPLOY_ERROR":
      return MAY_CLEAR.has(refusal.code) ? DEPLOYMENT_PROBLEM_MAY_CLEAR_EXIT_STATUS : DEPLOYMENT_PROBLEM_EXIT_STATUS;
    case "INVALID_CALL":
      switch (refusal.code) {
        case "WORKER_CONFIG_MISSING":
          return WORKER_CONFIG_MISSING_EXIT_STATUS;
        case "WORKER_ENTRY_NOT_RERUNNABLE":
          return CONFIG_INVALID_EXIT_STATUS;
      }
  }
}
