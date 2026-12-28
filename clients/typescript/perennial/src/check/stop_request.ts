// `STOP_REQUEST_NOT_READ`: an isolated task that leaves a stop request to its body (`onStopRequest: "LEAVE_TO_BODY"`), and
// whose body never asks for it. Perennial does not kill such a body after a cancel, so it runs to its end.
//
// It is a finding and refuses nothing. The scan follows no call into a helper, so a body that passes its attempt on is not
// proven wrong, and the text says so. The module is pure.

import type { SourceSite } from "../engine/caller_site.ts";
import type { BodyScanOutcome } from "./body_scan.ts";
import { problemsOfScan, type BodyCheckProblem, type CheckSubject } from "./host_problems.ts";

/** The members of the attempt that tell of the stop request. */
const STOP_REQUEST_MEMBERS: readonly string[] = ["stopRequest", "stopSignal"];

/** The findings of the scanned body of a task that leaves a stop request to it. A body with no readable source gives the
 * finding that names the cause. Pure. */
export function unreadStopRequestProblems(
  scan: BodyScanOutcome,
  subject: CheckSubject,
  site: SourceSite | undefined,
): readonly BodyCheckProblem[] {
  switch (scan.kind) {
    case "UNREADABLE":
      return problemsOfScan(scan, subject, site);
    case "SCANNED": {
      if (STOP_REQUEST_MEMBERS.some((member) => scan.facts.memberNames.has(member))) {
        return [];
      }

      const detail =
        scan.facts.contextUse === "PASSED_ON"
          ? "the task leaves a stop request to its body, and the check finds no call of attempt.stopRequest() and no use of attempt.stopSignal; the body gives its attempt to code that the check does not read, so make sure that this code asks for the stop request"
          : "the task leaves a stop request to its body, and the body never calls attempt.stopRequest() or uses attempt.stopSignal: after a cancel the body runs to its end";

      return [{ code: "STOP_REQUEST_NOT_READ", subject, detail, site }];
    }
  }
}
