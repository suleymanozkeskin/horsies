// The host problems of a client: the typed subject and the closed code of the check contract, and the wire object that
// the core reads (`code`, typed `subject`, `detail`). The core gives each code its severity.

import { siteDto, type SourceSite } from "../engine/caller_site.ts";
import type { BodyFinding, BodyScanOutcome, SourcePosition } from "./body_scan.ts";

/** What a problem is about (the typed subject of the core contract). */
export type CheckSubject =
  | { readonly kind: "TASK"; readonly name: string }
  | { readonly kind: "WORKFLOW_VERSION"; readonly name: string; readonly version: number }
  | { readonly kind: "CHECK_INPUT"; readonly name: string; readonly version: number; readonly index: number }
  | { readonly kind: "SCHEDULE"; readonly name: string }
  | { readonly kind: "APP_MODULE"; readonly name: string }
  | { readonly kind: "PROGRAM" };

/** The check problem codes that a client produces (the closed catalog `ClientCheckCode` of the core). */
export type ClientCheckCode =
  | "NODE_VALUE_USED_OUTSIDE_INPUT"
  | "NODE_OF_ANOTHER_BUILDER"
  | "GRAPH_BUILDER_READS_CLOCK"
  | "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"
  | "GRAPH_CHECK_INPUT_DOES_NOT_ENCODE"
  | "TYPE_CANNOT_CROSS_WIRE"
  | "RUN_LIMIT_KEY_OF_ANOTHER_INPUT"
  | "SCHEDULE_INPUT_DOES_NOT_FIT"
  | "END_HOOK_INPUT_TYPE_MISMATCH"
  | "CHILD_NESTING_CANNOT_END"
  | "DURABLE_BODY_READS_CLOCK"
  | "DURABLE_BODY_READS_RANDOMNESS"
  | "DURABLE_BODY_CALLS_NETWORK"
  | "DURABLE_BODY_CALLS_DATABASE"
  | "DURABLE_BODY_READS_ENVIRONMENT"
  | "DURABLE_BODY_READS_FILE"
  | "DURABLE_BODY_UNORDERED_ITERATION"
  | "DURABLE_BODY_CONCURRENCY_PRIMITIVE"
  | "DURABLE_BODY_SWALLOWS_SUSPEND"
  | "BODY_SOURCE_NOT_AVAILABLE"
  | "BODY_SCAN_BOUND_REACHED"
  | "RECORD_FUNCTION_CALLS_HORSIES"
  | "RECORD_FUNCTION_DOES_IO"
  | "BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND"
  | "PANIC_STRATEGY_IS_ABORT"
  | "PATCH_NOT_DECLARED"
  | "NEW_SEGMENT_OF_ANOTHER_WORKFLOW"
  | "APP_IMPORT_RAISED"
  | "TEXT_NOT_UTF8"
  | "WAIT_TARGETS_NOT_DECLARED"
  | "ERROR_DATA_MEMBER_RESERVED"
  | "WAIT_TARGET_NOT_NAMED"
  | "WAIT_MEMBER_NAME_NOT_LITERAL"
  | "WAIT_MEMBER_NAME_EMPTY"
  | "WAIT_MEMBER_NAME_NOT_IDENTIFIER"
  | "WAIT_MEMBER_COUNT_ABOVE_MAXIMUM"
  | "WAIT_MEMBER_LIST_NOT_LITERAL"
  | "STOP_REQUEST_NOT_READ";

/** The wire object of a host problem. `site`: `null` when the client has no place for it. */
export interface HostProblemDto {
  readonly code: ClientCheckCode;
  readonly subject: CheckSubject;
  readonly detail: string;
  readonly site: ReturnType<typeof siteDto>;
}

/** A problem that the client finds, with its typed subject and the place in the source of the program that the author has
 * to look at: the definition, the `implement` call of the body, the call that made a graph node, or the line that threw. */
export interface BodyCheckProblem {
  readonly code: ClientCheckCode;
  readonly subject: CheckSubject;
  readonly detail: string;
  readonly site: SourceSite | undefined;
}

/** The text of a position inside the text of a body. A runtime can give a body another text than its file, so the place
 * of the problem is the `implement` call, and the detail says where in the body it is. Both numbers count from 1. */
export function positionInBody(position: SourcePosition): string {
  return position.kind === "AT" ? `line ${position.line}, column ${position.column + 1} of the body` : "a position that is not known";
}

function findingDetail(finding: BodyFinding): string {
  return `${finding.construct} at ${positionInBody(finding.position)}`;
}

/**
 * The problems of one scan of the body of `subject`, whose `implement` call is at `site`. A scanned body gives one problem
 * per finding. An unreadable body gives one problem that names the cause. Pure.
 */
export function problemsOfScan(
  outcome: BodyScanOutcome,
  subject: CheckSubject,
  site: SourceSite | undefined,
): readonly BodyCheckProblem[] {
  switch (outcome.kind) {
    case "SCANNED":
      return outcome.findings.map((finding) => ({ code: finding.code, subject, detail: findingDetail(finding), site }));
    case "UNREADABLE":
      return [{ code: outcome.reason.code, subject, detail: outcome.reason.detail, site }];
    default: {
      const unreachable: never = outcome;

      return unreachable;
    }
  }
}

/** The wire objects of `problems`. Pure. */
export function toHostProblemDtos(problems: readonly BodyCheckProblem[]): readonly HostProblemDto[] {
  return problems.map((problem) => ({
    code: problem.code,
    subject: problem.subject,
    detail: problem.detail,
    site: siteDto(problem.site),
  }));
}
