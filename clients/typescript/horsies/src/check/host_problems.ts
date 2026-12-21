// The host problems of a client: the typed subject and the closed code of the check contract, and the wire object that
// the core reads (`code`, typed `subject`, `detail`). The core gives each code its severity.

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
  | "WAIT_TARGETS_NOT_DECLARED";

/** The wire object of a host problem. */
export interface HostProblemDto {
  readonly code: ClientCheckCode;
  readonly subject: CheckSubject;
  readonly detail: string;
}

/** A problem of a body scan with its typed subject. */
export interface BodyCheckProblem {
  readonly code: ClientCheckCode;
  readonly subject: CheckSubject;
  readonly detail: string;
}

function positionText(position: SourcePosition): string {
  return position.kind === "AT" ? `line ${position.line}, column ${position.column}` : "position not known";
}

function findingDetail(finding: BodyFinding): string {
  return `${finding.construct} at ${positionText(finding.position)}`;
}

/**
 * The problems of one scan of the body of `subject`. A scanned body gives one problem per finding. An unreadable body
 * gives one problem that names the cause. Pure.
 */
export function problemsOfScan(outcome: BodyScanOutcome, subject: CheckSubject): readonly BodyCheckProblem[] {
  switch (outcome.kind) {
    case "SCANNED":
      return outcome.findings.map((finding) => ({ code: finding.code, subject, detail: findingDetail(finding) }));
    case "UNREADABLE":
      return [{ code: outcome.reason.code, subject, detail: outcome.reason.detail }];
    default: {
      const unreachable: never = outcome;

      return unreachable;
    }
  }
}

/** The wire objects of `problems`. Pure. */
export function toHostProblemDtos(problems: readonly BodyCheckProblem[]): readonly HostProblemDto[] {
  return problems.map((problem) => ({ code: problem.code, subject: problem.subject, detail: problem.detail }));
}
