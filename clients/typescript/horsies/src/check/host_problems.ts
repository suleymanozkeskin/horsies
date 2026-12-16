// The host problems of a body scan: the typed subject of the check contract, and the wire object that the current core
// reads (`code`, `severity`, `subject` text, `detail`).
//
// Waits for the check-contracts core package: it replaces the `subject` text of the wire object by the typed
// `CheckSubject` and takes a closed `ClientCheckCode`. Until then, `legacySubjectText` renders the subject in the form
// that the TypeScript serializer writes today (`name@version`), and the codes `BODY_SOURCE_NOT_AVAILABLE` and
// `BODY_SCAN_BOUND_REACHED` are not in the core catalog yet.

import type { BodyFinding, BodyScanOutcome, SourcePosition } from "./body_scan.ts";

/** What a problem is about (the typed subject of the core contract, section 3.1 of the check design). */
export type CheckSubject =
  | { readonly kind: "TASK"; readonly name: string }
  | { readonly kind: "WORKFLOW_VERSION"; readonly name: string; readonly version: number }
  | { readonly kind: "CHECK_INPUT"; readonly name: string; readonly version: number; readonly index: number }
  | { readonly kind: "SCHEDULE"; readonly name: string };

/** The wire object of a host problem, as the core reads it today. */
export interface HostProblemDto {
  readonly code: string;
  readonly severity: "PROBLEM";
  readonly subject: string;
  readonly detail: string;
}

/** A problem of a body scan with its typed subject. */
export interface BodyCheckProblem {
  readonly code: string;
  readonly subject: CheckSubject;
  readonly detail: string;
}

/** The subject text that the serializer writes today. Pure. */
export function legacySubjectText(subject: CheckSubject): string {
  switch (subject.kind) {
    case "TASK":
      return subject.name;
    case "WORKFLOW_VERSION":
      return `${subject.name}@${subject.version}`;
    case "CHECK_INPUT":
      return `${subject.name}@${subject.version}`;
    case "SCHEDULE":
      return subject.name;
    default: {
      const unreachable: never = subject;

      return unreachable;
    }
  }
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

/** The wire objects of `problems`, in the form of the current core. Pure. */
export function toHostProblemDtos(problems: readonly BodyCheckProblem[]): readonly HostProblemDto[] {
  return problems.map((problem) => ({
    code: problem.code,
    severity: "PROBLEM",
    subject: legacySubjectText(problem.subject),
    detail: problem.detail,
  }));
}
