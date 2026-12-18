// The wait targets of a durable function: the definitions whose runs a run of it may wait for.
//
// A wait target is a promise that the core keeps: a step whose target is not listed is refused at run time, and
// the cycle check of the run limits reads the listed targets. A target that is listed and never called can refuse a
// program that has no cycle; a target that is called and not listed refuses the step. So the list is what the body
// can call: the `waitsOn` of the definition, and for each call site that the scan saw, the target that it names.
// A call site whose target the client cannot name from the source text lists every definition of its kind. A body
// that the scan could not read, or that passes its context on, lists every definition.

import type { ContextTargetCall } from "../check/body_scan.ts";

export interface WaitTargetDto {
  readonly kind: "TASK" | "WORKFLOW";
  readonly name: string;
}

/** A definition that a call site may name: its name and that name in the comparison form of `identifierForm`. */
export interface TargetCandidate {
  readonly name: string;
  readonly identifierForm: string;
}

export interface TargetCandidates {
  readonly tasks: readonly TargetCandidate[];
  readonly workflows: readonly TargetCandidate[];
}

/** What the scan of the body saw. */
export type SeenCallSites =
  | {
      readonly kind: "SCANNED";
      readonly calls: readonly ContextTargetCall[];
      readonly contextUse: "METHOD_CALLS_ONLY" | "PASSED_ON";
    }
  | { readonly kind: "NOT_SCANNED" };

const TASK_METHODS: ReadonlySet<string> = new Set(["runStep", "startStep", "runInlineStep", "runDatabaseStep"]);
const CHILD_METHODS: ReadonlySet<string> = new Set(["runChild", "startChild"]);

/** The comparison form of an identifier: letters and digits, lower case. Pure. */
export function identifierForm(text: string): string {
  return text.replace(/[^a-z0-9]/gi, "").toLowerCase();
}

function targetsOf(kind: WaitTargetDto["kind"], candidates: readonly TargetCandidate[]): WaitTargetDto[] {
  return candidates.map((candidate) => ({ kind, name: candidate.name }));
}

/** The candidates that a call site names, or `fallback` when its target is not one of `candidates`. Pure. */
function targetsOfCall(
  kind: WaitTargetDto["kind"],
  candidates: readonly TargetCandidate[],
  fallback: readonly TargetCandidate[],
  call: ContextTargetCall,
): WaitTargetDto[] {
  const named = call.target === undefined ? undefined : identifierForm(call.target.slice(call.target.lastIndexOf(".") + 1));
  const matched = candidates.filter((candidate) => candidate.identifierForm === named);

  return targetsOf(kind, matched.length > 0 ? matched : fallback);
}

function dedupe(targets: readonly WaitTargetDto[]): WaitTargetDto[] {
  const seen = new Set<string>();

  return targets.filter((target) => {
    const key = `${target.kind}:${target.name}`;

    if (seen.has(key)) {
      return false;
    }

    seen.add(key);

    return true;
  });
}

function targetsOfScannedCalls(
  calls: readonly ContextTargetCall[],
  candidates: TargetCandidates,
  workflowsOtherThanSelf: readonly TargetCandidate[],
): WaitTargetDto[] {
  return calls.flatMap((call): WaitTargetDto[] => {
    if (TASK_METHODS.has(call.method)) {
      return targetsOfCall("TASK", candidates.tasks, candidates.tasks, call);
    }

    if (CHILD_METHODS.has(call.method)) {
      return targetsOfCall("WORKFLOW", candidates.workflows, workflowsOtherThanSelf, call);
    }

    return [];
  });
}

/**
 * The step targets of a durable function named `self`. A workflow that is the function itself is listed only for a
 * call site that names it, or by `declared`. Pure.
 */
export function durableStepTargets(input: {
  readonly declared: readonly WaitTargetDto[];
  readonly sites: SeenCallSites;
  readonly candidates: TargetCandidates;
  readonly self: string;
}): WaitTargetDto[] {
  const workflowsOtherThanSelf = input.candidates.workflows.filter((candidate) => candidate.name !== input.self);
  const everything = [...targetsOf("TASK", input.candidates.tasks), ...targetsOf("WORKFLOW", workflowsOtherThanSelf)];

  switch (input.sites.kind) {
    case "NOT_SCANNED":
      return dedupe([...input.declared, ...everything]);
    case "SCANNED": {
      const named = targetsOfScannedCalls(input.sites.calls, input.candidates, workflowsOtherThanSelf);

      switch (input.sites.contextUse) {
        case "PASSED_ON":
          return dedupe([...input.declared, ...named, ...everything]);
        case "METHOD_CALLS_ONLY":
          return dedupe([...input.declared, ...named]);
      }
    }
  }
}
