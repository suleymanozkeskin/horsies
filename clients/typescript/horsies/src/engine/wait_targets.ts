// The wait targets of a durable function: the definitions whose runs a run of it may wait for.
//
// A wait target is a promise that the core keeps: a step whose target is not listed is refused at run time, and
// the cycle check of the run limits reads the listed targets. The list is strictly what the definition declares in
// `waitsOn` plus the targets that the body scan can name at call sites. An unnameable call, an unreadable body, or a
// context passed on never expands to every definition in the build; `check` and `create` refuse it with
// `WAIT_TARGETS_NOT_DECLARED` unless `waitsOn` declares the possible targets.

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
const INLINE_STEP_METHOD = "runInlineStep";
const CHILD_METHODS: ReadonlySet<string> = new Set(["runChild", "startChild"]);

/** The comparison form of an identifier: letters and digits, lower case. Pure. */
export function identifierForm(text: string): string {
  return text.replace(/[^a-z0-9]/gi, "").toLowerCase();
}

function targetsOf(kind: WaitTargetDto["kind"], candidates: readonly TargetCandidate[]): WaitTargetDto[] {
  return candidates.map((candidate) => ({ kind, name: candidate.name }));
}

function matchCall(
  candidates: readonly TargetCandidate[],
  call: ContextTargetCall,
): readonly TargetCandidate[] {
  const named = call.target === undefined ? undefined : identifierForm(call.target.slice(call.target.lastIndexOf(".") + 1));

  return named === undefined ? [] : candidates.filter((candidate) => candidate.identifierForm === named);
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
): WaitTargetDto[] {
  return calls.flatMap((call): WaitTargetDto[] => {
    if (TASK_METHODS.has(call.method)) {
      return targetsOf("TASK", matchCall(candidates.tasks, call));
    }

    if (CHILD_METHODS.has(call.method)) {
      return targetsOf("WORKFLOW", matchCall(candidates.workflows, call));
    }

    return [];
  });
}

/** The step and child targets that the scanned call sites name, once each. Pure. */
export function namedStepTargets(sites: SeenCallSites, candidates: TargetCandidates): WaitTargetDto[] {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return [];
    case "SCANNED":
      return dedupe(targetsOfScannedCalls(sites.calls, candidates));
  }
}

/**
 * The names of the tasks that the scanned call sites run as inline steps, once each, for the inline step rules of the
 * core. A database step is not one of them: it runs in the transaction of its wake-up, and the time that the wake-up has
 * left bounds it. Pure.
 */
export function inlineStepTasks(sites: SeenCallSites, candidates: TargetCandidates): readonly string[] {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return [];
    case "SCANNED": {
      const calls = sites.calls.filter((call) => call.method === INLINE_STEP_METHOD);

      return dedupe(targetsOfScannedCalls(calls, candidates)).map((target) => target.name);
    }
  }
}

/**
 * Explains why a body has wait targets that the scan cannot name from call sites, or `undefined` when every call site
 * was named. Pure.
 */
export function unresolvedTargetReason(sites: SeenCallSites, candidates: TargetCandidates): string | undefined {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return "the body could not be scanned, so its step and child targets cannot be named; declare the possible targets in waitsOn";
    case "SCANNED": {
      if (sites.contextUse === "PASSED_ON") {
        return "the body passes its context on, so its step and child targets cannot be named; declare the possible targets in waitsOn";
      }

      for (const call of sites.calls) {
        if (TASK_METHODS.has(call.method) && matchCall(candidates.tasks, call).length === 0) {
          return `the body calls ${call.method} with an unnameable task target (${call.target ?? "expression"}); name the task directly or declare the possible targets in waitsOn`;
        }

        if (CHILD_METHODS.has(call.method) && matchCall(candidates.workflows, call).length === 0) {
          return `the body calls ${call.method} with an unnameable workflow target (${call.target ?? "expression"}); name the workflow directly or declare the possible targets in waitsOn`;
        }
      }

      return undefined;
    }
  }
}

/**
 * The step targets of a durable function: what `waitsOn` declares plus the targets that scanned call sites name. Pure.
 */
export function durableStepTargets(input: {
  readonly declared: readonly WaitTargetDto[];
  readonly sites: SeenCallSites;
  readonly candidates: TargetCandidates;
  readonly self: string;
}): WaitTargetDto[] {
  return dedupe([...input.declared, ...namedStepTargets(input.sites, input.candidates)]);
}
