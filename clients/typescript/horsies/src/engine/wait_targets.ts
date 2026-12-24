// The wait targets of a durable function or a graph: the definitions whose runs a run of it may wait for.
//
// A wait target is a promise that the core keeps: a step whose target is not listed is refused at run time, and
// the cycle check of the run limits reads the listed targets. The list is strictly what the definition declares in
// `waitsOn` plus the targets that the body scan can name at call sites. An unnameable call, an unreadable body, or a
// context passed on never expands to every definition in the build; `check` and `create` refuse it with
// `WAIT_TARGETS_NOT_DECLARED` unless `waitsOn` declares the possible targets. Beside a `waitsOn`, each such call is the
// finding `WAIT_TARGET_NOT_NAMED`: the check cannot compare it with the list. A call that writes a name under which no
// definition is listed is `STEP_CALL_NOT_IN_DEFINITIONS`.

import { targetKindOf, type TargetMethod } from "../check/body_rules.ts";
import type { ContextTargetCall, ObservingCall } from "../check/body_scan.ts";
import { declarationReader, NOT_KNOWN, type Declaration, type ReadSource } from "../check/declared_names.ts";
import { positionInBody } from "../check/host_problems.ts";
import type { SourceSite } from "./caller_site.ts";

export interface WaitTargetDto {
  readonly kind: "TASK" | "WORKFLOW";
  readonly name: string;
}

/** A definition that a call site may name: its name, that name in the comparison form of `identifierForm`, and the name
 * that the source declares it with. */
export interface TargetCandidate {
  readonly name: string;
  readonly identifierForm: string;
  readonly declaration: Declaration;
}

export interface TargetCandidates {
  readonly tasks: readonly TargetCandidate[];
  readonly workflows: readonly TargetCandidate[];
}

/** What the scan of the body or of the builder saw. */
export type SeenCallSites =
  | {
      readonly kind: "SCANNED";
      readonly calls: readonly ContextTargetCall[];
      readonly contextUse: "METHOD_CALLS_ONLY" | "PASSED_ON";
    }
  | { readonly kind: "NOT_SCANNED" };

const INLINE_STEP_METHOD: TargetMethod = "runInlineStep";

/** The comparison form of an identifier: letters and digits, lower case. Pure. */
export function identifierForm(text: string): string {
  return text.replace(/[^a-z0-9]/gi, "").toLowerCase();
}

/** The definitions that a call can name whose target is of `kind`. Pure. */
function candidatesOf(kind: WaitTargetDto["kind"], candidates: TargetCandidates): readonly TargetCandidate[] {
  switch (kind) {
    case "TASK":
      return candidates.tasks;
    case "WORKFLOW":
      return candidates.workflows;
  }
}

/** A definition with the place of the call that made it. */
interface PlacedDefinition {
  readonly name: string;
  readonly _site?: SourceSite | undefined;
}

/**
 * The definitions that a call site may name. `readSource` gives the source files that declare them; absent: the scan
 * compares the names of the definitions only. One place that makes two definitions is a factory: its variable names none
 * of them. Effects: calls `readSource`, one time for each file.
 */
export function targetCandidates(
  definitions: { readonly tasks: readonly PlacedDefinition[]; readonly workflows: readonly PlacedDefinition[] },
  readSource: ReadSource | undefined,
): TargetCandidates {
  const declarationOf = readSource === undefined ? (): Declaration => NOT_KNOWN : declarationReader(readSource);
  const placeOf = (site: SourceSite | undefined): string => JSON.stringify([site?.file, site?.line, site?.column]);
  const madeAt = new Map<string, Set<PlacedDefinition>>();

  for (const definition of [...definitions.tasks, ...definitions.workflows]) {
    const place = placeOf(definition._site);
    madeAt.set(place, (madeAt.get(place) ?? new Set()).add(definition));
  }

  const candidateOf = (definition: PlacedDefinition): TargetCandidate => ({
    name: definition.name,
    identifierForm: identifierForm(definition.name),
    declaration: madeAt.get(placeOf(definition._site))?.size === 1 ? declarationOf(definition._site) : NOT_KNOWN,
  });

  return { tasks: definitions.tasks.map(candidateOf), workflows: definitions.workflows.map(candidateOf) };
}

function targetsOf(kind: WaitTargetDto["kind"], candidates: readonly TargetCandidate[]): WaitTargetDto[] {
  return candidates.map((candidate) => ({ kind, name: candidate.name }));
}

/** Whether the program holds the definition under the name `written`. A definition whose declaration is not known is
 * compared by its own name: `sendEmail` names `send_email`. Pure. */
function isHeldAs(candidate: TargetCandidate, written: string): boolean {
  switch (candidate.declaration.kind) {
    case "NAMED":
      return candidate.declaration.name === written;
    case "NOT_KNOWN":
      return candidate.identifierForm === identifierForm(written);
  }
}

/** The definitions that the call names: the program holds the definition under the last name of the path. A name that
 * the body sets names none, whatever its text is. Pure. */
export function matchCall(
  candidates: readonly TargetCandidate[],
  call: ContextTargetCall,
): readonly TargetCandidate[] {
  switch (call.target.kind) {
    case "EXPRESSION":
    case "SET_IN_BODY":
      return [];
    case "PATH": {
      const written = call.target.path.slice(call.target.path.lastIndexOf(".") + 1);

      return candidates.filter((candidate) => isHeldAs(candidate, written));
    }
  }
}

export function dedupe(targets: readonly WaitTargetDto[]): WaitTargetDto[] {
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
    const kind = targetKindOf(call.method);

    return targetsOf(kind, matchCall(candidatesOf(kind, candidates), call));
  });
}

/** The step, child and node targets that the scanned call sites name, once each. Pure. */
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

/** The word for a definition of each kind in a text for its author. */
const WORD_OF_KIND: Readonly<Record<WaitTargetDto["kind"], string>> = { TASK: "task", WORKFLOW: "workflow" };

/** The word for the scanned function in a text for its author: the body of a durable function, or the builder of a graph. */
export type ScannedFunction = "body" | "builder";

/** The word for the first parameter of the scanned function. */
const WORD_OF_PARAMETER: Readonly<Record<ScannedFunction, string>> = { body: "context", builder: "builder object" };

/** The word for the targets of the calls of the scanned function. */
const WORD_OF_TARGETS: Readonly<Record<ScannedFunction, string>> = { body: "step and child targets", builder: "node targets" };

/** Why the scan cannot tell which definition of the kind `of` the call names, and what the author can do. Pure. */
function unnamedTargetReason(call: ContextTargetCall, of: WaitTargetDto["kind"], word: ScannedFunction): string {
  const { target } = call;
  const kind = WORD_OF_KIND[of];

  switch (target.kind) {
    case "EXPRESSION":
      return `the ${word} calls ${call.method} with an expression that names no ${kind}; name the ${kind} at the call or declare the possible targets in waitsOn`;
    case "SET_IN_BODY":
      return `the ${word} calls ${call.method} with \`${target.path}\`, a name that the ${word} sets itself, so the scan cannot tell which ${kind} it holds; name the ${kind} at the call or declare the possible targets in waitsOn`;
    case "PATH":
      return `the ${word} calls ${call.method} with \`${target.path}\`, and no listed ${kind} is declared under that name; list the ${kind} in the definitions and call it by the name of its declaration, or declare the possible targets in waitsOn`;
  }
}

/** Why a body or a builder has a target that is not in its step definitions. */
export type UnresolvedTarget =
  /** The call writes a name, and no listed definition has it. `target` holds the name as the body writes it. */
  | { readonly kind: "NOT_LISTED"; readonly target: WaitTargetDto; readonly reason: string }
  /** The scan cannot tell which definition the body calls. */
  | { readonly kind: "NOT_NAMED"; readonly reason: string };

/** The calls whose target no listed definition answers, in the order of the calls. Pure. */
function unansweredCalls(calls: readonly ContextTargetCall[], candidates: TargetCandidates): readonly ContextTargetCall[] {
  return calls.filter((call) => matchCall(candidatesOf(targetKindOf(call.method), candidates), call).length === 0);
}

/**
 * The texts of `WAIT_TARGET_NOT_NAMED` for a scanned function that declares `waitsOn`: one for each call whose target the
 * scan cannot name, and one when the function passes its first parameter on. None for a source that was not scanned: its
 * own finding names the cause. Pure.
 */
export function unnamedTargetFindings(
  sites: SeenCallSites,
  candidates: TargetCandidates,
  word: ScannedFunction,
): readonly string[] {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return [];
    case "SCANNED": {
      const passedOn =
        sites.contextUse === "PASSED_ON"
          ? [
              `the ${word} gives its ${WORD_OF_PARAMETER[word]} to code that the check does not read; waitsOn must list each task and workflow that this code can call, or the run is quarantined`,
            ]
          : [];

      const calls = unansweredCalls(sites.calls, candidates).map((call) => {
        const kind = WORD_OF_KIND[targetKindOf(call.method)];
        const written = call.target.kind === "EXPRESSION" ? "..." : call.target.path;

        return `the ${word} calls ${call.method}(${written}) at ${positionInBody(call.position)}, and the check cannot name the ${kind}; waitsOn must list each ${kind} that this call can have, or the run is quarantined`;
      });

      return [...passedOn, ...calls];
    }
  }
}

/** Each step, child or node target that no listed definition answers, in the order of the calls. Pure. */
export function unresolvedTargets(
  sites: SeenCallSites,
  candidates: TargetCandidates,
  word: ScannedFunction = "body",
): readonly UnresolvedTarget[] {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return [
        {
          kind: "NOT_NAMED",
          reason: `the ${word} could not be scanned, so its ${WORD_OF_TARGETS[word]} cannot be named; declare the possible targets in waitsOn`,
        },
      ];
    case "SCANNED": {
      if (sites.contextUse === "PASSED_ON") {
        return [
          {
            kind: "NOT_NAMED",
            reason: `the ${word} passes its ${WORD_OF_PARAMETER[word]} on, so its ${WORD_OF_TARGETS[word]} cannot be named; declare the possible targets in waitsOn`,
          },
        ];
      }

      return unansweredCalls(sites.calls, candidates).map((call): UnresolvedTarget => {
        const kind = targetKindOf(call.method);
        const reason = unnamedTargetReason(call, kind, word);

        switch (call.target.kind) {
          case "PATH":
            return { kind: "NOT_LISTED", target: { kind, name: call.target.path }, reason };
          case "EXPRESSION":
          case "SET_IN_BODY":
            return { kind: "NOT_NAMED", reason };
        }
      });
    }
  }
}

/**
 * Explains why a body has wait targets that the scan cannot name from call sites, or `undefined` when every call site
 * was named. Pure.
 */
export function unresolvedTargetReason(sites: SeenCallSites, candidates: TargetCandidates): string | undefined {
  return unresolvedTargets(sites, candidates)[0]?.reason;
}

/** The definitions that the run of the call can have; empty: the call writes none that the scan can tell. Pure. */
function observedDefinitions(
  call: ObservingCall,
  candidates: TargetCandidates,
  definitionInFile: (path: string) => WaitTargetDto | undefined,
): readonly WaitTargetDto[] {
  const { definition } = call;

  switch (definition.kind) {
    case "EXPRESSION":
    case "SET_IN_BODY":
      return [];
    case "PATH": {
      const written = definition.path.slice(definition.path.lastIndexOf(".") + 1);
      const isNamed = (candidate: TargetCandidate): boolean => isHeldAs(candidate, written);

      const listed = [
        ...targetsOf("TASK", candidates.tasks.filter(isNamed)),
        ...targetsOf("WORKFLOW", candidates.workflows.filter(isNamed)),
      ];

      const unlisted = listed.length === 0 ? definitionInFile(definition.path) : undefined;

      return unlisted === undefined ? listed : [unlisted];
    }
  }
}

/**
 * Why `waitsOn` does not answer for each call that observes another run, in the order of the calls. The core quarantines a
 * run that observes a run whose definition its version does not list, also a run that it started itself. A call whose
 * definition the scan cannot tell is a problem only when `declared` is empty: another entry may be its definition. Pure.
 */
export function undeclaredObservedRuns(input: {
  readonly calls: readonly ObservingCall[];
  readonly declared: readonly WaitTargetDto[];
  readonly candidates: TargetCandidates;
  /** The definition that the file of the body declares under a name, for one that `candidates` does not have. */
  readonly definitionInFile: (path: string) => WaitTargetDto | undefined;
}): readonly string[] {
  const isDeclared = (target: WaitTargetDto): boolean =>
    input.declared.some((listed) => listed.kind === target.kind && listed.name === target.name);

  return input.calls.flatMap((call): string[] => {
    const [first, ...others] = observedDefinitions(call, input.candidates, input.definitionInFile);

    if (first === undefined ? input.declared.length > 0 : [first, ...others].some(isDeclared)) {
      return [];
    }

    const which =
      first === undefined
        ? "the definition of the run is not written at the call"
        : `waitsOn does not list ${JSON.stringify(first.name)}`;

    return [`the body observes another run (${call.path}), and ${which}; list its definition in waitsOn`];
  });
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
