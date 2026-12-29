// The wait targets of a durable function or a graph: the definitions whose runs a run of it may wait for.
//
// A wait target is a promise that the core keeps: a step whose target is not listed is refused at run time, and
// the cycle check of the run limits reads the listed targets. The list is strictly what the definition declares in
// `otherTargets` plus the targets that the body scan can name at call sites. An unnameable call, an unreadable body, or a
// context passed on never expands to every definition in the build. A call whose target the scan cannot name lists its
// candidates in `among`; without that list, `check` and `create` refuse it with `WAIT_TARGETS_NOT_DECLARED`, also beside a
// `otherTargets`. For a body that the scan cannot read or follow, `otherTargets` declares the possible targets: with none it is the
// same problem, and beside one a context passed on is the finding `WAIT_TARGET_NOT_NAMED`. A call that writes one fixed name
// under which no definition is listed (a renamed import, a definition that a function makes) is
// `STEP_CALL_NOT_IN_DEFINITIONS`, and beside an `otherTargets` the same finding: the scan does not follow the name.

import { targetKindOf, type TargetMethod } from "../check/body_rules.ts";
import type { CallTarget, ContextTargetCall, ObservingCall } from "../check/body_scan.ts";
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

/** The definitions that `target` names: the program holds the definition under the last name of the path. A name that
 * the body sets names none, whatever its text is. Pure. */
function matchTarget(candidates: readonly TargetCandidate[], target: CallTarget): readonly TargetCandidate[] {
  switch (target.kind) {
    case "EXPRESSION":
    case "SET_IN_BODY":
      return [];
    case "PATH": {
      const written = target.path.slice(target.path.lastIndexOf(".") + 1);

      return candidates.filter((candidate) => isHeldAs(candidate, written));
    }
  }
}

/** The targets of the call that name no definition; empty: the scan names each definition that the call can start. A call
 * with an `among` that it writes out is answered by that list. Pure. */
function unansweredTargets(candidates: readonly TargetCandidate[], call: ContextTargetCall): readonly CallTarget[] {
  switch (call.among.kind) {
    case "NOT_WRITTEN":
      return matchTarget(candidates, call.target).length === 0 ? [call.target] : [];
    case "LISTED":
      return call.among.targets.filter((target) => matchTarget(candidates, target).length === 0);
    case "NOT_READABLE":
      return [{ kind: "EXPRESSION" }];
  }
}

/** The definitions that the call can start: the one that it names, and each one of its `among`. Pure. */
export function matchCall(candidates: readonly TargetCandidate[], call: ContextTargetCall): readonly TargetCandidate[] {
  const listed = call.among.kind === "LISTED" ? call.among.targets : [];

  return [call.target, ...listed].flatMap((target) => matchTarget(candidates, target));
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

/** Why the scan cannot tell which definition of the kind `of` the call starts, and what the author can do. Pure. */
function unnamedTargetReason(call: ContextTargetCall, target: CallTarget, of: WaitTargetDto["kind"], word: ScannedFunction): string {
  const kind = WORD_OF_KIND[of];
  const where = `the ${word} calls ${call.method} at ${positionInBody(call.position)}`;
  const repair = `list each ${kind} that this call can start in its \`among\`, by name`;

  if (call.among.kind === "NOT_READABLE") {
    return `${where} with an \`among\` that is no written list of names; ${repair}`;
  }

  switch (target.kind) {
    case "EXPRESSION":
      return `${where} with an expression that names no ${kind}; ${repair}`;
    case "SET_IN_BODY":
      return `${where} with \`${target.path}\`, a name that the ${word} sets itself, so the scan cannot tell which ${kind} it holds; ${repair}`;
    case "PATH":
      return `${where} with \`${target.path}\`, and no listed ${kind} is declared under that name; call it by the name of its declaration, or list it in otherTargets`;
  }
}

/** Why a body or a builder has a target that is not in its step definitions. */
export type UnresolvedTarget =
  /** The call writes a name, and no listed definition has it. `target` holds the name as the body writes it. */
  | { readonly kind: "NOT_LISTED"; readonly target: WaitTargetDto; readonly reason: string }
  /** The scan cannot tell which definition the body calls. */
  | { readonly kind: "NOT_NAMED"; readonly reason: string };

/** Each target of a scanned call that no listed definition answers, in the order of the calls. An `otherTargets` answers for a
 * `NOT_LISTED` one, and never for a `NOT_NAMED` one: that call needs an `among`. Pure. */
export function unresolvedCalls(
  sites: SeenCallSites,
  candidates: TargetCandidates,
  word: ScannedFunction = "body",
): readonly UnresolvedTarget[] {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return [];
    case "SCANNED":
      return sites.calls.flatMap((call) => {
        const kind = targetKindOf(call.method);

        return unansweredTargets(candidatesOf(kind, candidates), call).map((target): UnresolvedTarget => {
          const reason = unnamedTargetReason(call, target, kind, word);

          switch (target.kind) {
            case "PATH":
              return { kind: "NOT_LISTED", target: { kind, name: target.path }, reason };
            case "EXPRESSION":
            case "SET_IN_BODY":
              return { kind: "NOT_NAMED", reason };
          }
        });
      });
  }
}

/** What hides calls from the scan. `otherTargets` answers for these calls. */
export type HiddenCalls =
  | { readonly kind: "NONE" }
  /** The source was not scanned. Its own finding names the cause. */
  | { readonly kind: "NOT_SCANNED"; readonly reason: string }
  | { readonly kind: "PASSED_ON"; readonly reason: string };

/** What hides calls of the scanned function from the scan, with the text for its author. Pure. */
export function hiddenCalls(sites: SeenCallSites, word: ScannedFunction = "body"): HiddenCalls {
  switch (sites.kind) {
    case "NOT_SCANNED":
      return {
        kind: "NOT_SCANNED",
        reason: `the ${word} could not be scanned, so its ${WORD_OF_TARGETS[word]} cannot be named; declare the possible targets in otherTargets`,
      };
    case "SCANNED":
      return sites.contextUse === "METHOD_CALLS_ONLY"
        ? { kind: "NONE" }
        : {
            kind: "PASSED_ON",
            reason: `the ${word} gives its ${WORD_OF_PARAMETER[word]} to code that the check does not read; otherTargets must list each task and workflow that this code can call, or the run is quarantined`,
          };
  }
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
 * Why `otherTargets` does not answer for each call that observes another run, in the order of the calls. The core quarantines a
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
        : `otherTargets does not list ${JSON.stringify(first.name)}`;

    return [`the body observes another run (${call.path}), and ${which}; list its definition in otherTargets`];
  });
}

/**
 * The step targets of a durable function: what `otherTargets` declares plus the targets that scanned call sites name. Pure.
 */
export function durableStepTargets(input: {
  readonly declared: readonly WaitTargetDto[];
  readonly sites: SeenCallSites;
  readonly candidates: TargetCandidates;
  readonly self: string;
}): WaitTargetDto[] {
  return dedupe([...input.declared, ...namedStepTargets(input.sites, input.candidates)]);
}
