// The sites of the modules that decode answers of the core where a literal stays, with the reason of each. A reason that starts with
// `OPEN:` is not settled: the spec has no form for the absent fact, or the fix is not in this package, and it needs a decision. The
// text is the source of the expression with each run of white space as one space. `horsies/no-made-up-fact` fails on a site that is
// not in this list, and on an entry that matches no site, so the list only shrinks.

import type { AllowedMadeUpFact } from "./src/no-made-up-fact.ts";

const WORKER =
  "OPEN: an attempt of the test runtime has no worker (the core gives `workerId` null there), and the public `worker` is a number that reads as 0. The spec names no state for an attempt without a worker; proposed: `worker: WorkerId | NoWorker`. The Python client raises a defect on access.";

const DEFINITION_FACT =
  "OPEN: a run reference made from an id alone (`TaskRunRef.ofId`, `DurableRunRef.ofId`) has no definition, and its name and version read as the empty text and 0. The spec names no state for a reference without a name; proposed: a variant `NameNotKnown` on the reference, as the reference of an id alone is the one state that has it.";

const API_DEFAULT =
  "A documented default of an option of the API: a call that leaves the option out gets the default. The core gives no fact here.";

const DETAIL_TEXT =
  "The human text of an outcome or the name of a field. An absent message or field reads as the empty text, the public form of none; OPEN: confirm against the spec.";

const ARRAY_INDEX =
  "The index of a fixed array of 16 bytes (a UUID being made). It is always in range; `noUncheckedIndexedAccess` types the read as `number | undefined`. No fact of the core is read.";

const NO_ERRORS =
  "A definition that declares no errors has no `errors` list. The empty list is its true value, not a fact that the core did not give.";

/** The allowed sites of each module, by the path under `horsies/src/`. */
export const MADE_UP_FACT_ALLOWED: Readonly<Record<string, readonly AllowedMadeUpFact[]>> = {
  "v9/attempt.ts": [
    { text: "meta.workerId ?? 0", reason: WORKER },
  ],
  "v9/caller_tx.ts": [
    { text: "params ?? []", reason: API_DEFAULT },
  ],
  "v9/context.ts": [
    { text: "def?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "def?.version ?? 1", reason: DEFINITION_FACT },
    { text: "ans.errorMessage ?? \"\"", reason: DETAIL_TEXT },
    { text: "bytes[6] ?? 0", reason: ARRAY_INDEX },
    { text: "bytes[8] ?? 0", reason: ARRAY_INDEX },
    { text: "def._signature.errors ?? []", reason: NO_ERRORS },
    { text: "def?._signature?.errors ?? []", reason: NO_ERRORS },
    { text: "options.runningSteps ?? \"STOP_RUNNING_STEPS\"", reason: API_DEFAULT },
    { text: "options.scope ?? \"STOP_IF_RUNNING\"", reason: API_DEFAULT },
    { text: "options?.onSignal ?? []", reason: API_DEFAULT },
    { text: "out.errorMessage ?? \"recorded value too large\"", reason: DETAIL_TEXT },
  ],
  "v9/ids.ts": [
    { text: "(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ definition as { readonly name?: string } | undefined)?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "defObj?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "defObj?.version ?? 0", reason: DEFINITION_FACT },
  ],
  "v9/results.ts": [
    { text: "field ?? \"\"", reason: "OPEN: `makeInvalidCall` without a field gives the empty text. The spec `InvalidCall.field` names the argument and has no form for a refusal that names none." },
    { text: "options.runs ?? []", reason: API_DEFAULT },
  ],
  "v9/subsurfaces.ts": [
    { text: "internal?._workflows ?? []", reason: "An app that has no definitions has no registered workflows. The empty list is the true value." },
    { text: "options?.reasons !== undefined ? [...options.reasons] : []", reason: API_DEFAULT },
  ],
  "v9/wire_convert.ts": [],
};
