// The sites of the modules that decode answers of the core where a literal stays, with the reason of each. A reason that starts with
// `OPEN:` is not settled: the spec has no form for the absent fact, or the fix is not in this package, and the lead decides it. The
// text is the source of the expression with each run of white space as one space. `horsies/no-made-up-fact` fails on a site that is
// not in this list, and on an entry that matches no site, so the list only shrinks.

import type { AllowedMadeUpFact } from "./src/no-made-up-fact.ts";

const WORKER =
  "OPEN: an attempt of the test runtime has no worker, and the public `worker` is a number. The spec needs a variant for no worker (the Python client raises a defect on access).";

const STEP_CELL =
  "OPEN: a cell of a database step answer has one slot per kind, and a slot that is not there reads as a zero value. A missing slot is a defect.";

const DEFINITION_FACT =
  "OPEN: the name or the version of a definition (or of a limit) is made up when the definition is not known. A definition that the call needs and that is missing is a defect.";

const OPEN_OTHER =
  "OPEN: a literal stands in for a value that the core or a definition did not give.";

const STEP_ANSWER =
  "OPEN: a member of a database step parameter or answer that the bridge always gives reads as an empty list or text when it is missing. A missing member is a defect.";

const API_DEFAULT =
  "A documented default of an option of the API: a call that leaves the option out gets the default. The core gives no fact here.";

const DETAIL_TEXT =
  "The human text of an outcome or the name of a field. An absent message or field reads as the empty text, the public form of none; OPEN for the lead to confirm against the spec.";

const ARRAY_INDEX =
  "The index of a fixed array of 16 bytes (a UUID being made). It is always in range; `noUncheckedIndexedAccess` types the read as `number | undefined`. No fact of the core is read.";

const NO_ERRORS =
  "A definition that declares no errors has no `errors` list. The empty list is its true value, not a fact that the core did not give.";

const LEGACY_DECODER =
  "OPEN: a decoder that reads several key spellings of a dictionary of the core and ends with a literal. Each key and each type is a fact of the core; the decoder needs a rewrite on the generated wire decoders, which a missing fact turns into a defect.";

/** The allowed sites of each module, by the path under `horsies/src/`. */
export const MADE_UP_FACT_ALLOWED: Readonly<Record<string, readonly AllowedMadeUpFact[]>> = {
  "v9/attempt.ts": [
    { text: "meta.workerId ?? 0", reason: WORKER },
  ],
  "v9/caller_tx.ts": [
    { text: "cell.boolValue ?? false", reason: STEP_CELL },
    { text: "cell.floatValue ?? 0", reason: STEP_CELL },
    { text: "cell.intValue ?? 0n", reason: STEP_CELL },
    { text: "cell.textValue ?? \"\"", reason: STEP_CELL },
    { text: "def?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "limit._keyField ?? \"key\"", reason: OPEN_OTHER },
    { text: "limit._keyFn !== undefined ? limit._keyFn(input) : \"\"", reason: OPEN_OTHER },
    { text: "limit.name ?? withLimit.limit?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "outcome.message ?? \"database step statement failed\"", reason: STEP_ANSWER },
    { text: "outcome.message ?? \"database step statement refused\"", reason: STEP_ANSWER },
    { text: "outcome.refusal ?? \"REFUSED\"", reason: STEP_ANSWER },
    { text: "outcome.rows ?? []", reason: STEP_ANSWER },
    { text: "param.bytesArray ?? []", reason: STEP_ANSWER },
    { text: "param.intArray ?? []", reason: STEP_ANSWER },
    { text: "param.textArray ?? []", reason: STEP_ANSWER },
    { text: "params ?? []", reason: API_DEFAULT },
  ],
  "v9/context.ts": [
    { text: "ans.errorMessage ?? \"\"", reason: DETAIL_TEXT },
    { text: "bytes[6] ?? 0", reason: ARRAY_INDEX },
    { text: "bytes[8] ?? 0", reason: ARRAY_INDEX },
    { text: "cm._publishedName ?? \"\"", reason: OPEN_OTHER },
    { text: "def._signature.errors ?? []", reason: NO_ERRORS },
    { text: "def?._signature?.errors ?? []", reason: NO_ERRORS },
    { text: "def?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "def?.version ?? 1", reason: DEFINITION_FACT },
    { text: "internal._taskName ?? \"\"", reason: DEFINITION_FACT },
    { text: "internal._workflowName ?? \"\"", reason: DEFINITION_FACT },
    { text: "internal._workflowVersion ?? 1", reason: DEFINITION_FACT },
    { text: "options.runningSteps ?? \"STOP_RUNNING_STEPS\"", reason: API_DEFAULT },
    { text: "options.scope ?? \"STOP_IF_RUNNING\"", reason: API_DEFAULT },
    { text: "options?.onSignal ?? []", reason: API_DEFAULT },
    { text: "out.errorMessage ?? \"recorded value too large\"", reason: DETAIL_TEXT },
    { text: "parsed.code ?? \"TEXT_FORM_MALFORMED\"", reason: OPEN_OTHER },
    { text: "parsed.detail ?? \"invalid quarantine id\"", reason: DETAIL_TEXT },
  ],
  "v9/ids.ts": [
    { text: "(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ definition as { readonly name?: string } | undefined)?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "code ?? \"TEXT_FORM_MALFORMED\"", reason: OPEN_OTHER },
    { text: "defObj?.name ?? \"\"", reason: DEFINITION_FACT },
    { text: "defObj?.version ?? 0", reason: DEFINITION_FACT },
    { text: "detail ?? \"invalid text form\"", reason: DETAIL_TEXT },
  ],
  "v9/results.ts": [
    { text: "field ?? \"\"", reason: DETAIL_TEXT },
    { text: "optStrField(p, \"inner_code\") ?? optStrField(p, \"innerCode\") ?? \"INPUT_REFUSED\"", reason: OPEN_OTHER },
    { text: "optStrField(p, \"inner_field\") ?? optStrField(p, \"innerField\") ?? \"\"", reason: DETAIL_TEXT },
    { text: "options.runs ?? []", reason: API_DEFAULT },
    { text: "record.field ?? \"\"", reason: DETAIL_TEXT },
  ],
  "v9/subsurfaces.ts": [
    { text: "internal?._workflows ?? []", reason: OPEN_OTHER },
    { text: "options?.reasons !== undefined ? [...options.reasons] : []", reason: API_DEFAULT },
    { text: "ret._days ?? 1", reason: OPEN_OTHER },
  ],
  "v9/wire_convert.ts": [
    { text: "(/* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ raw as Record<string, unknown>)[\"tag\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "limit._keyFn !== undefined ? String(limit._keyFn(input)) : \"\"", reason: LEGACY_DECODER },
    { text: "obj[\"fireTime\"] ?? obj[\"fireTimeUs\"] ?? 0", reason: LEGACY_DECODER },
    { text: "obj[\"schedule\"] ?? obj[\"scheduleName\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "obj[\"sourceRunId\"] ?? obj[\"sourceTaskRunId\"] ?? obj[\"sourceWorkflowRunId\"] ?? obj[\"source\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "obj[\"tag\"] ?? obj[\"kind\"] ?? \"SENT_BY_CALLER\"", reason: LEGACY_DECODER },
    { text: "obj[\"taskRunId\"] ?? obj[\"runId\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "obj[\"workflowRunId\"] ?? obj[\"parentWorkflowRunId\"] ?? obj[\"runId\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "obj[\"workflowRunId\"] ?? obj[\"runId\"] ?? obj[\"run\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "once._window !== undefined ? durationToMicros(once._window, \"key.window\") : 0", reason: LEGACY_DECODER },
    { text: "raw[\"cause\"] ?? \"CANCELLED_BY_OPERATOR\"", reason: LEGACY_DECODER },
    { text: "raw[\"cause\"] ?? \"DEADLINE_PASSED_BEFORE_ATTEMPT\"", reason: LEGACY_DECODER },
    { text: "raw[\"errorCode\"] ?? raw[\"code\"] ?? \"UNHANDLED_EXCEPTION\"", reason: LEGACY_DECODER },
    { text: "raw[\"errorMessage\"] ?? raw[\"message\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "raw[\"tag\"] ?? raw[\"kind\"] ?? raw[\"end\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "ret._days ?? 1", reason: LEGACY_DECODER },
    { text: "runObj[\"id\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "runObj[\"kind\"] ?? \"workflow\"", reason: LEGACY_DECODER },
    { text: "srcObj[\"id\"] ?? \"\"", reason: LEGACY_DECODER },
    { text: "srcObj[\"kind\"] ?? \"task\"", reason: LEGACY_DECODER },
  ],
};
