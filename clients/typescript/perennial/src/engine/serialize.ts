// Serialization of Definitions, ClientConfig, Database, and CodeManifest into
// the exact JSON DTOs parsed by the native Rust bridge (`parse_config.rs`,
// `parse_definitions.rs`, `app_code.rs`).
//
// Every number of a declaration is written as the app gives it: the core's check owns every bound and refuses a number
// outside the bound of its field (`VALUE_OUT_OF_BOUND`), also one that is not whole or not finite. A length of a
// declaration is written in microseconds as the app gives it, also one at or below zero or with a part below one
// microsecond (the check refuses it with `DURATION_NOT_ABOVE_ZERO` or `DURATION_NOT_WHOLE_MICROSECONDS`). The client
// checks no bound of its own.

import { CLIENT_DEFAULTS } from "../_catalog/defaults.ts";
import { walkChildNesting } from "../check/child_nesting.ts";
import type { ChildStarts, NestedGraphRun } from "../check/child_nesting.ts";
import { buildGraphBlueprintJson, buildGraphForCheck, GraphBuildMistake } from "./graph.ts";
import { scanBody } from "../check/body_scan.ts";
import type { AskedPatch, NamedWaitFaultCode, ParseProgram } from "../check/body_scan.ts";
import { unreadStopRequestProblems } from "../check/stop_request.ts";
import { positionInBody, problemsOfScan, toHostProblemDtos } from "../check/host_problems.ts";
import type { ReadSource } from "../check/declared_names.ts";
import {
  dedupe,
  durableStepTargets,
  inlineStepTasks,
  namedStepTargets,
  targetCandidates,
  undeclaredObservedRuns,
  hiddenCalls,
  unresolvedCalls,
} from "./wait_targets.ts";
import { definitionsInFile, provenUnlistedSends } from "../check/unlisted_sends.ts";
import type { ScannedFunction, SeenCallSites, TargetCandidates, WaitTargetDto } from "./wait_targets.ts";
import { wrongKeyFieldDetail } from "../check/run_limit_key.ts";
import { codeMemberDetail, declaresCodeMember, errorDataSchemaOf } from "../check/error_data.ts";
import { collectRecordUnions } from "../check/record_unions.ts";
import type { RecordUnionWire } from "../check/record_unions.ts";
import type { BodyCheckProblem, CheckSubject } from "../check/host_problems.ts";
import { parseJsonText } from "./json_text.ts";
import { asSchemaInternal, encodeSchemaBytes, fromWireJsonValue, schemaOk } from "./schema.ts";
import type { SchemaResult } from "./schema.ts";
import { UTF8_DECODER } from "./ids.ts";
import { PerennialDefect } from "../defect.ts";
import { readThrown } from "../thrown-facts.ts";
import { schedulePatternText } from "./schedule_checks.ts";
import { durationToMicros, MICROS_PER_DAY, MICROS_PER_SECOND } from "./units.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import { raiseSite, siteDto, type SourceSite } from "./caller_site.ts";
import type {
  CapInternal,
  IdleCloseInternal,
  OutputLimitInternal,
  StoredValueLimitInternal,
  DatabaseStepTaskDefinitionInternal,
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  EndHookInternal,
  ExecutionInternal,
  GraphDefinitionInternal,
  PublishedValueInternal,
  QueueInternal,
  RetentionInternal,
  RetryInternal,
  RunLimitInternal,
  ScheduleInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
  TaskImplementationInternal,
  WorkflowImplementationInternal,
} from "./definitions.ts";
import { codeSchedulesOf } from "./definitions.ts";
import type {
  AnyErrorDefinition,
  AnyPublishedValue,
  AnySignal,
  Cluster,
  Database,
  Definitions,
  Duration,
  GraphBody,
  IdleClose,
  MatchKey,
  Schema,
  ValueCodec,
  StoredValueLimit,
} from "./types.ts";

/** What each fault of the members of a `ctx.waitFirst` says. */
const NAMED_WAIT_FAULT_TEXT: Readonly<Record<NamedWaitFaultCode, string>> = {
  WAIT_MEMBER_LIST_NOT_LITERAL: "the members of ctx.waitFirst are not an object literal that the call writes; a list built at run time is ctx.waitFirstList",
  WAIT_MEMBER_NAME_NOT_LITERAL: "a member name of ctx.waitFirst is computed",
  WAIT_MEMBER_COUNT_ABOVE_MAXIMUM: "ctx.waitFirst names more than 8 members",
  WAIT_MEMBER_NAME_EMPTY: "a member of ctx.waitFirst has the empty name",
  WAIT_MEMBER_NAME_NOT_IDENTIFIER: "a member name of ctx.waitFirst is not an identifier, or is _ or __proto__",
};

/** The schema of the published value declaration `published`. Pure. */
function publishedSchema(published: AnyPublishedValue): Schema<unknown> {
  // SAFETY: `definePublishedValue` is the only maker of a published value declaration, and it gives each one its schema.
  return (published as PublishedValueInternal<unknown>)._schema;
}

/** One declared type of a definition and where it stands in the definition: `input`, `output`, `published:<name>`,
 * `signal:<name>` or `signal_reply:<name>`. */
interface DeclaredType {
  readonly location: string;
  readonly schema: Schema<unknown>;
}

/** The input, the output and the published values of a definition, as declared types. Pure. */
function definitionTypes(
  signature: { readonly input: Schema<unknown>; readonly output: Schema<unknown> },
  published: readonly AnyPublishedValue[],
): DeclaredType[] {
  return [
    { location: "input", schema: signature.input },
    { location: "output", schema: signature.output },
    ...published.map((value) => ({ location: `published:${value.name}`, schema: publishedSchema(value) })),
  ];
}

/** The payload of each signal of a workflow, and the reply of each signal that declares one, as declared types. Pure. */
function signalTypes(signals: readonly AnySignal[]): DeclaredType[] {
  return signals.flatMap((signal) => {
    // SAFETY: public branded handle was constructed by this package (`defineSignal`) with its internal schemas.
    const internal = signal as unknown as SignalDefinitionInternal<string, unknown, unknown>;
    const payload: DeclaredType = { location: `signal:${internal.name}`, schema: internal._payloadSchema };

    return internal._replySchema === undefined
      ? [payload]
      : [payload, { location: `signal_reply:${internal.name}`, schema: internal._replySchema }];
  });
}

/** Adds the record unions of each declared type in `types` to `out`, under the check subject `subject`. */
function collectDeclaredRecordUnions(subject: string, types: readonly DeclaredType[], out: RecordUnionWire[]): void {
  for (const declared of types) {
    collectRecordUnions(subject, declared.location, declared.schema, out);
  }
}

/** `true` when JSON text holds the escape of a lone surrogate (a high surrogate escape not followed by a low
 * surrogate escape, or a low surrogate escape alone). An escaped backslash before `u` is valid text. Pure. */
function hasLoneSurrogateEscape(text: string): boolean {
  let index = 0;

  while (index < text.length) {
    if (text[index] !== "\\") {
      index += 1;
      continue;
    }

    if (text[index + 1] !== "u") {
      // Skip the escaped character: an escaped backslash does not start a `\u` escape.
      index += 2;
      continue;
    }

    const code = Number.parseInt(text.slice(index + 2, index + 6), 16);

    if (Number.isNaN(code) || code < 0xd800 || code > 0xdfff) {
      index += 6;
      continue;
    }

    if (code >= 0xdc00) {
      return true;
    }

    if (text[index + 6] === "\\" && text[index + 7] === "u") {
      const low = Number.parseInt(text.slice(index + 8, index + 12), 16);

      if (low >= 0xdc00 && low <= 0xdfff) {
        index += 12;
        continue;
      }
    }

    return true;
  }

  return false;
}

/**
 * The text of a check input of a graph that end hooks start. Perennial writes the input of an end hook itself, so a sample
 * of one has no JSON text. The core only compares the text of a check input with the static input of a child node, which
 * is JSON; this text is no JSON, so it equals none.
 */
const END_HOOK_CHECK_INPUT_TEXT = "the input of an end hook";

/** Whether `schema` is the input of an end hook. Pure. */
function isEndHookInput(schema: Schema<unknown>): boolean {
  const { tag } = asSchemaInternal(schema)._kind;

  return tag === "runEndHookInput" || tag === "stepEndHookInput";
}

/** The text of the check input `checkInput` of a graph whose input is `schema`: its JSON, or `END_HOOK_CHECK_INPUT_TEXT`
 * for the input of an end hook. Fails for a value that does not fit the schema. Pure. */
function checkInputText(schema: Schema<unknown>, checkInput: unknown): SchemaResult<string> {
  if (isEndHookInput(schema)) {
    return schemaOk(END_HOOK_CHECK_INPUT_TEXT);
  }

  const encoded = encodeSchemaBytes(schema, checkInput);

  return encoded.ok ? schemaOk(UTF8_DECODER.decode(encoded.value)) : encoded;
}

export interface SerializedDefinitions {
  readonly bundleJson: string;
  readonly codeManifestJson: string;
  readonly registeredTaskNames: readonly string[];
  readonly registeredBlockingTaskNames: readonly string[];
  readonly registeredDbStepNames: readonly string[];
  readonly registeredDurableKeys: readonly string[];
  readonly registeredGraphKeys: readonly string[];
}

function durationOrDefaultUs(value: Duration | undefined, defaultSeconds: number, field: string): number {
  return value !== undefined ? durationToMicros(value, field) : defaultSeconds * MICROS_PER_SECOND;
}

/** The microseconds of a length of a declaration as the app gives it: a number at or below zero, or with a part below
 * one microsecond, is written as it is, and the check refuses it with the code of its cause. Defect: a value that was
 * not built by `Duration` (no finite number of microseconds). Pure. */
function declaredMicros(value: Duration, field: string): number {
  const micros: unknown = value.microseconds;

  if (typeof micros !== "number" || !Number.isFinite(micros)) {
    throw new PerennialDefect("Duration", `${field}: expected a Duration built with Duration.microseconds / milliseconds / seconds / minutes / hours / days`);
  }

  return micros;
}

/** The days of a record window as given: a length that is not a whole number of days is a number with a fraction,
 * which the check refuses (`DURATION_NOT_WHOLE_DAYS`: the windows are whole days). */
function declaredDaysOrDefault(value: Duration | undefined, defaultSeconds: number, field: string): number {
  return value === undefined ? (defaultSeconds * MICROS_PER_SECOND) / MICROS_PER_DAY : declaredMicros(value, field) / MICROS_PER_DAY;
}

/** The stored form of a JSON text with no value codec: the header byte `0x00`, then the text. The core holds the static
 * input of a node in this form, and compares the check input of a graph with it. */
function plainStoredText(json: string): string {
  return `\u0000${json}`;
}

/** `JSON.stringify` writes `null` for a number that is not finite. This replacer writes its text instead (`NaN`,
 * `Infinity`, `-Infinity`), which the bridge reads as a number that is not whole, so the check refuses it with the
 * field that holds it. */
function notFiniteAsText(_key: string, value: unknown): unknown {
  return typeof value === "number" && !Number.isFinite(value) ? String(value) : value;
}

type RetentionDto = { readonly kind: "FOREVER" } | { readonly kind: "PERIOD"; readonly days: number };

function serializeRetention(ret: RetentionInternal): RetentionDto {
  if (ret._kind === "FOREVER") {
    return { kind: "FOREVER" };
  }

  if (ret._days === undefined) {
    throw new PerennialDefect("Retention", "a period retention holds no days: it was not built by Retention.days");
  }

  return { kind: "PERIOD", days: ret._days };
}

/** A cap of running tasks, of a queue or of the cluster: `UNLIMITED`, or at most `limit` with the default stripes. */
function serializeCap(cap: CapInternal): unknown {
  return cap._limit === null
    ? { kind: "UNLIMITED" }
    : { kind: "AT_MOST", limit: cap._limit, stripes: cap._stripes ?? null };
}

/** The stored value limit of the cluster as declared, or the default of the core. Pure. */
function serializeStoredValueLimit(limit: StoredValueLimit | undefined): unknown {
  if (limit === undefined) {
    return { kind: "AT_MOST_BYTES", bytes: CLIENT_DEFAULTS.cluster.storedValueLimitBytes };
  }

  // SAFETY: a stored value limit is made by `StoredValueLimit`, which builds a `StoredValueLimitInternal`.
  return (limit as unknown as StoredValueLimitInternal)._limit;
}

/** The output limit of a task as declared, or `null` for none: the core applies its default. Pure. */
function serializeOutputLimit(limit: OutputLimitInternal | undefined): unknown {
  if (limit === undefined) {
    return null;
  }

  return limit._limit === null ? { kind: "UNLIMITED" } : { kind: "AT_MOST", bytes: limit._limit };
}

/** The cancel grace of a task as declared, in microseconds, or `null` for none. An isolated task whose body decides at
 * a stop request sends none (the core waits for the body). A shared thread task sends the grace that it declares, and
 * the check refuses it (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`: a thread cannot be cancelled); it has no default
 * grace. Pure. */
function cancelGraceOf(execution: ExecutionInternal): number | null {
  switch (execution._mode) {
    case "ISOLATED":
      return execution._grace === undefined ? null : declaredMicros(execution._grace, "execution.cancelGrace");
    case "SHARED_ASYNC":
    case "SHARED_THREAD":
      return execution._grace === undefined ? null : declaredMicros(execution._grace, "execution.cancelGrace");
    default:
      return execution._mode satisfies never;
  }
}

/** The key of a declaration in the bundle: its JSON text, as the bundle writes it. Two declarations with one key are
 * the same declaration and are listed once. Pure. */
function declarationKey(dto: unknown): string {
  return JSON.stringify(dto, notFiniteAsText);
}

/** Appends to `merged` each published value name of one workflow version, in its order, until `merged` holds the name
 * as many times as the version lists it: two versions that list a name once give one entry, and a version that lists a
 * name twice gives two (the check refuses that version: `PUBLISHED_VALUE_NAME_REPEATED`). */
function mergePublishedNames(
  merged: { readonly name: string; readonly site: ReturnType<typeof siteDto> }[],
  version: readonly { readonly name: string; readonly site: ReturnType<typeof siteDto> }[],
): void {
  const heldCounts = new Map<string, number>();

  for (const entry of merged) {
    heldCounts.set(entry.name, (heldCounts.get(entry.name) ?? 0) + 1);
  }

  const listed = new Map<string, number>();

  for (const entry of version) {
    listed.set(entry.name, (listed.get(entry.name) ?? 0) + 1);
  }

  for (const entry of version) {
    const held = heldCounts.get(entry.name) ?? 0;

    if (held < (listed.get(entry.name) ?? 0)) {
      merged.push(entry);
      heldCounts.set(entry.name, held + 1);
    }
  }
}

function siteOfObject(value: object): ReturnType<typeof siteDto> {
  const site: unknown = Reflect.get(value, "_site");

  if (typeof site !== "object" || site === null) {
    return null;
  }

  const file: unknown = Reflect.get(site, "file");
  const line: unknown = Reflect.get(site, "line");
  const column: unknown = Reflect.get(site, "column");

  if (typeof file !== "string" || typeof line !== "number" || typeof column !== "number") {
    return null;
  }

  return siteDto({ file, line, column });
}

function errorSiteOf(definition: AnyErrorDefinition): ReturnType<typeof siteDto> {
  return siteOfObject(definition);
}

function serializeRunLimitBinding(
  limit: RunLimitInternal | undefined,
): { readonly limit_name: string; readonly scope: string } | null {
  if (limit === undefined) {
    return null;
  }

  return { limit_name: limit.name, scope: limit._scope };
}

/** The codes that a retry policy names, as texts and as typed codes (a built-in code or a declared error code). Pure. */
export function retryCodeStrings(retry: RetryInternal<AnyErrorDefinition>): {
  readonly strings: string[];
  readonly codes: readonly { readonly kind: "BUILT_IN" | "DECLARED"; readonly code: string }[];
} {
  const strings: string[] = [];
  const codes: { readonly kind: "BUILT_IN" | "DECLARED"; readonly code: string }[] = [];

  for (const item of retry._on) {
    if (typeof item === "string") {
      strings.push(item);
      codes.push({ kind: "BUILT_IN", code: item });
    } else {
      strings.push(item.code);
      codes.push({ kind: "DECLARED", code: item.code });
    }
  }

  return { strings, codes };
}

/** The waits of a fixed retry. Defect when the policy holds none: it was not built by `Retry.fixed`. */
function fixedIntervalsOf(retry: RetryInternal<AnyErrorDefinition>): readonly Duration[] {
  if (retry._intervals === undefined) {
    throw new PerennialDefect("Retry", "a fixed retry holds no waits: it was not built by Retry.fixed");
  }

  return retry._intervals;
}

/** The base wait of an exponential retry. Defect when the policy holds none: it was not built by `Retry.exponential`. */
function exponentialBaseOf(retry: RetryInternal<AnyErrorDefinition>): Duration {
  if (retry._base === undefined) {
    throw new PerennialDefect("Retry", "an exponential retry holds no base wait: it was not built by Retry.exponential");
  }

  return retry._base;
}

/** The retry policy of a task as declared: its codes (typed built-in or declared), its attempts, its jitter and its
 * waits as given. The check refuses each number outside its bound. */
function serializeDeclaredRetry(retry: RetryInternal<AnyErrorDefinition> | undefined, isSet: boolean): unknown {
  if (!isSet) {
    return { kind: "NOT_SET" };
  }

  return serializeRetry(retry);
}

function serializeRetry(retry: RetryInternal<AnyErrorDefinition> | undefined): unknown {
  if (retry === undefined || retry._kind === "NONE") {
    return { kind: "NO_RETRY" };
  }

  const backoff =
    retry._kind === "FIXED"
      ? {
          kind: "FIXED",
          intervals_micros: fixedIntervalsOf(retry).map((interval) => declaredMicros(interval, "retry.intervals")),
        }
      : {
          kind: "EXPONENTIAL",
          base_micros: declaredMicros(exponentialBaseOf(retry), "retry.base"),
          max_delay_micros: retry._maxDelay !== undefined ? declaredMicros(retry._maxDelay, "retry.maxDelay") : null,
        };

  return {
    kind: "RETRY_ON",
    codes: retryCodeStrings(retry).codes,
    max_attempts: retry._maxAttempts,
    jitter_percent: retry._jitterPct,
    backoff,
  };
}

/**
 * The stored step-options text that the core writes from the task's typed retry declaration and timeout, for the
 * retry of an inline or database step. `null` when the task has no retry policy: the step has one attempt. Pure.
 */
export function storedStepOptionsText(
  retry: RetryInternal<AnyErrorDefinition> | undefined,
  timeout: Duration,
): string | null {
  if (retry === undefined || retry._kind === "NONE") {
    return null;
  }

  const { codes } = retryCodeStrings(retry);

  const backoff =
    retry._kind === "FIXED"
      ? {
          kind: "FIXED",
          intervals_micros: fixedIntervalsOf(retry).map((interval) => declaredMicros(interval, "retry.intervals")),
        }
      : {
          kind: "EXPONENTIAL",
          base_micros: declaredMicros(exponentialBaseOf(retry), "retry.base"),
          max_delay_micros: retry._maxDelay !== undefined ? declaredMicros(retry._maxDelay, "retry.maxDelay") : null,
        };

  const retryJson = JSON.stringify({
    kind: "RETRY_ON",
    codes,
    max_attempts: retry._maxAttempts,
    jitter_percent: retry._jitterPct,
    backoff,
  });

  const outcome = unwrapSync("storedStepOptions", () =>
    getAddon().storedStepOptions(retryJson, durationToMicros(timeout, "timeout")),
  );

  if (!outcome.ok) {
    throw new PerennialDefect("storedStepOptions", outcome.detail ?? "the core refused the retry declaration");
  }

  return outcome.value ?? null;
}

function serializeHookTarget(hook: EndHookInternal<unknown>): unknown {
  if (hook._kind === "TASK") {
    if (hook._taskName === undefined) {
      throw new PerennialDefect("EndHook", "a task end hook names no task: it was not built by EndHook.task");
    }

    return {
      kind: "TASK",
      task_name: hook._taskName,
      deadline_us: hook._startWithin !== undefined ? declaredMicros(hook._startWithin, "endHooks.startWithin") : null,
    };
  }

  if (hook._workflowName === undefined || hook._workflowVersion === undefined) {
    throw new PerennialDefect("EndHook", "a workflow end hook names no workflow version: it was not built by EndHook.workflow");
  }

  return { kind: "WORKFLOW_VERSION", workflow_name: hook._workflowName, version: hook._workflowVersion };
}

/** The target of a wait that a definition declares. Defect: a value that is no definition (a program with no type check
 * can give any value). Pure. */
export function serializeWaitTarget(target: {
  readonly kind: "TASK" | "DATABASE_STEP_TASK" | "DURABLE_FUNCTION" | "GRAPH";
  readonly name: string;
}): WaitTargetDto {
  switch (target.kind) {
    case "TASK":
    case "DATABASE_STEP_TASK":
      return { kind: "TASK", name: target.name };
    case "DURABLE_FUNCTION":
    case "GRAPH":
      return { kind: "WORKFLOW", name: target.name };
    default:
      throw new PerennialDefect(
        "WaitTarget",
        `the wait target kind ${JSON.stringify(target.kind)} is not a task or workflow definition`,
      );
  }
}

function serializeClusterSettings(cluster: Cluster | undefined): unknown {
  // SAFETY: a cap is made by `Cap`, which builds a `CapInternal`.
  const cap = cluster?.clusterCap as unknown as CapInternal | undefined;

  return {
    stored_value_limit: serializeStoredValueLimit(cluster?.storedValueLimit),
    cluster_cap: cap === undefined ? { kind: "UNLIMITED" } : serializeCap(cap),
    worker_snapshot_days: declaredDaysOrDefault(cluster?.workerSnapshots, CLIENT_DEFAULTS.cluster.workerSnapshotsSeconds, "cluster.workerSnapshots",
    ),
    incident_record_days: declaredDaysOrDefault(cluster?.incidentRecords, CLIENT_DEFAULTS.cluster.incidentRecordsSeconds, "cluster.incidentRecords",
    ),
    request_record_days: declaredDaysOrDefault(cluster?.repeatRecords, CLIENT_DEFAULTS.cluster.repeatRecordsSeconds, "cluster.repeatRecords",
    ),
    batches_at_once: cluster?.batchesAtOnce ?? CLIENT_DEFAULTS.cluster.batchesAtOnce,
    lock_entries_for_other_apps:
      cluster?.lockEntriesForOtherApps ?? CLIENT_DEFAULTS.cluster.lockEntriesForOtherApps,
    suspected_tasks: cluster?.suspectedTasks ?? "TEST_ALONE",
    site: null,
  };
}

/** The details of the questions of a body about a patch that its definition does not declare. A variable beside a declared
 * patch is not judged: the source of the body does not show which patch it holds. Pure. */
function undeclaredPatches(asked: readonly AskedPatch[], declared: readonly string[]): readonly string[] {
  const declares = declared.length === 0 ? "declares no patch" : `declares ${declared.join(", ")}`;

  return asked.flatMap((patch) => {
    switch (patch.kind) {
      case "MADE_IN_PLACE":
        return declared.includes(patch.name) ? [] : [`the body asks about the patch \`${patch.name}\`, and the definition ${declares}`];
      case "HELD_ELSEWHERE":
        return declared.length > 0 ? [] : [`the body asks about the patch \`${patch.written}\`, and the definition ${declares}`];
    }
  });
}

/** The problem or the finding of calls that the scan cannot see: `WAIT_TARGETS_NOT_DECLARED` with no `otherTargets`, and the finding
 * `WAIT_TARGET_NOT_NAMED` for a first parameter that is passed on beside one. Pure. */
function hiddenCallProblems(input: {
  readonly sites: SeenCallSites;
  readonly word: ScannedFunction;
  readonly declaresOtherTargets: boolean;
  readonly subject: CheckSubject;
  readonly site: SourceSite | undefined;
}): readonly BodyCheckProblem[] {
  const { subject, site } = input;
  const hidden = hiddenCalls(input.sites, input.word);

  switch (hidden.kind) {
    case "NONE":
      return [];
    case "NOT_SCANNED":
      return input.declaresOtherTargets ? [] : [{ code: "WAIT_TARGETS_NOT_DECLARED", subject, detail: hidden.reason, site }];
    case "PASSED_ON":
      return [
        { code: input.declaresOtherTargets ? "WAIT_TARGET_NOT_NAMED" : "WAIT_TARGETS_NOT_DECLARED", subject, detail: hidden.reason, site },
      ];
  }
}

/**
 * The problems of the node targets that the scan of a graph builder cannot name: `WAIT_TARGETS_NOT_DECLARED` for each call,
 * also beside an `otherTargets`, and the ones of the calls that it cannot see. `hasUnlistedNode`: a node of a checked graph has a
 * target that the definitions do not list. The core refuses that node at its place (`NODE_DEFINITION_NOT_IN_DEFINITIONS`),
 * and the scan cannot tell which call made it, so a call that writes a name of no listed definition is no second problem.
 * Pure.
 */
function builderTargetProblems(input: {
  readonly sites: SeenCallSites;
  readonly candidates: TargetCandidates;
  readonly declaresOtherTargets: boolean;
  readonly hasUnlistedNode: boolean;
  readonly subject: CheckSubject;
  readonly site: SourceSite | undefined;
}): readonly BodyCheckProblem[] {
  const { sites, declaresOtherTargets, subject, site } = input;

  const unresolved = unresolvedCalls(sites, input.candidates, "builder").filter(
    (entry) => entry.kind === "NOT_NAMED" || !input.hasUnlistedNode,
  );

  return [
    ...hiddenCallProblems({ sites, word: "builder", declaresOtherTargets, subject, site }),
    ...unresolved.map((entry): BodyCheckProblem => ({
      code: entry.kind === "NOT_LISTED" && declaresOtherTargets ? "WAIT_TARGET_NOT_NAMED" : "WAIT_TARGETS_NOT_DECLARED",
      subject,
      detail: entry.reason,
      site,
    })),
  ];
}

/** Serialize a `Definitions` bundle into `DefinitionsBundleDto` + `CodeManifestDto`. */
export function serializeDefinitions(
  definitions: Definitions,
  options?: {
    readonly valueCodec?: ValueCodec | undefined;
    /** Whether this process runs bodies; absent: it does. */
    readonly bodies?: "RUN_BY_THIS_PROCESS" | "NOT_RUN_BY_THIS_PROCESS" | undefined;
    /** Parses body source for the scan of durable bodies, graph builders and the task bodies that a stop request is left to;
     * absent: no body is scanned. */
    readonly parseProgram?: ParseProgram | undefined;
    /** Reads the source files that declare the definitions, for the names that a scanned body or builder writes at its step,
     * child and node calls; absent: the scan compares the names of the definitions. */
    readonly readSource?: ReadSource | undefined;
  },
): SerializedDefinitions {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defs = definitions as unknown as DefinitionsInternal;
  const retentionMap = new Map<string, { readonly family: string; readonly retention: RetentionDto }>();
  const errorCodes = new Map<string, ReturnType<typeof siteDto>>();
  const repeatedErrorCodes: { readonly code: string; readonly site: ReturnType<typeof siteDto> }[] = [];
  // One entry for each distinct declaration, keyed by its JSON text: two declarations of one name with different
  // settings are two entries, and the check refuses the name (`RUN_LIMIT_NAME_REPEATED`, `QUEUE_NAME_REPEATED`).
  const runLimitMap = new Map<string, unknown>();
  const queueMap = new Map<string, unknown>();
  const tasksDto: unknown[] = [];

  /** One workflow of the bundle: the form of its first version, the distinct (name, buffer limit) signals of all its
   * versions in version order (a name with two limits or two match key rules is two entries, which the check
   * refuses: `SIGNAL_BUFFER_LIMIT_CONFLICT`, `SIGNAL_MATCH_KEY_RULE_CONFLICT`), and its published value names (`mergePublishedNames`). */
  const workflowsMap = new Map<
    string,
    {
      readonly name: string;
      readonly form: string;
      readonly site: ReturnType<typeof siteDto>;
      readonly signals: Map<
        string,
        {
          readonly name: string;
          readonly buffer_limit: number;
          readonly match_key_rule: MatchKey;
          readonly site: ReturnType<typeof siteDto>;
        }
      >;
      readonly published: { readonly name: string; readonly site: ReturnType<typeof siteDto> }[];
    }
  >();

  const workflowVersionsDto: unknown[] = [];
  const blueprintsDto: unknown[] = [];
  const bodyScansDto: unknown[] = [];
  const recordUnionsDto: RecordUnionWire[] = [];
  const hostProblemsDto: unknown[] = [];
  /** The declared errors whose data schema was looked at. */
  const errorsWithReadData = new Set<AnyErrorDefinition>();
  const codeSchedulesDto: unknown[] = [];

  const registeredTaskNames: string[] = [];
  const registeredBlockingTaskNames: string[] = [];
  const registeredDbStepNames: string[] = [];
  const registeredDurableKeys: string[] = [];
  const registeredGraphKeys: string[] = [];

  const durableManifestEntries: {
    readonly name: string;
    readonly version: number;
  }[] = [];

  const graphManifestEntries: { readonly name: string; readonly version: number }[] = [];
  const valueTypeOwners: unknown[] = [];

  const addRetention = (family: "TASK" | "WORKFLOW", ret: RetentionInternal): void => {
    const retention = serializeRetention(ret);
    const key = `${family}:${retention.kind}:${retention.kind === "PERIOD" ? String(retention.days) : ""}`;

    if (!retentionMap.has(key)) {
      retentionMap.set(key, { family, retention });
    }
  };

  const addRunLimit = (limit: RunLimitInternal | undefined): void => {
    if (limit === undefined) {
      return;
    }

    const base = {
      name: limit.name,
      initial_max_open: limit._initialMaxOpen,
      place_reuse:
        limit._placeReuseDelay !== undefined
          ? {
              delay_us: declaredMicros(limit._placeReuseDelay._delay, "runLimit.placeReuseDelay"),
              counts_from: limit._placeReuseDelay._countsFrom,
            }
          : null,
      when_full: limit._whenFull,
      key_field: limit._keyField ?? null,
      scope: limit._scope,
    };

    const dto = { ...base, site: siteDto(limit._site) };
    const key = declarationKey(base);

    if (!runLimitMap.has(key)) {
      runLimitMap.set(key, dto);
    }
  };

  /** Lists the code of each declared error of a definition, one time for the app. Two different errors of one definition
   * with one code are two entries: a reader cannot tell them apart, so the check refuses the code
   * (`ERROR_CODE_REPEATED`). An error whose data has the member that holds its code is a problem of the first definition
   * that lists it (`ERROR_DATA_MEMBER_RESERVED`). */
  const addErrorCodes = (subject: CheckSubject, errors: readonly AnyErrorDefinition[]): void => {
    const errorOfCode = new Map<string, AnyErrorDefinition>();

    for (const error of errors) {
      const known = errorOfCode.get(error.code);

      if (known === undefined) {
        errorOfCode.set(error.code, error);
      } else if (known !== error) {
        repeatedErrorCodes.push({ code: error.code, site: errorSiteOf(error) });
      }

      if (!errorCodes.has(error.code)) {
        errorCodes.set(error.code, errorSiteOf(error));
      }

      if (!errorsWithReadData.has(error)) {
        errorsWithReadData.add(error);

        const data = errorDataSchemaOf(error);

        if (data !== undefined && declaresCodeMember(asSchemaInternal(data))) {
          hostProblemsDto.push({ code: "ERROR_DATA_MEMBER_RESERVED", subject, detail: codeMemberDetail(error.code), site: errorSiteOf(error) });
        }
      }
    }
  };

  const checkLimitKey = (
    subject: CheckSubject,
    limit: RunLimitInternal | undefined,
    input: Schema<unknown>,
    site: SourceSite | undefined,
  ): void => {
    if (limit?._keyField === undefined) {
      return;
    }

    const detail = wrongKeyFieldDetail(asSchemaInternal(input), limit._keyField);

    if (detail !== undefined) {
      hostProblemsDto.push(...toHostProblemDtos([{ code: "RUN_LIMIT_KEY_OF_ANOTHER_INPUT", subject, detail, site }]));
    }
  };

  const addQueue = (queue: QueueInternal): void => {
    const base = { name: queue.name, priority: queue._priority, cap: serializeCap(queue._cap) };
    const dto = { ...base, site: siteDto(queue._site) };
    const key = declarationKey(base);

    if (!queueMap.has(key)) {
      queueMap.set(key, dto);
    }
  };

  const scansWorkflows = options?.parseProgram !== undefined && defs._workflows.length > 0;

  const candidates = targetCandidates(
    { tasks: defs._tasks.map((t) => t._definition), workflows: defs._workflows.map((w) => w._definition) },
    scansWorkflows ? options?.readSource : undefined,
  );

  for (const impl of defs._tasks) {
    processTaskImpl(impl);
  }

  for (const impl of defs._workflows) {
    processWorkflowImpl(impl);
  }

  hostProblemsDto.push(...toHostProblemDtos(childNestingProblems(defs._workflows)));

  for (const sched of codeSchedulesOf(defs)) {
    processSchedule(sched);
  }

  /** Whether the code manifest names the definition of `body`. A process that runs no body names each definition, so the
   * check asks for no body; a process that runs bodies names only those that have one, and the check refuses the others
   * (`IMPLEMENTATION_NOT_LISTED`). */
  function listedAsCode(body: object | undefined): boolean {
    return body !== undefined || options?.bodies === "NOT_RUN_BY_THIS_PROCESS";
  }

  function processTaskImpl(impl: TaskImplementationInternal): void {
    if (impl._kind === "TASK") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

      collectDeclaredRecordUnions(`task ${def.name}`, definitionTypes(def._signature, def._published), recordUnionsDto);

      if (listedAsCode(impl._body)) {
        registeredTaskNames.push(def.name);
      }

      if (def._execution._mode === "SHARED_THREAD" && listedAsCode(impl._body)) {
        registeredBlockingTaskNames.push(def.name);
      }

      addQueue(def._execution._queue);
      addRetention("TASK", def._retention ?? defs._defaultRetention);
      addRunLimit(def._runLimit);

      const errorDefs = def._signature.errors ?? [];
      const declaredErrors = errorDefs.map((e) => e.code);
      const declaredErrorSites = errorDefs.map(errorSiteOf);

      addErrorCodes({ kind: "TASK", name: def.name }, errorDefs);
      checkLimitKey({ kind: "TASK", name: def.name }, def._runLimit, def._signature.input, def._site);

      const cancelGraceMicros = def._execution._graceIsSet ? cancelGraceOf(def._execution) : null;

      const onStopRequest =
        def._execution._onStopRequestIsSet && def._execution._onStopRequest !== undefined
          ? def._execution._onStopRequest
          : "NOT_SET";

      tasksDto.push({
        name: def.name,
        placement: {
          kind: "QUEUED",
          queue_name: def._execution._queueIsSet ? def._execution._queue.name : null,
          execution_mode: def._execution._mode,
          run_limit: serializeRunLimitBinding(def._runLimit),
          cancel_grace_micros: cancelGraceMicros,
          on_stop_request: onStopRequest,
          output_limit: serializeOutputLimit(def._outputLimit),
          retention: def._retention !== undefined ? serializeRetention(def._retention) : null,
        },
        timeout_micros: declaredMicros(def._timeout, "timeout"),
        retry: serializeDeclaredRetry(def._retry, def._retryIsSet === true),
        declared_error_codes: declaredErrors,
        declared_error_code_sites: declaredErrorSites,
        published_value_names: def._published.map((p) => p.name),
        published_value_sites: def._published.map((p) => siteOfObject(p)),
        site: siteDto(def._site),
      });

      if (
        options?.parseProgram !== undefined && impl._body !== undefined &&
        def._execution._mode === "ISOLATED" && onStopRequest === "LEAVE_TO_BODY"
      ) {
        const scan = scanBody({ source: impl._body.toString(), bodyKind: "TASK_BODY" }, options.parseProgram);

        hostProblemsDto.push(...toHostProblemDtos(unreadStopRequestProblems(scan, { kind: "TASK", name: def.name }, def._site)));
      }

      valueTypeOwners.push(
        { kind: "TASK_OUTCOME", owner_key: `task_outcome:${def.name}`, name: def.name },
        { kind: "TASK_INPUT", owner_key: `task_input:${def.name}`, name: def.name },
      );

      return;
    }

    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = impl._definition as DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;

    collectDeclaredRecordUnions(`task ${def.name}`, definitionTypes(def._signature, []), recordUnionsDto);

    if (listedAsCode(impl._body)) {
      registeredDbStepNames.push(def.name);
    }

    const errorDefs = def._signature.errors ?? [];
    const declaredErrors = errorDefs.map((e) => e.code);

    addErrorCodes({ kind: "TASK", name: def.name }, errorDefs);

    tasksDto.push({
      name: def.name,
      placement: { kind: "DATABASE_STEP" },
      timeout_micros: declaredMicros(def._timeout, "timeout"),
      retry: serializeDeclaredRetry(def._retry, def._retryIsSet === true),
      declared_error_codes: declaredErrors,
      declared_error_code_sites: errorDefs.map(errorSiteOf),
      published_value_names: [],
      published_value_sites: [],
      site: siteDto(def._site),
    });
  }

  function dedupeTargets(targets: readonly WaitTargetDto[]): WaitTargetDto[] {
    const seen = new Set<string>();
    const out: WaitTargetDto[] = [];

    for (const target of targets) {
      const key = `${target.kind}:${target.name}`;

      if (!seen.has(key)) {
        seen.add(key);
        out.push(target);
      }
    }

    return out;
  }

  /** The count of check inputs of a graph version. The core bounds it (1 to 100) because `check` runs the builder once
   * for each input, and nothing else reads it. A process that runs no body can list a graph definition with no builder:
   * no builder runs there, so the count is the smallest that the rule takes. */
  function checkInputCountOf(impl: WorkflowImplementationInternal): number {
    if (impl._graphBody !== undefined) {
      return impl._graphBody.checkInputs.length;
    }

    return options?.bodies === "NOT_RUN_BY_THIS_PROCESS" ? 1 : 0;
  }

  function processWorkflowImpl(impl: WorkflowImplementationInternal): void {
    const def = impl._definition;

    addQueue(def._execution._queue);
    addRetention("WORKFLOW", def._retention ?? defs._defaultRetention);
    addRunLimit(def._runLimit);
    checkLimitKey({ kind: "WORKFLOW_VERSION", name: def.name, version: def.version }, def._runLimit, def._signature.input, def._site);

    let wfAgg = workflowsMap.get(def.name);

    if (wfAgg === undefined) {
      wfAgg = {
        name: def.name,
        form: impl._kind,
        site: siteDto(def._site),
        signals: new Map(),
        published: [],
      };
      workflowsMap.set(def.name, wfAgg);
    }

    for (const sig of def._signals) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const s = sig as unknown as SignalDefinitionInternal<string, unknown, unknown>;
      const key = declarationKey({ name: s.name, buffer_limit: s._bufferLimit, match_key_rule: s.matchKey });

      if (!wfAgg.signals.has(key)) {
        wfAgg.signals.set(key, {
          name: s.name,
          buffer_limit: s._bufferLimit,
          match_key_rule: s.matchKey,
          site: siteDto(s._site),
        });
      }
    }

    mergePublishedNames(
      wfAgg.published,
      def._published.map((pub) => ({
        name: pub.name,
        site: siteOfObject(pub),
      })),
    );

    if (impl._kind === "DURABLE_FUNCTION") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const durDef = def as DurableFunctionDefinitionInternal<unknown, unknown, unknown>;
      const workflowSubject = `workflow ${durDef.name} version ${durDef.version}`;

      collectDeclaredRecordUnions(
        workflowSubject,
        [...definitionTypes(durDef._signature, durDef._published), ...signalTypes(durDef._signals)],
        recordUnionsDto,
      );

      addErrorCodes({ kind: "WORKFLOW_VERSION", name: durDef.name, version: durDef.version }, durDef._signature.errors ?? []);

      if (listedAsCode(impl._durableBody)) {
        registeredDurableKeys.push(`${durDef.name}@${durDef.version}`);
        durableManifestEntries.push({
          name: durDef.name,
          version: durDef.version,
        });
      }

      const bodySource = impl._durableBody !== undefined ? impl._durableBody.toString() : "";

      const bodyScan =
        options?.parseProgram !== undefined && impl._durableBody !== undefined
          ? scanBody({ source: bodySource, bodyKind: "DURABLE_BODY" }, options.parseProgram)
          : undefined;

      if (bodyScan !== undefined) {
        hostProblemsDto.push(
          ...toHostProblemDtos(
            problemsOfScan(bodyScan, { kind: "WORKFLOW_VERSION", name: durDef.name, version: durDef.version }, impl._site),
          ),
        );
      }

      if (bodyScan?.kind === "SCANNED") {
        const problems = undeclaredPatches(bodyScan.facts.askedPatches, durDef._patches.map((patch) => patch.name));
        const subject = { kind: "WORKFLOW_VERSION", name: durDef.name, version: durDef.version } as const;

        hostProblemsDto.push(...toHostProblemDtos(problems.map((detail) => ({ code: "PATCH_NOT_DECLARED", subject, detail, site: impl._site }))));
        hostProblemsDto.push(
          ...toHostProblemDtos(
            bodyScan.facts.namedWaitFaults.map(({ code, position }) => ({
              code,
              subject,
              detail: `${NAMED_WAIT_FAULT_TEXT[code]}, at ${positionInBody(position)}`,
              site: impl._site,
            })),
          ),
        );
      }

      const explicitWaits = durDef._otherTargets.map((target) => serializeWaitTarget(target));

      const sites: SeenCallSites =
        bodyScan?.kind === "SCANNED"
          ? {
              kind: "SCANNED",
              calls: [...bodyScan.facts.stepCalls, ...bodyScan.facts.inlineStepCalls],
              contextUse: bodyScan.facts.contextUse,
            }
          : { kind: "NOT_SCANNED" };

      const stepDefs = durableStepTargets({
        declared: explicitWaits,
        sites,
        candidates,
        self: durDef.name,
      });

      // With no `otherTargets`, the core refuses a call in the scan whose target is not a step definition of the version
      // (`STEP_CALL_NOT_IN_DEFINITIONS`), so a name that no listed definition has goes to the core as a call.
      const declaresOtherTargets = explicitWaits.length > 0;
      const unresolved = bodyScan !== undefined ? unresolvedCalls(sites, candidates) : [];

      const isStepDefinition = (target: WaitTargetDto): boolean =>
        stepDefs.some((listed) => listed.kind === target.kind && listed.name === target.name);

      const unlistedCalls = dedupe(
        unresolved.flatMap((entry) =>
          entry.kind === "NOT_LISTED" && !declaresOtherTargets && !isStepDefinition(entry.target) ? [entry.target] : [],
        ),
      );

      const subjectOfTargets = { kind: "WORKFLOW_VERSION", name: durDef.name, version: durDef.version } as const;

      const unnamed = unresolved.filter((entry) => entry.kind === "NOT_NAMED" || declaresOtherTargets || isStepDefinition(entry.target));

      const hidden =
        bodyScan === undefined
          ? []
          : hiddenCallProblems({
              sites,
              word: "body",
              declaresOtherTargets,
              subject: subjectOfTargets,
              site: impl._site,
            });

      hostProblemsDto.push(
        ...toHostProblemDtos([
          ...hidden,
          ...unnamed.map((entry) => ({
            code: entry.kind === "NOT_LISTED" && declaresOtherTargets ? ("WAIT_TARGET_NOT_NAMED" as const) : ("WAIT_TARGETS_NOT_DECLARED" as const),
            subject: subjectOfTargets,
            detail: entry.reason,
            site: impl._site,
          })),
        ]),
      );

      const bodySourceFile = impl._site === undefined ? undefined : options?.readSource?.(impl._site.file);

      if (bodyScan?.kind === "SCANNED") {
        const problems = undeclaredObservedRuns({
          calls: bodyScan.facts.observingCalls,
          declared: explicitWaits,
          candidates,
          definitionInFile:
            impl._site !== undefined && bodySourceFile !== undefined
              ? definitionsInFile({ source: bodySourceFile, site: impl._site })
              : () => undefined,
        });

        const subject = { kind: "WORKFLOW_VERSION", name: durDef.name, version: durDef.version } as const;

        hostProblemsDto.push(
          ...toHostProblemDtos(problems.map((detail) => ({ code: "WAIT_TARGETS_NOT_DECLARED", subject, detail, site: impl._site }))),
        );
      }

      workflowVersionsDto.push({
        workflow_name: durDef.name,
        version: durDef.version,
        wake_up_queue: durDef._execution._queueIsSet ? durDef._execution._queue.name : null,
        wake_up_priority: durDef._execution._queueIsSet ? durDef._execution._queue._priority : null,
        execution_mode: durDef._execution._mode,
        run_limit: serializeRunLimitBinding(durDef._runLimit),
        retention: durDef._retention !== undefined ? serializeRetention(durDef._retention) : null,
        run_deadline_us: durDef._deadline._length !== null ? declaredMicros(durDef._deadline._length, "deadline") : null,
        body: {
          kind: "DURABLE_FUNCTION",
          max_steps_per_segment: durDef._maxStepsPerSegment,
          observed_definitions: explicitWaits,
          sent_definitions: [],
        },
        run_hooks: durDef._endHooks.map(serializeHookTarget),
        step_definitions: stepDefs,
        signals: durDef._signals.map((s) => s.name),
        site: siteDto(durDef._site),
      });

      const stepCalls = [...namedStepTargets(sites, candidates), ...unlistedCalls];
      const inlineTasks = inlineStepTasks(sites, candidates);

      // The core refuses a sent call that `sent_definitions` does not have (`SENT_RUN_NOT_IN_DEFINITIONS`). Only a send that
      // the source file proves to be of a definition that is not listed goes to it.
      const unlistedSends =
        bodyScan?.kind === "SCANNED" && impl._site !== undefined && bodySourceFile !== undefined
          ? provenUnlistedSends({
              calls: bodyScan.facts.sendCalls,
              source: bodySourceFile,
              site: impl._site,
              isListed: ({ kind, name }) =>
                (kind === "TASK" ? candidates.tasks : candidates.workflows).some((listed) => listed.name === name),
            })
          : [];


      bodyScansDto.push({
        workflow_name: durDef.name,
        version: durDef.version,
        body_kind: "ASYNC",
        step_calls: stepCalls,
        observed_calls: [],
        sent_calls: unlistedSends,
        inline_step_tasks: inlineTasks,
        step_call_sites: stepCalls.map(() => siteDto(impl._site)),
        inline_step_sites: inlineTasks.map(() => siteDto(impl._site)),
      });

      for (const target of stepDefs) {
        if (target.kind === "TASK") {
          valueTypeOwners.push({
            kind: "DURABLE_STEP_OUTCOME",
            owner_key: `durable_step_outcome:${JSON.stringify([durDef.name, durDef.version, target.name])}`,
            name: durDef.name,
            version: durDef.version,
            step: target.name,
          });
        }
      }
    } else {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const graphDef = def as GraphDefinitionInternal<unknown, unknown>;
      const workflowSubject = `workflow ${graphDef.name} version ${graphDef.version}`;

      collectDeclaredRecordUnions(
        workflowSubject,
        [...definitionTypes(graphDef._signature, graphDef._published), ...signalTypes(graphDef._signals)],
        recordUnionsDto,
      );

      if (listedAsCode(impl._graphBody)) {
        registeredGraphKeys.push(`${graphDef.name}@${graphDef.version}`);
        graphManifestEntries.push({
          name: graphDef.name,
          version: graphDef.version,
        });
      }

      const graphStepTargets = graphDef._otherTargets.map((target) => serializeWaitTarget(target));
      let hasUnlistedNode = false;

      if (impl._graphBody !== undefined) {
        for (const [checkInputIndex, checkInput] of impl._graphBody.checkInputs.entries()) {
          const checkInputSubject = {
            kind: "CHECK_INPUT",
            name: graphDef.name,
            version: graphDef.version,
            index: checkInputIndex,
          } as const;

          const inputText = checkInputText(graphDef._signature.input, checkInput);

          if (!inputText.ok) {
            hostProblemsDto.push(
              ...toHostProblemDtos([
                {
                  code: "GRAPH_CHECK_INPUT_DOES_NOT_ENCODE",
                  subject: checkInputSubject,
                  detail: inputText.error.message,
                  site: impl._site,
                },
              ]),
            );
            continue;
          }

          try {
            const { blueprintJson, nodeSites } = buildGraphForCheck(impl._graphBody, checkInput);

            try {
              // SAFETY: runtime check and wire contract guarantee this narrowed type.
              const parsedBp = JSON.parse(blueprintJson) as {
                readonly nodes?: readonly {
                  readonly body?: {
                    readonly TASK?: { readonly task_name?: string };
                    readonly CHILD_WORKFLOW?: { readonly workflow_name?: string };
                  };
                }[];
              };

              for (const node of parsedBp.nodes ?? []) {
                // A node whose target is not listed is no step target: the core refuses it at the place of the node
                // (`NODE_DEFINITION_NOT_IN_DEFINITIONS`).
                const taskName = node.body?.TASK?.task_name;

                if (taskName !== undefined) {
                  if (candidates.tasks.some((listed) => listed.name === taskName)) {
                    graphStepTargets.push({ kind: "TASK", name: taskName });
                  } else {
                    hasUnlistedNode = true;
                  }
                }

                const workflowName = node.body?.CHILD_WORKFLOW?.workflow_name;

                if (workflowName !== undefined) {
                  if (candidates.workflows.some((listed) => listed.name === workflowName)) {
                    graphStepTargets.push({ kind: "WORKFLOW", name: workflowName });
                  } else {
                    hasUnlistedNode = true;
                  }
                }
              }
            } catch {
              // Malformed blueprint JSON will be caught by core check.
            }

            if (hasLoneSurrogateEscape(blueprintJson)) {
              hostProblemsDto.push({
                code: "TEXT_NOT_UTF8",
                subject: checkInputSubject,
                detail: "a blueprint node id holds a lone surrogate that UTF-8 cannot encode",
                site: siteDto(impl._site),
              });
            } else {
              blueprintsDto.push({
                workflow_name: graphDef.name,
                version: graphDef.version,
                check_input_utf8: plainStoredText(inputText.value),
                blueprint_json: blueprintJson,
                node_sites: Object.fromEntries([...nodeSites].map(([stepSeq, site]) => [String(stepSeq), siteDto(site)])),
              });
            }
          } catch (err) {
            hostProblemsDto.push(
              ...toHostProblemDtos([
                {
                  code: err instanceof GraphBuildMistake ? err.code : "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT",
                  subject: checkInputSubject,
                  detail: readThrown(err).message,
                  site: raiseSite(err) ?? impl._site,
                },
              ]),
            );
          }
        }
      }

      if (options?.parseProgram !== undefined && impl._graphBody !== undefined) {
        const scan = scanBody({ source: impl._graphBody.build.toString(), bodyKind: "GRAPH_BUILDER" }, options.parseProgram);
        const subject = { kind: "WORKFLOW_VERSION", name: graphDef.name, version: graphDef.version } as const;

        const sites: SeenCallSites =
          scan.kind === "SCANNED"
            ? { kind: "SCANNED", calls: scan.facts.nodeCalls, contextUse: scan.facts.contextUse }
            : { kind: "NOT_SCANNED" };

        graphStepTargets.push(...namedStepTargets(sites, candidates));
        hostProblemsDto.push(
          ...toHostProblemDtos([
            ...problemsOfScan(scan, subject, impl._site),
            ...builderTargetProblems({
              sites,
              candidates,
              declaresOtherTargets: graphDef._otherTargets.length > 0,
              hasUnlistedNode,
              subject,
              site: impl._site,
            }),
          ]),
        );
      }

      workflowVersionsDto.push({
        workflow_name: graphDef.name,
        version: graphDef.version,
        wake_up_queue: graphDef._execution._queueIsSet ? graphDef._execution._queue.name : null,
        wake_up_priority: graphDef._execution._queueIsSet ? graphDef._execution._queue._priority : null,
        execution_mode: graphDef._execution._mode,
        run_limit: serializeRunLimitBinding(graphDef._runLimit),
        retention: graphDef._retention !== undefined ? serializeRetention(graphDef._retention) : null,
        run_deadline_us: graphDef._deadline._length !== null ? declaredMicros(graphDef._deadline._length, "deadline") : null,
        body: { kind: "GRAPH", check_input_count: checkInputCountOf(impl) },
        run_hooks: graphDef._endHooks.map(serializeHookTarget),
        step_definitions: dedupeTargets(graphStepTargets),
        signals: graphDef._signals.map((s) => s.name),
        site: siteDto(graphDef._site),
      });
    }

    valueTypeOwners.push(
      {
        kind: "WORKFLOW_OUTCOME",
        owner_key: `workflow_outcome:${def.name}@${def.version}`,
        name: def.name,
        version: def.version,
      },
      {
        kind: "WORKFLOW_INPUT",
        owner_key: `workflow_input:${def.name}@${def.version}`,
        name: def.name,
        version: def.version,
      },
    );
  }

  function processSchedule(sched: ScheduleInternal): void {
    const target = sched._target;
    const encodedInput = encodeSchemaBytes(target._signature.input, sched._input);

    if (!encodedInput.ok) {
      // The schedule is not compiled: `create` and `check` refuse on this problem, and no input is made up.
      hostProblemsDto.push(
        ...toHostProblemDtos([
          {
            code: "SCHEDULE_INPUT_DOES_NOT_FIT",
            subject: { kind: "SCHEDULE", name: sched.name },
            detail: `schedule input does not fit target ${JSON.stringify(target.name)}: ${encodedInput.error.message}`,
            site: sched._site,
          },
        ]),
      );

      return;
    }

    const inputUtf8 = UTF8_DECODER.decode(encodedInput.value);
    const retention = sched._retention ?? target._retention ?? defs._defaultRetention;

    addRetention(target.kind === "TASK" ? "TASK" : "WORKFLOW", retention);

    const targetDto =
      target.kind === "TASK"
        ? {
            kind: "TASK",
            task_name: target.name,
            priority: sched._priority ?? null,
            deadline_after_us:
              sched._startWithin !== undefined ? declaredMicros(sched._startWithin, "startWithin") : null,
            retention: serializeRetention(retention),
          }
        : {
            kind: "WORKFLOW",
            workflow_name: target.name,
            version: target.version,
            retention: serializeRetention(retention),
          };

    codeSchedulesDto.push({
      name: sched.name,
      target: targetDto,
      pattern_json: schedulePatternText(sched._pattern),
      time_zone: sched._timeZone,
      catch_up: sched._catchUp,
      input_utf8: inputUtf8,
      site: siteDto(sched._site),
    });
  }

  const workflowEntries = [...workflowsMap.values()];

  const workflowsDto = workflowEntries.map((wf) => ({
    name: wf.name,
    form: wf.form,
    signals: [...wf.signals.values()].map((signal) => ({
      name: signal.name,
      buffer_limit: signal.buffer_limit,
      match_key_rule: signal.match_key_rule,
    })),
    published_value_names: wf.published.map((entry) => entry.name),
  }));

  const workflowSites = workflowEntries.map((wf) => wf.site);
  const workflowSignalSites = workflowEntries.map((wf) => [...wf.signals.values()].map((signal) => signal.site));
  const workflowPublishedSites = workflowEntries.map((wf) => wf.published.map((entry) => entry.site));

  const queuesDto = [...queueMap.values()];

  const bundleDto = {
    definitions: {
      queues: queuesDto,
      retention_classes: [...retentionMap.values()],
      default_retention: defs._defaultRetentionIsSet ? serializeRetention(defs._defaultRetention) : null,
      error_codes: [...errorCodes.keys(), ...repeatedErrorCodes.map((error) => error.code)],
      error_code_sites: [...errorCodes.values(), ...repeatedErrorCodes.map((error) => error.site)],
      run_limits: [...runLimitMap.values()],
      tasks: tasksDto,
      workflows: workflowsDto,
      workflow_sites: workflowSites,
      workflow_signal_sites: workflowSignalSites,
      workflow_published_value_sites: workflowPublishedSites,
      workflow_versions: workflowVersionsDto,
      schedule_set:
        defs._scheduleSet === undefined
          ? null
          : { name: defs._scheduleSet.name, schedules: codeSchedulesDto, site: siteDto(defs._scheduleSet._site) },
      cluster_settings: serializeClusterSettings(defs._cluster),
      site: siteDto(defs._site),
    },
    body_scans: bodyScansDto,
    record_unions: recordUnionsDto,
    blueprints: blueprintsDto,
    host_problems: hostProblemsDto,
  };

  const codeManifestDto = {
    tasks: registeredTaskNames,
    blocking_tasks: registeredBlockingTaskNames,
    database_steps: registeredDbStepNames,
    durable_workflows: durableManifestEntries,
    graph_workflows: graphManifestEntries,
    value_types: valueTypeOwners,
    child_start_hooks: [],
    has_value_codec: options?.valueCodec !== undefined,
  };

  return {
    bundleJson: JSON.stringify(bundleDto, notFiniteAsText),
    codeManifestJson: JSON.stringify(codeManifestDto, notFiniteAsText),
    registeredTaskNames,
    registeredBlockingTaskNames,
    registeredDbStepNames,
    registeredDurableKeys,
    registeredGraphKeys,
  };
}

/** Whether `value` was built by `IdleClose`. Pure. */
function isBuiltIdleClose(value: IdleClose): value is IdleCloseInternal {
  return "_close" in value;
}

/** The wire form of `Database.closeIdleAfter`; absent: the default wait. Defect: a value that `IdleClose` did not
 * build. */
function serializeIdleClose(value: IdleClose | undefined): Record<string, unknown> {
  if (value === undefined) {
    return { kind: "AFTER", wait_us: CLIENT_DEFAULTS.database.closeIdleAfterSeconds * MICROS_PER_SECOND };
  }

  if (!isBuiltIdleClose(value)) {
    throw new PerennialDefect("IdleClose", "database.closeIdleAfter: expected IdleClose.NEVER or IdleClose.after(duration)");
  }

  const close = value._close;

  switch (close.kind) {
    case "NEVER":
      return { kind: "NEVER" };
    case "AFTER":
      return { kind: "AFTER", wait_us: durationToMicros(close.wait, "database.closeIdleAfter") };
  }
}

/** Serialize `Database` settings into `DatabaseDto` JSON. */
export function serializeDatabaseConfig(database: Database): Record<string, unknown> {
  return {
    url: database.url,
    pooler_session_url: database.poolerSessionUrl ?? null,
    pool_size: database.poolSize ?? CLIENT_DEFAULTS.database.poolSize,
    acquire_timeout_us: durationOrDefaultUs(database.acquireTimeout, CLIENT_DEFAULTS.database.acquireTimeoutSeconds, "database.acquireTimeout",
    ),
    recycle_after_us: durationOrDefaultUs(database.recycleAfter, CLIENT_DEFAULTS.database.recycleAfterSeconds, "database.recycleAfter",
    ),
    close_idle_after: serializeIdleClose(database.closeIdleAfter),
    tcp_user_timeout_us: durationOrDefaultUs(database.tcpUserTimeout, CLIENT_DEFAULTS.database.tcpUserTimeoutSeconds, "database.tcpUserTimeout",
    ),
    log_statements: database.logStatements ?? false,
  };
}

/** The graph version that an implementation is, or `undefined` for a durable function. */
function graphOf(impl: WorkflowImplementationInternal): GraphDefinitionInternal<unknown, unknown> | undefined {
  // SAFETY: `_graphBody` is set only by the implementation of a graph; its definition is the graph definition.
  return impl._graphBody === undefined ? undefined : (impl._definition as GraphDefinitionInternal<unknown, unknown>);
}

/** The child graphs that the builder of `run` starts with no wait and no bound input. Effects: runs the builder. */
function childStartsOfRun(run: NestedGraphRun, impls: readonly WorkflowImplementationInternal[]): ChildStarts {
  const impl = impls.find((candidate) => candidate._definition.name === run.workflowName && candidate._definition.version === run.version);
  const graph = impl === undefined ? undefined : graphOf(impl);

  if (impl === undefined || graph === undefined || impl._graphBody === undefined) {
    return "NOT_FOLLOWED";
  }

  const parsedInput = parseJsonText(run.inputJson);
  const revivedInput = parsedInput.ok ? fromWireJsonValue(graph._signature.input, parsedInput.value) : parsedInput;

  return revivedInput.ok ? childStartsOnInput(impl._graphBody, revivedInput.value) : "NOT_FOLLOWED";
}

/** The child graphs that the builder of `body` starts for `input` with no wait and no bound input. Effects: runs the
 * builder. */
function childStartsOnInput(body: GraphBody<unknown, unknown>, input: unknown): ChildStarts {
  try {
    const blueprint = buildGraphBlueprintJson(body, input, { kind: "SENT_BY_CALLER" }, { kind: "SENT_BY_CALLER" });

    // SAFETY: the blueprint is the JSON text that `buildGraphBlueprintJson` wrote.
    const parsed = JSON.parse(blueprint) as {
      readonly nodes: readonly {
        readonly waits_for: unknown;
        readonly body: {
          readonly CHILD_WORKFLOW?: {
            readonly workflow_name: string;
            readonly version: number;
            readonly static_input_json: string | null;
            readonly input_bindings: readonly unknown[];
          };
        };
      }[];
    };

    const starts: NestedGraphRun[] = [];

    for (const node of parsed.nodes) {
      const child = node.body.CHILD_WORKFLOW;

      if (child !== undefined && node.waits_for === null && child.input_bindings.length === 0 && child.static_input_json !== null) {
        starts.push({ workflowName: child.workflow_name, version: child.version, inputJson: child.static_input_json });
      }
    }

    return starts;
  } catch {
    // The builder run of the check input reports its own failure.
    return "NOT_FOLLOWED";
  }
}

/** `CHILD_NESTING_CANNOT_END` for each check input of each graph whose child starts never reach an end. */
function childNestingProblems(impls: readonly WorkflowImplementationInternal[]): readonly BodyCheckProblem[] {
  const problems: BodyCheckProblem[] = [];

  for (const impl of impls) {
    const graph = graphOf(impl);
    const body = impl._graphBody;

    if (graph === undefined || body === undefined) {
      continue;
    }

    for (const [index, checkInput] of body.checkInputs.entries()) {
      const inputText = checkInputText(graph._signature.input, checkInput);

      if (!inputText.ok) {
        continue; // `check` reports a check input that does not encode as GRAPH_CHECK_INPUT_DOES_NOT_ENCODE
      }

      const root: NestedGraphRun = { workflowName: graph.name, version: graph.version, inputJson: inputText.value };

      // The root runs on the check input as the app gave it: the text of an end hook input does not read back.
      const walked = walkChildNesting(root, (run) =>
        run === root ? childStartsOnInput(body, checkInput) : childStartsOfRun(run, impls),
      );

      if (walked.kind === "CANNOT_END") {
        problems.push({
          code: "CHILD_NESTING_CANNOT_END",
          subject: { kind: "CHECK_INPUT", name: graph.name, version: graph.version, index },
          detail: `unbounded child graph nesting at ${walked.at.workflowName} version ${walked.at.version}`,
          site: impl._site,
        });
      }
    }
  }

  return problems;
}
