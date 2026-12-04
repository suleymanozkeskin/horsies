// The workflow start: `app.start` and `app.resendStart`.
//
// A start: the workflow is listed; the workflow id is a UUID (a new one when left out); the params encode with a
// read-back, and the build gets the value that a child build gets from the stored text; the build runs once and passes
// the spec checks; the core prepares the spec data (the conversion and the parse, no I/O); the start observer wraps the
// core's write of that text and reads its outcome. Every refusal before the write writes nothing and opens no span, as
// in the Rust client. The same id with the same command returns the existing run.

import type { CoreCause, NoCause } from "../_catalog/error_detail.ts";
import { refusalText } from "../codec/refusal.ts";
import { isUuidText } from "../codec/values.ts";
import type { WorkflowId } from "../contract/ids.ts";
import { thrownFacts } from "../native/call/thrown-facts.ts";
import type { TraceArgument } from "../native/values/records.ts";
import { preconditionFailed, ruleRefused } from "../send/errors.ts";
import { epochMicrosTowardPast } from "../send/options.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import { runBuild } from "./builder.ts";
import { type CheckedBuild, checkBuild } from "./checks.ts";
import type { SeatRelayFullOutcome } from "../seats/relay-full.ts";
import type { SpecRefusal, StartCall, WorkflowCore } from "./core.ts";
import { builderRecord } from "./define.ts";
import { type WorkflowHandle, workflowHandleOf } from "./handle.ts";
import type { NodeTarget } from "./node-checks.ts";
import type { BuildReturn } from "./node.ts";
import { buildParams, type WorkflowRegistry } from "./registry.ts";
import type { WorkflowStartCoreError } from "../_catalog/workflow_start_errors.ts";
import {
  keptRetry,
  type RetryableStartError,
  type StartRetry,
  startErrorOfRaw,
  startValidationFailed,
  type WorkflowStartError,
  withRetry,
} from "./start-error.ts";

/** The options of a start. */
export interface StartOptions {
  /** The id of the run. Left out: a new UUID. The same id with the same parameters returns the existing run. */
  readonly workflowId?: WorkflowId;
}

/** The facts of a start that an observer may record. */
export type StartSpanFacts = { readonly workflowName: string; readonly workflowId: string };

/** What the core's start of one start call gives: the handle, or the start error, which names its code. */
export type StartCallResult = Result<unknown, { readonly code: string }>;

/** Wraps each start; `run` makes the core's start with the carrier that the observer gives. */
export interface StartObserver {
  /** Run the core's start of one start call inside the observation, and give its outcome unchanged. */
  observeStart<T extends StartCallResult>(facts: StartSpanFacts, run: (trace: TraceArgument) => Promise<T>): Promise<T>;
}

const NO_CARRIER: TraceArgument = Object.freeze({ kind: "noCarrier" });

/** The observer of an app with no tracing: no span, no carrier. */
export const NO_OP_START_OBSERVER: StartObserver = Object.freeze({
  observeStart: async <T extends StartCallResult>(_facts: StartSpanFacts, run: (trace: TraceArgument) => Promise<T>): Promise<T> =>
    run(NO_CARRIER),
});

/** What a start reads from its app. */
export type StartContext = {
  readonly core: WorkflowCore;
  readonly registry: WorkflowRegistry;
  readonly observer: StartObserver;
  /** The sent instant of a new start. */
  readonly now: () => Temporal.Instant;
  /** A new workflow id: a UUID text. */
  readonly newWorkflowId: () => string;
};

type StartOutcome<R extends BuildReturn> = Result<WorkflowHandle<R>, WorkflowStartError<R>>;

/** Start `workflow` with `params`. Effects: the build, the core's prepare, and one start through the core. */
export async function startWorkflow<R extends BuildReturn>(
  context: StartContext,
  workflow: object,
  params: object,
  options: StartOptions,
): Promise<StartOutcome<R>> {
  const record = builderRecord(workflow);
  const workflowId = options.workflowId ?? context.newWorkflowId();

  const refuse = (message: string, cause: CoreCause | NoCause): StartOutcome<R> =>
    err(startValidationFailed(message, record.name, workflowId, cause));

  const listed = context.registry.byBuilder(workflow);

  if (listed.kind === "notListed") {
    const message = `the graph workflow builder ${record.name} is not in the graphWorkflowBuilders list of this app; add it to Horsies.create({ graphWorkflowBuilders })`;

    return refuse(message, preconditionFailed(message));
  }

  if (!isUuidText(workflowId)) {
    const message = "HRS-032: workflowId is a UUID in the lower-case 8-4-4-4-12 form";

    return refuse(message, ruleRefused(message));
  }

  const built = buildChecked(context.registry, workflow, params);

  if (!built.ok) {
    return refuse(built.error, ruleRefused(built.error));
  }

  const sentAtMicros = epochMicrosTowardPast(context.now());
  const facts: StartFacts = { workflow, workflowName: record.name, workflowId, sentAtMicros, targets: built.value.targets };
  const prepared = await context.core.prepare(built.value.spec);

  switch (prepared.kind) {
    case "textRefused":
    case "specRefused":
      return err(specRefused(prepared, facts));
    case "seatRelayFull":
      return err(prepared.error);
    case "prepared":
      return startPrepared<R>(context, prepared.specData, facts);
    default:
      return unreachable(prepared, "startWorkflow");
  }
}

/** The core's write of the prepared spec data `specData`, inside the start observer. */
async function startPrepared<R extends BuildReturn>(
  context: StartContext,
  specData: string,
  facts: StartFacts,
): Promise<StartOutcome<R>> {
  const { workflowId, sentAtMicros } = facts;

  return context.observer.observeStart({ workflowName: facts.workflowName, workflowId }, async (trace) =>
    startOutcome<R>(context, await context.core.start({ specData, workflowId, sentAtMicros, trace }), facts),
  );
}

/** `VALIDATION_FAILED` of a spec that the conversion to spec data or the core's parse refused. Pure. */
function specRefused(refusal: SpecRefusal, facts: StartFacts): WorkflowStartError<never> {
  const message = specRefusalText(refusal);

  return startValidationFailed(message, facts.workflowName, facts.workflowId, ruleRefused(message));
}

function specRefusalText(refusal: SpecRefusal): string {
  switch (refusal.kind) {
    case "textRefused":
      return `the spec has a string with no stored text at ${refusal.refused.path}: ${refusal.refused.detail}`;
    case "specRefused":
      return `the core refuses the spec data at ${refusal.fieldPath}: ${refusal.cause}`;
    default:
      return unreachable(refusal, "specRefusalText");
  }
}

/** The checked build of `workflow` with `params`, or the message of the first refusal. Effects: the user's build. */
function buildChecked(registry: WorkflowRegistry, workflow: object, given: object): Result<CheckedBuild, string> {
  const listed = registry.byBuilder(workflow);

  if (listed.kind === "notListed") {
    return err("the graph workflow builder is not in the graphWorkflowBuilders list of this app");
  }

  const params = buildParams(listed.params, given);

  if (!params.ok) {
    return err(`the parameters do not encode and read back: ${refusalText(params.error)}`);
  }

  const run = runBuild(listed.record.build, params.value);

  switch (run.kind) {
    case "threw": {
      const facts = thrownFacts(run.cause);

      return err(`the build threw ${facts.name}: ${facts.message}`);
    }

    case "thenable":
      return err("the build returned a thenable; a workflow build is sync");
    case "returned": {
      const checked = checkBuild(listed.record, run, registry.view);

      return checked.ok
        ? checked
        : err(
            `the build fails its checks: ${checked.error.map((found) => `${found.code} ${found.place}: ${found.detail}`).join("; ")}`,
          );
    }

    default:
      return unreachable(run, "buildChecked");
  }
}

/** The facts of one start that its outcome and a retry read. */
type StartFacts = {
  readonly workflow: object;
  readonly workflowName: string;
  readonly workflowId: string;
  readonly sentAtMicros: bigint;
  readonly targets: ReadonlyMap<string, NodeTarget>;
};

/** The handle or the start error of a start call. Pure apart from the kept retry. */
function startOutcome<R extends BuildReturn>(
  context: StartContext,
  call: StartCall | SeatRelayFullOutcome,
  facts: StartFacts,
): StartOutcome<R> {
  switch (call.kind) {
    case "specRefused":
      return err(specRefused(call, facts));
    case "seatRelayFull":
      return err(call.error);
    case "outcome":
      switch (call.outcome.kind) {
        case "started":
        case "exists":
          return ok(handleOf<R>(context, facts));
        case "failed":
          return err(startErrorWithRetry<R>(startErrorOfRaw(call.outcome.error), { ...facts, specData: call.specData }));

        default:
          return unreachable(call.outcome, "startOutcome");
      }

    default:
      return unreachable(call, "startOutcome");
  }
}

/**
 * The start error `error`; one that `resendStart` takes (`ENQUEUE_FAILED`, `RELEASE_LINE_NOT_YET_ADVANCED`) keeps
 * `retry`. Pure apart from the kept retry.
 */
function startErrorWithRetry<R extends BuildReturn>(error: WorkflowStartCoreError, retry: StartRetry): WorkflowStartError<R> {
  switch (error.kind) {
    case "enqueueFailed":
    case "releaseLineNotYetAdvanced":
      return withRetry<R, typeof error>(error, retry);
    case "validationFailed":
    case "idConflict":
    case "commandConflict":
    case "releaseLineNewer":
    case "releaseLineSuperseded":
    case "releaseLineMigrationFailed":
      return error;
    default:
      return unreachable(error, "startErrorWithRetry");
  }
}

function handleOf<R extends BuildReturn>(context: StartContext, facts: StartFacts): WorkflowHandle<R> {
  // SAFETY: `facts.workflowId` passed `isUuidText`, the rule of `WorkflowId.parse`.
  const workflowId = facts.workflowId as WorkflowId;

  return workflowHandleOf<R>({
    core: context.core,
    registry: context.registry,
    workflow: facts.workflow,
    workflowId,
    targets: facts.targets,
  });
}

/**
 * Send again the spec data of `ENQUEUE_FAILED` or `RELEASE_LINE_NOT_YET_ADVANCED`, under the same workflow id and sent
 * instant. A run that the failed attempt wrote comes back as the existing run. An error that no start of this process
 * gave is `VALIDATION_FAILED`.
 */
export async function resendStart<R extends BuildReturn>(
  context: StartContext,
  error: RetryableStartError<R>,
): Promise<StartOutcome<R>> {
  const kept = keptRetry(error);

  if (kept.kind === "missing") {
    const message =
      "resendStart takes an ENQUEUE_FAILED or RELEASE_LINE_NOT_YET_ADVANCED error that a start of this process gave";

    return err(startValidationFailed(message, error.workflowName, error.workflowId, ruleRefused(message)));
  }

  return startPrepared<R>(context, kept.retry.specData, kept.retry);
}
