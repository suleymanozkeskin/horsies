// The runtime values of the public surface. First stage: a value that the engine already has is cast to its v10 type;
// each cast is replaced by a v10 implementation as its family is built (see the report).

import type * as T from "./types.ts";

export type Duration = T.Duration;

export type Instant = T.Instant;

export type TaskRunId = T.TaskRunId;

export type WorkflowRunId = T.WorkflowRunId;

export type QuarantineId = T.QuarantineId;

export type WorkerId = T.WorkerId;

export type RanOnTestRuntime = T.RanOnTestRuntime;

export type FeedPosition = T.FeedPosition;

export type ChangeToken = T.ChangeToken;

export type PageCursor = T.PageCursor;

export type TaskRunRef<I, O, E> = T.TaskRunRef<I, O, E>;

export type DurableRunRef<I, O, E> = T.DurableRunRef<I, O, E>;

export type GraphRunRef<I, O> = T.GraphRunRef<I, O>;

export type DeferredCall = T.DeferredCall;

export type Cap = T.Cap;

export type Queue = T.Queue;

export type Retention = T.Retention;

export type Retry<X extends T.AnyErrorDefinition> = T.Retry<X>;

export type Deadline = T.Deadline;

export type Once = T.Once;

export type RunLimit = T.RunLimit;

export type Patch = T.Patch;

export type EndHook<H> = T.EndHook<H>;

export type SchedulePattern = T.SchedulePattern;

export type Schedule = T.Schedule;

export type Definitions = T.Definitions;

export type RunFilter = T.RunFilter;

export type Horsies = T.Horsies;

export type TestRuntime = T.TestRuntime;

import { Duration as engine_Duration } from "../v9/units.ts";
import { Instant as engine_Instant } from "../v9/value_kinds.ts";
import { ok as engine_ok } from "../v9/results.ts";
import { err as engine_err } from "../v9/results.ts";
import { PROCESS_LOSS_CODES as engine_PROCESS_LOSS_CODES } from "../v9/results.ts";
import { TaskRunId as engine_TaskRunId } from "../v9/ids.ts";
import { WorkflowRunId as engine_WorkflowRunId } from "../v9/ids.ts";
import { QuarantineId as engine_QuarantineId } from "../v9/ids.ts";
import { WorkerId as engine_WorkerId } from "../v9/ids.ts";
import { FeedPosition as engine_FeedPosition } from "../v9/ids.ts";
import { ChangeToken as engine_ChangeToken } from "../v9/ids.ts";
import { PageCursor as engine_PageCursor } from "../v9/ids.ts";
import { TaskRunRef as engine_TaskRunRef } from "../v9/ids.ts";
import { DeferredCall as engine_DeferredCall } from "../v9/ids.ts";
import { Cap as engine_Cap } from "../v9/definitions.ts";
import { DEFAULT_QUEUE, Queue as engine_Queue } from "../v9/definitions.ts";
import { Retention as engine_Retention } from "../v9/definitions.ts";
import { SUPPORTED_EXECUTION_KINDS as engine_SUPPORTED_EXECUTION_KINDS } from "../v9/definitions.ts";
import { defineError as engine_defineError } from "../v9/definitions.ts";
import { Retry as engine_Retry } from "../v9/definitions.ts";
import { Deadline as engine_Deadline } from "../v9/definitions.ts";
import { Once as engine_Once } from "../v9/definitions.ts";
import { definePublishedValue as engine_definePublishedValue } from "../v9/definitions.ts";
import { RunLimit as engine_RunLimit } from "../v9/definitions.ts";
import { defineSignal as engine_defineSignal } from "../v9/definitions.ts";
import { EndRequest as engine_EndRequest } from "../v9/definitions.ts";
import { Patch as engine_Patch } from "../v9/definitions.ts";
import { EndHook as engine_EndHook } from "../v9/definitions.ts";
import { defineTask as engine_defineTask } from "../v9/definitions.ts";
import { defineDatabaseStepTask as engine_defineDatabaseStepTask } from "../v9/definitions.ts";
import { defineDurableFunction as engine_defineDurableFunction } from "../v9/definitions.ts";
import { defineGraph as engine_defineGraph } from "../v9/definitions.ts";
import { implement as engine_implement } from "../v9/definitions.ts";
import { SchedulePattern as engine_SchedulePattern } from "../v9/definitions.ts";
import { Schedule as engine_Schedule } from "../v9/definitions.ts";
import { Definitions as engine_Definitions } from "../v9/definitions.ts";
import { ChangeOf as engine_ChangeOf } from "../v9/context.ts";
import { AllOf as engine_AllOf } from "../v9/graph.ts";
import { AnyOf as engine_AnyOf } from "../v9/graph.ts";
import { QuorumOf as engine_QuorumOf } from "../v9/graph.ts";
import { outcomesOf as engine_outcomesOf } from "../v9/graph.ts";
import { valuesOf as engine_valuesOf } from "../v9/graph.ts";
import { check as engine_check } from "../v9/app.ts";
import { RunFilter as engine_RunFilter } from "../v9/subsurfaces.ts";
import { Horsies as engine_Horsies } from "../v9/app.ts";
import { TestRuntime as engine_TestRuntime } from "../v9/test_runtime.ts";

export { HorsiesDefect } from "../v9/results.ts";

export const Duration: T.DurationApi = engine_Duration;
export const Instant: T.InstantApi = engine_Instant;
export const ok: T.okApi = engine_ok;
export const err: T.errApi = engine_err;
export const PROCESS_LOSS_CODES: T.PROCESS_LOSS_CODESApi = engine_PROCESS_LOSS_CODES;
export const TaskRunId: T.TaskRunIdApi = engine_TaskRunId;
export const WorkflowRunId: T.WorkflowRunIdApi = engine_WorkflowRunId;
export const QuarantineId: T.QuarantineIdApi = engine_QuarantineId;
export const WorkerId: T.WorkerIdApi = engine_WorkerId;
export const FeedPosition: T.FeedPositionApi = engine_FeedPosition;
export const ChangeToken: T.ChangeTokenApi = engine_ChangeToken;
export const PageCursor: T.PageCursorApi = engine_PageCursor;
export const TaskRunRef: T.TaskRunRefApi = engine_TaskRunRef;
export const DeferredCall: T.DeferredCallApi = engine_DeferredCall;
export const Cap: T.CapApi = engine_Cap;

/** `Queue(name, options)`; `Queue.DEFAULT` is the queue of a definition that names none. */
export const Queue: T.QueueWithDefault = Object.assign(engine_Queue, { DEFAULT: DEFAULT_QUEUE });
export const Retention: T.RetentionApi = engine_Retention;
export const SUPPORTED_EXECUTION_KINDS: T.SUPPORTED_EXECUTION_KINDSApi = engine_SUPPORTED_EXECUTION_KINDS;
export const defineError: T.defineErrorApi = engine_defineError;
export const Retry: T.RetryApi = engine_Retry;
export const Deadline: T.DeadlineApi = engine_Deadline;
export const Once: T.OnceApi = engine_Once;
export const definePublishedValue: T.definePublishedValueApi = engine_definePublishedValue;
export const RunLimit: T.RunLimitApi = engine_RunLimit;
export const defineSignal: T.defineSignalApi = engine_defineSignal;
export const EndRequest: T.EndRequestApi = engine_EndRequest;
export const Patch: T.PatchApi = engine_Patch;
export const EndHook: T.EndHookApi = engine_EndHook;
export const defineTask: T.defineTaskApi = engine_defineTask;
export const defineDatabaseStepTask: T.defineDatabaseStepTaskApi = engine_defineDatabaseStepTask;
export const defineDurableFunction: T.defineDurableFunctionApi = engine_defineDurableFunction;
export const defineGraph: T.defineGraphApi = engine_defineGraph;
export const implement: T.implementApi = engine_implement;
export const SchedulePattern: T.SchedulePatternApi = engine_SchedulePattern;
export const Schedule: T.ScheduleApi = engine_Schedule;
export const Definitions: T.DefinitionsApi = engine_Definitions;
export const ChangeOf: T.ChangeOfApi = engine_ChangeOf;
export const AllOf: T.AllOfApi = engine_AllOf;
export const AnyOf: T.AnyOfApi = engine_AnyOf;
export const QuorumOf: T.QuorumOfApi = engine_QuorumOf;
export const outcomesOf: T.outcomesOfApi = engine_outcomesOf;
export const valuesOf: T.valuesOfApi = engine_valuesOf;

/** The checks of `horsies check`, from code, with no worker and no database. */
export function check(definitions: T.Definitions): ReturnType<T.checkApi> {
  return engine_check(definitions);
}

export const RunFilter: T.RunFilterApi = engine_RunFilter;
export const Horsies: T.HorsiesApi = engine_Horsies;
export const TestRuntime: T.TestRuntimeApi = engine_TestRuntime;

import { h as engine_h } from "../v9/schema.ts";
import { parseLostWrite } from "../v9/definitions.ts";
import {
  DurableRunRef as engine_DurableRunRef,
  GraphRunRef as engine_GraphRunRef,
  NOT_KNOWN as engine_NOT_KNOWN,
} from "../v9/ids.ts";
import { ignoreOutcome } from "./outcomes.ts";

export const h: T.hApi = engine_h;

export declare namespace h {
  type infer<S> = T.h.infer<S>;
}

export const DurableRunRef: T.DurableRunRefApi = engine_DurableRunRef;
export const GraphRunRef: T.GraphRunRefApi = engine_GraphRunRef;
export const NOT_KNOWN: T.NotKnown = engine_NOT_KNOWN;

/** Reads a stored lost write of any call; see `parseLostWrite` for the run ids. */
export function parseLostCall(text: string): ReturnType<T.parseLostCallApi> {
  // SAFETY: the outcome has the kind and fields of the `LostCall` member of its operation.
  return parseLostWrite(text) as unknown as ReturnType<T.parseLostCallApi>;
}

/** The one deliberate discard of an outcome. */
export function ignore(outcome: { readonly kind: string }): void {
  ignoreOutcome(outcome);
}
