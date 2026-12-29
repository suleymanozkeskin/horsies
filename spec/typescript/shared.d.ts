// The types that `perennial.d.ts` and `sets.d.ts` share and that no entry of the package exports.

import type {
  DurableRunRef, GraphRunRef, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding, LostReply,
  MaybeKeyedSignaled, MaybeSignaled, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild,
  RunAlreadyEnded, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding,
  TargetNotReadable, TaskRunRef,
} from "./perennial.js";
import type {
  RepeatKeyedSignalOutcome, RepeatSignalOutcome,
} from "./sets.js";

export type AnyDurableRunRef = DurableRunRef<unknown, unknown, unknown>;
export type AnyGraphRunRef = GraphRunRef<unknown, unknown>;
export type AnyTaskRunRef = TaskRunRef<unknown, unknown, unknown>;
export type AnyWorkflowRunRef = AnyDurableRunRef | AnyGraphRunRef;
export type AnyRunRef = AnyTaskRunRef | AnyWorkflowRunRef;
export type SignalTargetReason =
  | TargetNotReadable
  | RunAlreadyEnded
  | SignalRefusedWorkflowRunEnding
  | SignalBufferFull
  | SignalDedupKeyConflict;
export type SignalOrStartTargetReason =
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | RunLimitFull
  | SignalBufferFull
  | SignalDedupKeyConflict;

export type RerunTaskTargetReason = RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RunLimitFull | TargetNotReadable;
export type RunCommandTargetReason = TargetNotReadable | RunAlreadyEnded;
export type RerunWorkflowTargetReason = RerunTaskTargetReason | RerunSourceIsChild;

/** The lost reply of a signal: `MaybeKeyedSignaled` with a dedup key, `MaybeSignaled` with none. */
export type LostSignal<S, L extends LostReply> =
  | (LostReply<"SAME_CALL_AGAIN"> extends L ? MaybeKeyedSignaled<S, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedSignalOutcome<S>> : never)
  | (LostReply<"ONLY_AS_REPEAT"> extends L ? MaybeSignaled<S, LostReply<"ONLY_AS_REPEAT">, RepeatSignalOutcome<S>> : never);

export {};
