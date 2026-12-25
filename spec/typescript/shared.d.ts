// The types that `horsies.d.ts` and `sets.d.ts` share and that no entry of the package exports.

import type {
  DurableRunRef, GraphRunRef, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding, LostReply,
  RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunAlreadyEnded, RunLimitFull,
  SignalBufferFull, SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding, TargetNotReadable, TaskRunRef,
} from "./horsies.js";
import type {
  RepeatSignalOutcome,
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

export type RunCommandTargetReason = TargetNotReadable | RunAlreadyEnded;
/** The repeat outcome of a lost signal: only a signal with no dedup key is repaired by `app.repeat`. */
export type SignalRepeat<S, L extends LostReply> = L extends LostReply<"ONLY_AS_REPEAT"> ? RepeatSignalOutcome<S> : never;
export type RerunWorkflowTargetReason = RerunTaskTargetReason | RerunSourceIsChild;
export type RerunTaskTargetReason = RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RunLimitFull | TargetNotReadable;

export {};
