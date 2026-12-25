// The types that `horsies.d.ts` and `sets.d.ts` share and that no entry of the package exports.

import type {
  DurableRunRef, GraphRunRef, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding, RunAlreadyEnded,
  RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding, TargetNotReadable,
  TaskRunRef,
} from "./horsies.js";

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

export {};
