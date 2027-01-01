// Perennial public API v10, TypeScript client: `perennial-engine/sets`, the exact sets of the calls. The outcomes of each call
// (`SendOutcome`), its reasons (`SendReason`), the answers of held calls (`HeldSendAnswer`) and the codes of each reason
// (`SendDeploy`). A program names one of them to type a value that it passes on. The outcomes themselves are in `perennial`.

import type {
  AlreadyFired, AlreadyRerun, AlreadySent, AlreadyStarted, ApplyRefused, AttemptLostClaim, BatchItemKeyConflict,
  BatchItemRefused, BatchItemRunLimitFull, BatchSent, BatchSentOnCommit, BatchStarted, BatchStartedOnCommit,
  BuiltInFailure, CallerTransactionFailed, CallNotCommitted, CallNotCommittedYet, CallNotYetApplied, Cancelled,
  CancelRefusedTaskRunning, ChildStepKeptRunning, CommandNotAllowedInState, CommandOnOwnRun, Committed, Completed,
  DeadlinePassed, DeployError, EndJoinNotMet, FailedOutcome, FailedOutcomeReturned, FailedOutcomeWithCause, FeedEmpty,
  FeedGap, FeedPositionAheadOfReader, FeedReaderNotRegistered, FeedWindow, Fired, FireTimeTakenByAnotherRun, Found,
  GraphNotBuiltYet, HeldBatchSend, HeldBatchStart, HeldKeyedBatchSend, HeldKeyedBatchStart, HeldKeyedRerun,
  HeldKeyedSend, HeldKeyedStart, HeldRerun, HeldSend, HeldStart, IdRangeClosed, InvalidCall, KeyConflict,
  KeyedBatchSent, KeyedBatchStarted, LiveCheckPassed, LiveCheckReport, LostReply, MaybeAcknowledged, MaybeBatchSent,
  MaybeBatchStarted, MaybeCommitted, MaybeFired, MaybeKeyedBatchSent, MaybeKeyedBatchStarted, MaybeKeyedRerun,
  MaybeKeyedSent, MaybeKeyedSignaled, MaybeKeyedStarted, MaybeReaderRegistered, MaybeReaderRemoved, MaybeRerun,
  MaybeScheduleCreated, MaybeSent, MaybeSignaled, MaybeSignaledOrStarted, MaybeStarted, NodeNotEnded, NodeSkipped,
  NotChecked, NotCommitted, NotCompleted, NotFired, NotPublishedYet, NotQuarantined, NotRead, NotRerun, NotSent,
  NotSignaled, NotSignaledOrStarted, NotStarted, NotTested, OutboxAlreadyCurrent, OutboxInstalled, OutboxNotInstalled,
  OutcomeUnknowable, Published, QuarantineNotCurrent, ReaderAlreadyAbsent, ReaderAlreadyRegistered,
  ReaderNotRegistered, ReaderNotRemoved, ReaderRegistered, ReaderRemoved, RepeatRefusedFirstCallNotCommitted,
  ReplayClean, ReplayFoundProblems, ReplayIncomplete, Replied, ReplyNotComing, Rerun, RerunHeld, RerunOnCommit,
  RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, ReturnedDeclaredError, RolledBack,
  RunDroppedByRetention, RunDroppedOutsideRetention, RunLimitFull, RunNotFound, RunNotFoundMayStillCommit,
  RunOfAnotherDefinition, ScheduleAlreadyCreated, ScheduleCreated, ScheduleNameTaken, ScheduleNotCreated,
  ScheduleOwnedByCode, ScheduleWasRemoved, SendBatchHeld, SendHeld, Sent, SentOnCommit, Signaled, SignaledOpenRun,
  SignalHeld, SignalOrStartHeld, SignalOrStartRepeat, SignalSent, StartBatchHeld, Started, StartedOnCommit,
  StartedWithSignal, StartHeld, StepNotInGraph, StepNotRecordedYet, StillOpen, TargetNotReadable,
  TaskRunIsStepOfWorkflowRun, TaskRunStateCode, TokenOfAnotherRun, TransientError, ValueErased,
  VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, WorkerAlreadyDeclaredDead, WorkerNotFound,
  WorkflowRunStateCode,
} from "./perennial.js";
import type {
  AnyRunRef, AnyTaskRunRef, AnyWorkflowRunRef, LostSignal, RerunTaskTargetReason, RerunWorkflowTargetReason,
  RunCommandTargetReason, SignalOrStartTargetReason, SignalTargetReason,
} from "./shared.js";

export type TxSendReason = TxSendTransactionFailure | TxSendFaults;
export type TxKeyedSendReason = TxKeyedSendTransactionFailure | TxKeyedSendFaults;
export type TxBatchSendReason = BatchItemRefused | TxBatchSendTransactionFailure | TxBatchSendFaults;
export type TxKeyedBatchSendReason = BatchItemRefused | TxKeyedBatchSendTransactionFailure | TxKeyedBatchSendFaults;
export type OutboxSendReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type OutboxBatchSendReason = BatchItemRefused | OutboxCallTransactionFailure | OutboxCallFaults;
/** The reasons of a held call that Perennial applied after the commit. */
export type HeldSendReason = RunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldBatchSendReason = BatchItemRunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldKeyedBatchSendReason =
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | IdRangeClosed
  | ValueErased
  | ApplyRefused<ApplyRefusedFaults>;
export type TxSendOutcome<R = AnyTaskRunRef> = SentOnCommit<R> | NotSent<TxSendReason>;
export type TxKeyedSendOutcome<R = AnyTaskRunRef> =
  | SendHeld<R, HeldKeyedSend<R>>
  | NotSent<TxKeyedSendReason>;
export type TxBatchSendOutcome<R = AnyTaskRunRef> =
  | BatchSentOnCommit<R>
  | NotSent<TxBatchSendReason>;
export type TxKeyedBatchSendOutcome<R = AnyTaskRunRef> =
  | SendBatchHeld<R, HeldKeyedBatchSend<R>>
  | NotSent<TxKeyedBatchSendReason>;
export type OutboxSendOutcome<R = AnyTaskRunRef> = SendHeld<R, HeldSend<R>> | NotSent<OutboxSendReason>;
export type OutboxKeyedSendOutcome<R = AnyTaskRunRef> = SendHeld<R, HeldKeyedSend<R>> | NotSent<OutboxSendReason>;
export type OutboxBatchSendOutcome<R = AnyTaskRunRef> =
  | SendBatchHeld<R, HeldBatchSend<R>>
  | NotSent<OutboxBatchSendReason>;
export type OutboxKeyedBatchSendOutcome<R = AnyTaskRunRef> =
  | SendBatchHeld<R, HeldKeyedBatchSend<R>>
  | NotSent<OutboxBatchSendReason>;
/** What `app.heldAnswer` gives for a held send, after the apply. */
export type HeldSendAnswer<R = AnyTaskRunRef> = Sent<R> | NotSent<HeldSendReason> | MaybeSent<R, OutcomeUnknowable, never>;
export type HeldKeyedSendAnswer<R = AnyTaskRunRef> =
  | Sent<R>
  | AlreadySent<R>
  | KeyConflict<R>
  | NotSent<HeldSendReason>
  | MaybeKeyedSent<R, OutcomeUnknowable, never>;
export type HeldBatchSendAnswer<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<HeldBatchSendReason>
  | MaybeBatchSent<R, OutcomeUnknowable, never>;
export type HeldKeyedBatchSendAnswer<R = AnyTaskRunRef> =
  | KeyedBatchSent<R>
  | NotSent<HeldKeyedBatchSendReason>
  | MaybeKeyedBatchSent<R, OutcomeUnknowable, never>;
export type TxStartReason = TxStartTransactionFailure | TxStartFaults;
export type TxKeyedStartReason = TxKeyedStartTransactionFailure | TxKeyedStartFaults;
export type TxBatchStartReason = BatchItemRefused | TxBatchStartTransactionFailure | TxBatchStartFaults;
export type OutboxStartReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type OutboxBatchStartReason = BatchItemRefused | OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldStartReason = RunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldBatchStartReason = BatchItemRunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldKeyedBatchStartReason =
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | IdRangeClosed
  | ValueErased
  | ApplyRefused<ApplyRefusedFaults>;
export type TxStartOutcome<R = AnyWorkflowRunRef> =
  | StartedOnCommit<R>
  | NotStarted<TxStartReason>;
export type TxKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | StartHeld<R, HeldKeyedStart<R>>
  | NotStarted<TxKeyedStartReason>;
export type TxBatchStartOutcome<R = AnyWorkflowRunRef> =
  | BatchStartedOnCommit<R>
  | NotStarted<TxBatchStartReason>;
export type TxKeyedBatchStartOutcome<R = AnyWorkflowRunRef> =
  | StartBatchHeld<R, HeldKeyedBatchStart<R>>
  | NotStarted<TxBatchStartReason>;
export type OutboxStartOutcome<R = AnyWorkflowRunRef> = StartHeld<R, HeldStart<R>> | NotStarted<OutboxStartReason>;
export type OutboxKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | StartHeld<R, HeldKeyedStart<R>>
  | NotStarted<OutboxStartReason>;
export type OutboxBatchStartOutcome<R = AnyWorkflowRunRef> =
  | StartBatchHeld<R, HeldBatchStart<R>>
  | NotStarted<OutboxBatchStartReason>;
export type OutboxKeyedBatchStartOutcome<R = AnyWorkflowRunRef> =
  | StartBatchHeld<R, HeldKeyedBatchStart<R>>
  | NotStarted<OutboxBatchStartReason>;
export type HeldStartAnswer<R = AnyWorkflowRunRef> =
  | Started<R>
  | NotStarted<HeldStartReason>
  | MaybeStarted<R, OutcomeUnknowable, never>;
export type HeldKeyedStartAnswer<R = AnyWorkflowRunRef> =
  | Started<R>
  | AlreadyStarted<R>
  | KeyConflict<R>
  | NotStarted<HeldStartReason>
  | MaybeKeyedStarted<R, OutcomeUnknowable, never>;
export type HeldBatchStartAnswer<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<HeldBatchStartReason>
  | MaybeBatchStarted<R, OutcomeUnknowable, never>;
export type HeldKeyedBatchStartAnswer<R = AnyWorkflowRunRef> =
  | KeyedBatchStarted<R>
  | NotStarted<HeldKeyedBatchStartReason>
  | MaybeKeyedBatchStarted<R, OutcomeUnknowable, never>;
export type TxSignalReason = TxSignalTransactionFailure | TxSignalFaults;
export type OutboxSignalReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldSignalReason = SignalTargetReason | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type TxSignalOutcome<S = SignalSent> =
  | SignalHeld<S>
  | NotSignaled<TxSignalReason>;
export type OutboxSignalOutcome<S = SignalSent> = SignalHeld<S> | NotSignaled<OutboxSignalReason>;
export type HeldSignalAnswer<S = SignalSent> =
  | Signaled<S>
  | NotSignaled<HeldSignalReason>
  | MaybeSignaled<S, OutcomeUnknowable, never>;
export type TxSignalOrStartReason = TxSignalOrStartTransactionFailure | TxSignalOrStartFaults;
export type OutboxSignalOrStartReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldSignalOrStartReason =
  | SignalOrStartTargetReason
  | IdRangeClosed
  | ValueErased
  | ApplyRefused<ApplyRefusedFaults>;
export type TxSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignalOrStartHeld<R, S>
  | NotSignaledOrStarted<TxSignalOrStartReason>;
export type OutboxSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignalOrStartHeld<R, S>
  | NotSignaledOrStarted<OutboxSignalOrStartReason>;
export type HeldSignalOrStartAnswer<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | NotSignaledOrStarted<HeldSignalOrStartReason>
  | MaybeSignaledOrStarted<R, S, OutcomeUnknowable, never>;
export type TxTaskRerunReason =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | TargetNotReadable
  | TxRerunTransactionFailure
  | TxRerunFaults;
export type TxWorkflowRerunReason = TxTaskRerunReason | RerunSourceIsChild;
export type TxKeyedRerunReason =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | RerunSourceIsChild
  | TargetNotReadable
  | TxKeyedRerunTransactionFailure
  | TxKeyedRerunFaults;
export type OutboxRerunReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldRerunReason =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | RerunSourceIsChild
  | RunLimitFull
  | RunNotFound
  | RunDroppedByRetention
  | RunDroppedOutsideRetention
  | RunOfAnotherDefinition
  | IdRangeClosed
  | ApplyRefused<ApplyRefusedFaults>;
export type HeldKeyedRerunReason = HeldRerunReason | ValueErased;
export type TxTaskRerunOutcome<R = AnyTaskRunRef> = RerunOnCommit<R> | NotRerun<TxTaskRerunReason>;
export type TxWorkflowRerunOutcome<R = AnyWorkflowRunRef> =
  | RerunOnCommit<R>
  | NotRerun<TxWorkflowRerunReason>;
export type TxKeyedRerunOutcome<R = AnyRunRef> =
  | RerunHeld<R, HeldKeyedRerun<R>>
  | NotRerun<TxKeyedRerunReason>;
export type OutboxRerunOutcome<R = AnyRunRef> = RerunHeld<R, HeldRerun<R>> | NotRerun<OutboxRerunReason>;
export type OutboxKeyedRerunOutcome<R = AnyRunRef> = RerunHeld<R, HeldKeyedRerun<R>> | NotRerun<OutboxRerunReason>;
export type HeldRerunAnswer<R = AnyRunRef> =
  | Rerun<R>
  | NotRerun<HeldRerunReason>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type HeldKeyedRerunAnswer<R = AnyRunRef> =
  | Rerun<R>
  | AlreadyRerun<R>
  | KeyConflict<R>
  | NotRerun<HeldKeyedRerunReason>
  | MaybeKeyedRerun<R, OutcomeUnknowable, never>;
/** What `app.heldAnswer` gives besides the answer of the apply. */
export type HeldAnswerPending = CallNotCommittedYet | CallNotYetApplied | CallNotCommitted | NotRead<HeldAnswerFaults>;

/** The outcome that a body returned in a FAILED_OUTCOME_RETURNED end. */
export type ReturnedOutcome = ReturnedDeclaredError | FailedOutcome | FailedOutcomeWithCause;
/** The reasons of a `MAYBE_…` outcome. */
export type MaybeReason = LostReply | OutcomeUnknowable;
/** Every reason of `NOT_COMPLETED`. */
export type RunEndReason =
  | BuiltInFailure
  | FailedOutcomeReturned
  | Cancelled
  | DeadlinePassed
  | EndJoinNotMet
  | NodeSkipped
  | ChildStepKeptRunning;
/** What `app.close()` found. A close that comes while another one runs waits for the end of that one and gives the same
 * answer.
 *
 * - `NEVER_CONNECTED`: the app made no call that needs the database, so there was no connection to close.
 * - `ALREADY_CLOSED`: the app was closed before.
 * - `CLOSED`: the connections are closed. Every call in flight that writes ended before.
 * - `CLOSED_WITH_WRITES_UNFINISHED`: the connections are closed, and `unfinished` calls that write did not end within 5
 *   seconds. Nobody knows whether they committed: read the state of their runs before you make them again. The app logs
 *   this as a warning. */
export type CloseOutcome =
  | { readonly kind: "NEVER_CONNECTED" }
  | { readonly kind: "ALREADY_CLOSED" }
  | { readonly kind: "CLOSED" }
  | { readonly kind: "CLOSED_WITH_WRITES_UNFINISHED"; readonly unfinished: number };
/** The outcome of `app.inTransaction` (Perennial owns `BEGIN` and `COMMIT` in TypeScript, because node-pg has no
 * transaction scope): a write of three facts, plus `ROLLED_BACK`. */
export type TransactionOutcome<T> = Committed<T> | RolledBack<T> | NotCommitted | MaybeCommitted<T>;
export type SendReason = RunLimitFull | SendFaults;
export type KeyedSendReason = RunLimitFull | KeyedSendFaults;
export type BatchSendReason = BatchItemRefused | BatchItemRunLimitFull | BatchSendFaults;
export type KeyedBatchSendReason = BatchItemRefused | BatchItemKeyConflict | BatchItemRunLimitFull | KeyedBatchSendFaults;
export type RepeatSendReason = RepeatRefusedFirstCallNotCommitted | RunLimitFull | RepeatSendFaults;
export type RepeatKeyedSendReason = RepeatRefusedFirstCallNotCommitted | RunLimitFull | RepeatKeyedSendFaults;
export type RepeatBatchSendReason =
  | RepeatRefusedFirstCallNotCommitted
  | BatchItemRefused
  | BatchItemRunLimitFull
  | RepeatBatchSendFaults;
export type RepeatKeyedBatchSendReason =
  | RepeatRefusedFirstCallNotCommitted
  | BatchItemRefused
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | RepeatKeyedBatchSendFaults;
/** `ctx.send` of a durable body: a recorded call answers no passing fault and no lost reply. */
export type RecordedSendReason = RunLimitFull | RecordedSendFaults;
export type RecordedKeyedSendReason = RunLimitFull | RecordedKeyedSendFaults;
/** Every reason of `NOT_SENT`. */
export type NotSentReason =
  | AttemptLostClaim
  | SendReason
  | KeyedSendReason
  | BatchSendReason
  | KeyedBatchSendReason
  | RepeatSendReason
  | RepeatKeyedSendReason
  | RepeatBatchSendReason
  | RepeatKeyedBatchSendReason
  | RecordedSendReason
  | RecordedKeyedSendReason
  | TxSendReason
  | TxKeyedSendReason
  | TxBatchSendReason
  | TxKeyedBatchSendReason
  | OutboxSendReason
  | OutboxBatchSendReason
  | HeldSendReason
  | HeldKeyedBatchSendReason;
export type SendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | NotSent<SendReason>
  | MaybeSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatSendOutcome<R>>;
export type KeyedSendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | AlreadySent<R>
  | KeyConflict<R>
  | NotSent<KeyedSendReason>
  | MaybeKeyedSent<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedSendOutcome<R>>;
export type BatchSendOutcome<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<BatchSendReason>
  | MaybeBatchSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatBatchSendOutcome<R>>;
export type KeyedBatchSendOutcome<R = AnyTaskRunRef> =
  | KeyedBatchSent<R>
  | NotSent<KeyedBatchSendReason>
  | MaybeKeyedBatchSent<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedBatchSendOutcome<R>>;
/** What `app.repeat` gives for a lost send: the first call if it committed, else the same request applied now. */
export type RepeatSendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | NotSent<RepeatSendReason>
  | MaybeSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatSendOutcome<R>>
  | MaybeSent<R, OutcomeUnknowable, never>;
export type RepeatKeyedSendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | AlreadySent<R>
  | KeyConflict<R>
  | NotSent<RepeatKeyedSendReason>
  | MaybeKeyedSent<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedSendOutcome<R>>
  | MaybeKeyedSent<R, OutcomeUnknowable, never>;
export type RepeatBatchSendOutcome<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<RepeatBatchSendReason>
  | MaybeBatchSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatBatchSendOutcome<R>>
  | MaybeBatchSent<R, OutcomeUnknowable, never>;
export type RepeatKeyedBatchSendOutcome<R = AnyTaskRunRef> =
  | KeyedBatchSent<R>
  | NotSent<RepeatKeyedBatchSendReason>
  | MaybeKeyedBatchSent<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedBatchSendOutcome<R>>
  | MaybeKeyedBatchSent<R, OutcomeUnknowable, never>;
export type RecordedSendOutcome<R = AnyTaskRunRef> = Sent<R> | NotSent<RecordedSendReason>;
export type RecordedKeyedSendOutcome<R = AnyTaskRunRef> = Sent<R> | AlreadySent<R> | KeyConflict<R> | NotSent<RecordedKeyedSendReason>;
export type StartReason = RunLimitFull | StartFaults;
export type KeyedStartReason = RunLimitFull | KeyedStartFaults;
export type BatchStartReason = BatchItemRefused | BatchItemRunLimitFull | BatchStartFaults;
export type KeyedBatchStartReason = BatchItemRefused | BatchItemKeyConflict | BatchItemRunLimitFull | KeyedBatchStartFaults;
export type RepeatStartReason = RepeatRefusedFirstCallNotCommitted | RunLimitFull | RepeatStartFaults;
export type RepeatKeyedStartReason = RepeatRefusedFirstCallNotCommitted | RunLimitFull | RepeatKeyedStartFaults;
export type RepeatBatchStartReason =
  | RepeatRefusedFirstCallNotCommitted
  | BatchItemRefused
  | BatchItemRunLimitFull
  | RepeatBatchStartFaults;
export type RepeatKeyedBatchStartReason =
  | RepeatRefusedFirstCallNotCommitted
  | BatchItemRefused
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | RepeatKeyedBatchStartFaults;
/** `ctx.start` takes the codes of a recorded send: a start has the same checks as a send. */
export type RecordedStartReason = RunLimitFull | RecordedSendFaults;
export type RecordedKeyedStartReason = RunLimitFull | RecordedKeyedSendFaults;
/** Every reason of `NOT_STARTED`. */
export type NotStartedReason =
  | AttemptLostClaim
  | StartReason
  | KeyedStartReason
  | BatchStartReason
  | KeyedBatchStartReason
  | RepeatStartReason
  | RepeatKeyedStartReason
  | RepeatBatchStartReason
  | RepeatKeyedBatchStartReason
  | RecordedStartReason
  | RecordedKeyedStartReason
  | TxStartReason
  | TxKeyedStartReason
  | TxBatchStartReason
  | OutboxStartReason
  | OutboxBatchStartReason
  | HeldStartReason
  | HeldKeyedBatchStartReason;
export type StartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | NotStarted<StartReason>
  | MaybeStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatStartOutcome<R>>;
export type KeyedStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | AlreadyStarted<R>
  | KeyConflict<R>
  | NotStarted<KeyedStartReason>
  | MaybeKeyedStarted<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedStartOutcome<R>>;
export type BatchStartOutcome<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<BatchStartReason>
  | MaybeBatchStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatBatchStartOutcome<R>>;
export type KeyedBatchStartOutcome<R = AnyWorkflowRunRef> =
  | KeyedBatchStarted<R>
  | NotStarted<KeyedBatchStartReason>
  | MaybeKeyedBatchStarted<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedBatchStartOutcome<R>>;
export type RepeatStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | NotStarted<RepeatStartReason>
  | MaybeStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatStartOutcome<R>>
  | MaybeStarted<R, OutcomeUnknowable, never>;
export type RepeatKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | AlreadyStarted<R>
  | KeyConflict<R>
  | NotStarted<RepeatKeyedStartReason>
  | MaybeKeyedStarted<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedStartOutcome<R>>
  | MaybeKeyedStarted<R, OutcomeUnknowable, never>;
export type RepeatBatchStartOutcome<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<RepeatBatchStartReason>
  | MaybeBatchStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatBatchStartOutcome<R>>
  | MaybeBatchStarted<R, OutcomeUnknowable, never>;
export type RepeatKeyedBatchStartOutcome<R = AnyWorkflowRunRef> =
  | KeyedBatchStarted<R>
  | NotStarted<RepeatKeyedBatchStartReason>
  | MaybeKeyedBatchStarted<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedBatchStartOutcome<R>>
  | MaybeKeyedBatchStarted<R, OutcomeUnknowable, never>;
export type RecordedStartOutcome<R = AnyWorkflowRunRef> = Started<R> | NotStarted<RecordedStartReason>;
export type RecordedKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | AlreadyStarted<R>
  | KeyConflict<R>
  | NotStarted<RecordedKeyedStartReason>;
export type SignalReason = SignalTargetReason | SignalFaults;
export type RepeatSignalReason = RepeatRefusedFirstCallNotCommitted | SignalTargetReason | RepeatSignalFaults;
export type RecordedSignalReason = SignalTargetReason | RecordedSignalFaults;
/** Every reason of `NOT_SIGNALED`. */
export type NotSignaledReason =
  | AttemptLostClaim
  | SignalReason
  | RepeatSignalReason
  | RecordedSignalReason
  | TxSignalReason
  | OutboxSignalReason
  | HeldSignalReason;
export type SignalOutcome<S = SignalSent, L extends LostReply = LostReply> =
  | Signaled<S>
  | NotSignaled<SignalReason>
  | LostSignal<S, L>;
export type RepeatSignalOutcome<S = SignalSent> =
  | Signaled<S>
  | NotSignaled<RepeatSignalReason>
  | MaybeSignaled<S, LostReply<"ONLY_AS_REPEAT">, RepeatSignalOutcome<S>>
  | MaybeSignaled<S, OutcomeUnknowable, never>;
export type RepeatKeyedSignalOutcome<S = SignalSent> =
  | Signaled<S>
  | NotSignaled<RepeatSignalReason>
  | MaybeKeyedSignaled<S, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedSignalOutcome<S>>
  | MaybeKeyedSignaled<S, OutcomeUnknowable, never>;
export type RecordedSignalOutcome<S = SignalSent> = Signaled<S> | NotSignaled<RecordedSignalReason>;
export type SignalOrStartReason = SignalOrStartTargetReason | SignalOrStartFaults;
export type RepeatSignalOrStartReason =
  | RepeatRefusedFirstCallNotCommitted
  | SignalOrStartTargetReason
  | RepeatSignalOrStartFaults;
export type RecordedSignalOrStartReason = SignalOrStartTargetReason | RecordedSignalOrStartFaults;
export type SignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent, L extends LostReply = LostReply> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | NotSignaledOrStarted<SignalOrStartReason>
  | MaybeSignaledOrStarted<R, S, L, SignalOrStartRepeat<R, S, L>>;
export type RepeatSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | NotSignaledOrStarted<RepeatSignalOrStartReason>
  | MaybeSignaledOrStarted<R, S, LostReply<"ONLY_AS_REPEAT">, RepeatSignalOrStartOutcome<R, S>>
  | MaybeSignaledOrStarted<R, S, OutcomeUnknowable, never>;
export type RecordedSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | NotSignaledOrStarted<RecordedSignalOrStartReason>;
export type TaskRerunReason = RerunTaskTargetReason | TaskRerunFaults;
export type KeyedTaskRerunReason = RerunTaskTargetReason | KeyedTaskRerunFaults;
export type WorkflowRerunReason = RerunWorkflowTargetReason | WorkflowRerunFaults;
export type KeyedWorkflowRerunReason = RerunWorkflowTargetReason | KeyedWorkflowRerunFaults;
export type RepeatTaskRerunReason = RepeatRefusedFirstCallNotCommitted | RerunTaskTargetReason | RepeatTaskRerunFaults;
export type RepeatKeyedTaskRerunReason = RepeatRefusedFirstCallNotCommitted | RerunTaskTargetReason | RepeatKeyedTaskRerunFaults;
export type RepeatWorkflowRerunReason =
  | RepeatRefusedFirstCallNotCommitted
  | RerunWorkflowTargetReason
  | RepeatWorkflowRerunFaults;
export type RepeatKeyedWorkflowRerunReason =
  | RepeatRefusedFirstCallNotCommitted
  | RerunWorkflowTargetReason
  | RepeatKeyedWorkflowRerunFaults;
/** Every reason of `NOT_RERUN`. */
export type NotRerunReason =
  | TaskRerunReason
  | KeyedTaskRerunReason
  | WorkflowRerunReason
  | KeyedWorkflowRerunReason
  | RepeatTaskRerunReason
  | RepeatKeyedTaskRerunReason
  | RepeatWorkflowRerunReason
  | RepeatKeyedWorkflowRerunReason
  | TxWorkflowRerunReason
  | TxKeyedRerunReason
  | OutboxRerunReason
  | HeldKeyedRerunReason;
export type TaskRerunOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | NotRerun<TaskRerunReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatTaskRerunOutcome<R>>;
export type KeyedTaskRerunOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | AlreadyRerun<R>
  | KeyConflict<R>
  | NotRerun<KeyedTaskRerunReason>
  | MaybeKeyedRerun<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedTaskRerunOutcome<R>>;
export type WorkflowRerunOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | NotRerun<WorkflowRerunReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatWorkflowRerunOutcome<R>>;
export type KeyedWorkflowRerunOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | AlreadyRerun<R>
  | KeyConflict<R>
  | NotRerun<KeyedWorkflowRerunReason>
  | MaybeKeyedRerun<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedWorkflowRerunOutcome<R>>;
export type RepeatTaskRerunOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | NotRerun<RepeatTaskRerunReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatTaskRerunOutcome<R>>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type RepeatKeyedTaskRerunOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | AlreadyRerun<R>
  | KeyConflict<R>
  | NotRerun<RepeatKeyedTaskRerunReason>
  | MaybeKeyedRerun<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedTaskRerunOutcome<R>>
  | MaybeKeyedRerun<R, OutcomeUnknowable, never>;
export type RepeatWorkflowRerunOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | NotRerun<RepeatWorkflowRerunReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatWorkflowRerunOutcome<R>>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type RepeatKeyedWorkflowRerunOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | AlreadyRerun<R>
  | KeyConflict<R>
  | NotRerun<RepeatKeyedWorkflowRerunReason>
  | MaybeKeyedRerun<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedWorkflowRerunOutcome<R>>
  | MaybeKeyedRerun<R, OutcomeUnknowable, never>;
/** The repeat outcome of a lost rerun of a task run or of a workflow run. */
export type RepeatRerunOutcome<R = AnyRunRef> =
  | Rerun<R>
  | NotRerun<RepeatTaskRerunReason | RepeatWorkflowRerunReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatRerunOutcome<R>>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type RepeatKeyedRerunOutcome<R = AnyRunRef> =
  | Rerun<R>
  | AlreadyRerun<R>
  | KeyConflict<R>
  | NotRerun<RepeatKeyedTaskRerunReason | RepeatKeyedWorkflowRerunReason>
  | MaybeKeyedRerun<R, LostReply<"SAME_CALL_AGAIN">, RepeatKeyedRerunOutcome<R>>
  | MaybeKeyedRerun<R, OutcomeUnknowable, never>;
export type StateReadReason = TargetNotReadable | StateReadFaults;
export type InputReadReason = TargetNotReadable | ValueErased | InputReadFaults;
export type PublishedReadReason = TargetNotReadable | ValueErased | PublishedReadFaults;
export type AttemptsReadReason = TargetNotReadable | StateReadFaults;
export type DurableStepsReadReason = TargetNotReadable | ReadPagesFaults;
export type GraphStepsReadReason = GraphNotBuiltYet | TargetNotReadable | ReadPagesFaults;
export type DurableStepReadReason = StepNotRecordedYet | ValueErased | TargetNotReadable | DurableStepReadFaults;
export type GraphStepReadReason = StepNotInGraph | GraphNotBuiltYet | ValueErased | TargetNotReadable | GraphStepReadFaults;
export type EndHooksReadReason = TargetNotReadable | EndHooksReadFaults;
export type DurableStepEndHooksReadReason = StepNotRecordedYet | TargetNotReadable | DurableStepEndHooksReadFaults;
export type GraphStepEndHooksReadReason = StepNotInGraph | GraphNotBuiltYet | TargetNotReadable | GraphStepEndHooksReadFaults;
export type HistoryReadReason = TargetNotReadable | ReadPagesFaults;
export type WaitReason = TargetNotReadable | ValueErased | RunWaitFaults;
export type ChangeWaitReason = TargetNotReadable | ChangeWaitFaults;
export type TokenChangeWaitReason = TokenOfAnotherRun | TargetNotReadable | TokenChangeWaitFaults;
export type PublishedWaitReason = TargetNotReadable | ValueErased | PublishedWaitFaults;
export type TokenPublishedWaitReason =
  | TokenOfAnotherRun
  | TargetNotReadable
  | ValueErased
  | TokenPublishedWaitFaults;
export type OutputWaitReason = TargetNotReadable | ValueErased | OutputWaitFaults;
export type ReplyWaitReason = RunNotFound | RunDroppedByRetention | RunDroppedOutsideRetention | RunNotFoundMayStillCommit | ValueErased | ReplyWaitFaults;
export type RunForKeyReason = RunForKeyFaults;
/** `app.workflowRun`: the run of the id is not readable, or the read failed. */
export type WorkflowRunReadReason = RunNotFound | RunDroppedByRetention | RunDroppedOutsideRetention | RunNotFoundMayStillCommit | ReadByIdFaults;
export type ListRunsReason = ListRunsFaults;
/** `ctx.state`: a recorded read answers no passing fault. */
export type RecordedStateReadReason = TargetNotReadable | RecordedReadFaults;
export type RecordedPublishedReadReason = TargetNotReadable | ValueErased | RecordedPublishedReadFaults;
export type TaskWaitOutcome<O, E> =
  | Completed<O>
  | E
  | NotCompleted<TaskRunEndReason>
  | StillOpen<TaskRunStateCode>
  | NotRead<WaitReason>;
export type DurableWaitOutcome<O, E> =
  | Completed<O>
  | E
  | NotCompleted<WorkflowRunEndReason>
  | StillOpen<WorkflowRunStateCode>
  | NotRead<WaitReason>;
export type GraphWaitOutcome<O> =
  | Completed<O>
  | NotCompleted<WorkflowRunEndReason | EndJoinNotMet>
  | StillOpen<WorkflowRunStateCode>
  | NotRead<WaitReason>;
export type ReplyWaitOutcome<V> = Replied<V> | ReplyNotComing | StillOpen<WorkflowRunStateCode> | NotRead<ReplyWaitReason>;
export type StateReadOutcome<S> = Found<S> | NotRead<StateReadReason>;
export type PublishedReadOutcome<V> = Published<V> | NotPublishedYet | NotRead<PublishedReadReason>;
export type RecordedPublishedReadOutcome<V> = Published<V> | NotPublishedYet | NotRead<RecordedPublishedReadReason>;
export type TaskCancelReason =
  | RunCommandTargetReason
  | CancelRefusedTaskRunning
  | TaskRunIsStepOfWorkflowRun
  | CommandFaults;
export type WorkflowCommandReason = RunCommandTargetReason | CommandNotAllowedInState | CommandFaults;
export type UnblockReason =
  | RunCommandTargetReason
  | CommandNotAllowedInState
  | NotQuarantined
  | QuarantineNotCurrent
  | CommandFaults;
export type RequestEndReason = RunCommandTargetReason | CommandNotAllowedInState | CommandRequestEndFaults;
export type VersionMoveReason =
  | RunCommandTargetReason
  | CommandNotAllowedInState
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal
  | VersionMoveFaults;
/** Every reason of `NOT_APPLIED`. */
export type NotAppliedReason =
  | TaskCancelReason
  | WorkflowCommandReason
  | UnblockReason
  | RequestEndReason
  | VersionMoveReason
  | CommandOnOwnRun
  | AttemptLostClaim
  | RecordedCommandFaults
  | RecordedRequestEndFaults
  | RecordedVersionMoveFaults
  | ScheduleChangeReason
  | SchedulePauseReason
  | QueueCommandReason
  | TaskCommandReason
  | LimitSetMaxOpenReason
  | WorkerDrainReason;
export type ScheduleCreateReason = ScheduleCreateFaults;
export type ScheduleChangeReason = ScheduleOwnedByCode | ScheduleWasRemoved | ScheduleChangeFaults;
export type ScheduleRemoveReason = ScheduleOwnedByCode | ScheduleWasRemoved | SchedulePauseFaults;
export type SchedulePauseReason = ScheduleWasRemoved | SchedulePauseFaults;
export type ScheduleFireReason =
  | FireTimeTakenByAnotherRun
  | IdRangeClosed
  | RunLimitFull
  | ScheduleWasRemoved
  | ScheduleFireFaults;
export type ScheduleReadReason = ScheduleWasRemoved | ScheduleReadFaults;
export type ScheduleFiresReadReason = ScheduleWasRemoved | ScheduleFiresFaults;
export type FeedRegisterReason = FeedRegisterFaults;
export type FeedUnregisterReason = FeedUnregisterFaults;
export type FeedReadReason = FeedGap | FeedReaderNotRegistered | FeedPositionAheadOfReader | FeedReadFaults;
export type WorkerDrainReason = WorkerNotFound | WorkerAlreadyDeclaredDead | WorkerDrainFaults;
export type QueueCommandReason = QueueCommandFaults;
export type TaskCommandReason = TaskCommandFaults;
export type LimitSetMaxOpenReason = LimitSetMaxOpenFaults;
export type ReplayTestReason = ReplayTestFaults;
export type LiveCheckReason = OpsReadFaults;
export type OutboxInstallReason = OutboxInstallFaults;
export type ScheduleCreateOutcome = ScheduleCreated | ScheduleAlreadyCreated | ScheduleNameTaken | ScheduleNotCreated<ScheduleCreateReason> | MaybeScheduleCreated;
export type ScheduleFireOutcome = Fired | AlreadyFired | NotFired<ScheduleFireReason> | MaybeFired;
export type FeedRegisterOutcome =
  | ReaderRegistered
  | ReaderAlreadyRegistered
  | ReaderNotRegistered<FeedRegisterReason>
  | MaybeReaderRegistered;
export type FeedUnregisterOutcome = ReaderRemoved | ReaderAlreadyAbsent | ReaderNotRemoved<FeedUnregisterReason> | MaybeReaderRemoved;
export type FeedReadOutcome = FeedWindow | FeedEmpty | NotRead<FeedReadReason> | MaybeAcknowledged;
export type ReplayTestOutcome = ReplayClean | ReplayFoundProblems | ReplayIncomplete | NotTested<ReplayTestReason>;
export type LiveCheckOutcome = LiveCheckPassed | LiveCheckReport | NotChecked<LiveCheckReason>;
export type OutboxInstallOutcome = OutboxInstalled | OutboxAlreadyCurrent | OutboxNotInstalled<OutboxInstallReason>;
/** `ctx.runStep`: the value, a declared error of the task as itself (its code is its kind), or no output. */
export type StepOutcome<O, E> = Completed<O> | E | NotCompleted<StepEndReason>;
/** `ctx.runChild` of a durable function. */
export type DurableChildOutcome<O, E> = Completed<O> | E | NotCompleted<ChildEndReason>;
/** `ctx.runChild` of a graph. */
export type GraphChildOutcome<O> = Completed<O> | NotCompleted<ChildEndReason | EndJoinNotMet>;
/** How a graph node ended, as the input of another node gets it. `N`: its run-end reasons (a graph child node adds
 * `EndJoinNotMet`). */
export type NodeOutcome<O, E, N extends RunEndReason = NodeEndReason | NodeSkipped> =
  | Completed<O>
  | E
  | NotCompleted<N>
  | NodeNotEnded;

// =====================================================================================================================
// The exact code sets of each call (`gen_code_sets.py` writes them from the profiles of `model/catalog.toml`).
// The alias names are those of the Python projection: `<Profile>Transient`, `Deploy`, `Invalid`, `CallerCause`, `Failure`,
// `Cancel`, `Deadline`. `<Profile>Faults` joins the coded classes of a call.
// A coded reason class with no code is not in the reason set of a call that uses the profile.
// =====================================================================================================================

// profile send
export type SendTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type SendDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type SendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_HAS_NUL";
export type SendFaults = TransientError<SendTransient> | DeployError<SendDeploy> | InvalidCall<SendInvalid>;

// profile keyed_send
export type KeyedSendTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type KeyedSendDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type KeyedSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_HAS_NUL" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8";
export type KeyedSendFaults =
  | TransientError<KeyedSendTransient> | DeployError<KeyedSendDeploy> | InvalidCall<KeyedSendInvalid>;

// profile batch_send
export type BatchSendTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type BatchSendDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type BatchSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_HAS_NUL" | "KEY_REPEATED_IN_BATCH"
  | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type BatchSendFaults =
  | TransientError<BatchSendTransient> | DeployError<BatchSendDeploy> | InvalidCall<BatchSendInvalid>;

// profile keyed_batch_send
export type KeyedBatchSendTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type KeyedBatchSendDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE"
  | "BATCH_TOO_LARGE";
export type KeyedBatchSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_HAS_NUL" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8"
  | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type KeyedBatchSendFaults =
  | TransientError<KeyedBatchSendTransient> | DeployError<KeyedBatchSendDeploy> | InvalidCall<KeyedBatchSendInvalid>;

// profile start
export type StartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type StartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "OPTIONS_OF_DEFINITION_DIFFER"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type StartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN";
export type StartFaults = TransientError<StartTransient> | DeployError<StartDeploy> | InvalidCall<StartInvalid>;

// profile keyed_start
export type KeyedStartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type KeyedStartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "OPTIONS_OF_DEFINITION_DIFFER"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type KeyedStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type KeyedStartFaults =
  | TransientError<KeyedStartTransient> | DeployError<KeyedStartDeploy> | InvalidCall<KeyedStartInvalid>;

// profile batch_start
export type BatchStartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type BatchStartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type BatchStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "BATCH_EMPTY";
export type BatchStartFaults =
  | TransientError<BatchStartTransient> | DeployError<BatchStartDeploy> | InvalidCall<BatchStartInvalid>;

// profile keyed_batch_start
export type KeyedBatchStartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type KeyedBatchStartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE" | "BATCH_TOO_LARGE";
export type KeyedBatchStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type KeyedBatchStartFaults =
  | TransientError<KeyedBatchStartTransient> | DeployError<KeyedBatchStartDeploy> | InvalidCall<KeyedBatchStartInvalid>;

// profile signal
export type SignalTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type SignalDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "RUN_VALUE_UNREADABLE";
export type SignalInvalid =
  | "PAYLOAD_REFUSED" | "VALUE_TOO_LARGE" | "SIGNAL_NOT_DECLARED" | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type SignalFaults = TransientError<SignalTransient> | DeployError<SignalDeploy> | InvalidCall<SignalInvalid>;

// profile signal_or_start
export type SignalOrStartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "KEY_MOVED_DURING_CALL" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type SignalOrStartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type SignalOrStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "TEXT_NOT_UTF8" | "ID_GENERATION_FAILED"
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type SignalOrStartFaults =
  | TransientError<SignalOrStartTransient> | DeployError<SignalOrStartDeploy> | InvalidCall<SignalOrStartInvalid>;

// profile task_rerun
export type TaskRerunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type TaskRerunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type TaskRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type TaskRerunFaults =
  | TransientError<TaskRerunTransient> | DeployError<TaskRerunDeploy> | InvalidCall<TaskRerunInvalid>;

// profile keyed_task_rerun
export type KeyedTaskRerunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type KeyedTaskRerunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type KeyedTaskRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type KeyedTaskRerunFaults =
  | TransientError<KeyedTaskRerunTransient> | DeployError<KeyedTaskRerunDeploy> | InvalidCall<KeyedTaskRerunInvalid>;

// profile workflow_rerun
export type WorkflowRerunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type WorkflowRerunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type WorkflowRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type WorkflowRerunFaults =
  | TransientError<WorkflowRerunTransient> | DeployError<WorkflowRerunDeploy> | InvalidCall<WorkflowRerunInvalid>;

// profile keyed_workflow_rerun
export type KeyedWorkflowRerunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type KeyedWorkflowRerunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type KeyedWorkflowRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type KeyedWorkflowRerunFaults =
  | TransientError<KeyedWorkflowRerunTransient> | DeployError<KeyedWorkflowRerunDeploy>
  | InvalidCall<KeyedWorkflowRerunInvalid>;

// profile repeat_send
export type RepeatSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatSendInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatSendFaults = DeployError<RepeatSendDeploy> | InvalidCall<RepeatSendInvalid>;

// profile repeat_keyed_send
export type RepeatKeyedSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RepeatKeyedSendInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatKeyedSendFaults = DeployError<RepeatKeyedSendDeploy> | InvalidCall<RepeatKeyedSendInvalid>;

// profile repeat_batch_send
export type RepeatBatchSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type RepeatBatchSendInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatBatchSendFaults = DeployError<RepeatBatchSendDeploy> | InvalidCall<RepeatBatchSendInvalid>;

// profile repeat_keyed_batch_send
export type RepeatKeyedBatchSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "OPTIONS_OF_DEFINITION_DIFFER" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE"
  | "RUN_VALUE_UNREADABLE";
export type RepeatKeyedBatchSendInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatKeyedBatchSendFaults =
  | DeployError<RepeatKeyedBatchSendDeploy> | InvalidCall<RepeatKeyedBatchSendInvalid>;

// profile repeat_start
export type RepeatStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "OPTIONS_OF_DEFINITION_DIFFER"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatStartInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatStartFaults = DeployError<RepeatStartDeploy> | InvalidCall<RepeatStartInvalid>;

// profile repeat_keyed_start
export type RepeatKeyedStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "OPTIONS_OF_DEFINITION_DIFFER"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RepeatKeyedStartInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatKeyedStartFaults = DeployError<RepeatKeyedStartDeploy> | InvalidCall<RepeatKeyedStartInvalid>;

// profile repeat_batch_start
export type RepeatBatchStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type RepeatBatchStartInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatBatchStartFaults = DeployError<RepeatBatchStartDeploy> | InvalidCall<RepeatBatchStartInvalid>;

// profile repeat_keyed_batch_start
export type RepeatKeyedBatchStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE" | "RUN_VALUE_UNREADABLE";
export type RepeatKeyedBatchStartInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatKeyedBatchStartFaults =
  | DeployError<RepeatKeyedBatchStartDeploy> | InvalidCall<RepeatKeyedBatchStartInvalid>;

// profile repeat_signal
export type RepeatSignalDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "RUN_VALUE_UNREADABLE";
export type RepeatSignalInvalid = "SIGNAL_NOT_DECLARED";
export type RepeatSignalFaults = DeployError<RepeatSignalDeploy> | InvalidCall<RepeatSignalInvalid>;

// profile repeat_signal_or_start
export type RepeatSignalOrStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RepeatSignalOrStartInvalid =
  | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "SIGNAL_NOT_DECLARED";
export type RepeatSignalOrStartFaults =
  | DeployError<RepeatSignalOrStartDeploy> | InvalidCall<RepeatSignalOrStartInvalid>;

// profile repeat_task_rerun
export type RepeatTaskRerunDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatTaskRerunFaults = DeployError<RepeatTaskRerunDeploy>;

// profile repeat_keyed_task_rerun
export type RepeatKeyedTaskRerunDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RepeatKeyedTaskRerunFaults = DeployError<RepeatKeyedTaskRerunDeploy>;

// profile repeat_workflow_rerun
export type RepeatWorkflowRerunDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatWorkflowRerunFaults = DeployError<RepeatWorkflowRerunDeploy>;

// profile repeat_keyed_workflow_rerun
export type RepeatKeyedWorkflowRerunDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RepeatKeyedWorkflowRerunFaults = DeployError<RepeatKeyedWorkflowRerunDeploy>;

// profile command
export type CommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type CommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type CommandInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type CommandFaults = TransientError<CommandTransient> | DeployError<CommandDeploy> | InvalidCall<CommandInvalid>;

// profile command_request_end
export type CommandRequestEndTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type CommandRequestEndDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "WORKFLOW_VERSION_NOT_REGISTERED";
export type CommandRequestEndInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type CommandRequestEndFaults =
  | TransientError<CommandRequestEndTransient> | DeployError<CommandRequestEndDeploy>
  | InvalidCall<CommandRequestEndInvalid>;

// profile version_move
export type VersionMoveTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type VersionMoveDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "WORKFLOW_VERSION_NOT_REGISTERED";
export type VersionMoveInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "COUNT_OUT_OF_RANGE";
export type VersionMoveFaults =
  | TransientError<VersionMoveTransient> | DeployError<VersionMoveDeploy> | InvalidCall<VersionMoveInvalid>;

// profile recorded_command
export type RecordedCommandInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedCommandFaults = InvalidCall<RecordedCommandInvalid>;

// profile recorded_request_end
export type RecordedRequestEndInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedRequestEndFaults = InvalidCall<RecordedRequestEndInvalid>;

// profile recorded_version_move
export type RecordedVersionMoveDeploy = "WORKFLOW_VERSION_NOT_REGISTERED";
export type RecordedVersionMoveInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "COUNT_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type RecordedVersionMoveFaults =
  | DeployError<RecordedVersionMoveDeploy> | InvalidCall<RecordedVersionMoveInvalid>;

// profile state_read
export type StateReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type StateReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type StateReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type StateReadFaults =
  | TransientError<StateReadTransient> | DeployError<StateReadDeploy> | InvalidCall<StateReadInvalid>;

// profile end_hooks_read
export type EndHooksReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type EndHooksReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type EndHooksReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type EndHooksReadFaults =
  | TransientError<EndHooksReadTransient> | DeployError<EndHooksReadDeploy> | InvalidCall<EndHooksReadInvalid>;

// profile read_by_id
export type ReadByIdTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ReadByIdDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type ReadByIdFaults = TransientError<ReadByIdTransient> | DeployError<ReadByIdDeploy>;

// profile input_read
export type InputReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type InputReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type InputReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type InputReadFaults =
  | TransientError<InputReadTransient> | DeployError<InputReadDeploy> | InvalidCall<InputReadInvalid>;

// profile published_read
export type PublishedReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type PublishedReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type PublishedReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "PUBLISHED_VALUE_NOT_DECLARED";
export type PublishedReadFaults =
  | TransientError<PublishedReadTransient> | DeployError<PublishedReadDeploy> | InvalidCall<PublishedReadInvalid>;

// profile read_pages
export type ReadPagesTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ReadPagesDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadPagesInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST"
  | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "OPTION_KEY_UNKNOWN";
export type ReadPagesFaults =
  | TransientError<ReadPagesTransient> | DeployError<ReadPagesDeploy> | InvalidCall<ReadPagesInvalid>;

// profile durable_step_read
export type DurableStepReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type DurableStepReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type DurableStepReadInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "STEP_OF_ANOTHER_DEFINITION" | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE";
export type DurableStepReadFaults =
  | TransientError<DurableStepReadTransient> | DeployError<DurableStepReadDeploy> | InvalidCall<DurableStepReadInvalid>;

// profile graph_step_read
export type GraphStepReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type GraphStepReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type GraphStepReadInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "STEP_OF_ANOTHER_DEFINITION" | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE";
export type GraphStepReadFaults =
  | TransientError<GraphStepReadTransient> | DeployError<GraphStepReadDeploy> | InvalidCall<GraphStepReadInvalid>;

// profile durable_step_end_hooks_read
export type DurableStepEndHooksReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type DurableStepEndHooksReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type DurableStepEndHooksReadInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "STEP_OF_ANOTHER_DEFINITION" | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type DurableStepEndHooksReadFaults =
  | TransientError<DurableStepEndHooksReadTransient> | DeployError<DurableStepEndHooksReadDeploy>
  | InvalidCall<DurableStepEndHooksReadInvalid>;

// profile graph_step_end_hooks_read
export type GraphStepEndHooksReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type GraphStepEndHooksReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type GraphStepEndHooksReadInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "STEP_OF_ANOTHER_DEFINITION" | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type GraphStepEndHooksReadFaults =
  | TransientError<GraphStepEndHooksReadTransient> | DeployError<GraphStepEndHooksReadDeploy>
  | InvalidCall<GraphStepEndHooksReadInvalid>;

// profile run_wait
export type RunWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type RunWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type RunWaitInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type RunWaitFaults = TransientError<RunWaitTransient> | DeployError<RunWaitDeploy> | InvalidCall<RunWaitInvalid>;

// profile change_wait
export type ChangeWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ChangeWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ChangeWaitInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type ChangeWaitFaults =
  | TransientError<ChangeWaitTransient> | DeployError<ChangeWaitDeploy> | InvalidCall<ChangeWaitInvalid>;

// profile published_wait
export type PublishedWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type PublishedWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type PublishedWaitInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "PUBLISHED_VALUE_NOT_DECLARED" | "DURATION_OUT_OF_RANGE"
  | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type PublishedWaitFaults =
  | TransientError<PublishedWaitTransient> | DeployError<PublishedWaitDeploy> | InvalidCall<PublishedWaitInvalid>;

// profile token_change_wait
export type TokenChangeWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type TokenChangeWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type TokenChangeWaitInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN" | "TEXT_OF_ANOTHER_KIND";
export type TokenChangeWaitFaults =
  | TransientError<TokenChangeWaitTransient> | DeployError<TokenChangeWaitDeploy> | InvalidCall<TokenChangeWaitInvalid>;

// profile token_published_wait
export type TokenPublishedWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type TokenPublishedWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type TokenPublishedWaitInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "PUBLISHED_VALUE_NOT_DECLARED" | "DURATION_OUT_OF_RANGE"
  | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN" | "TEXT_OF_ANOTHER_KIND"
  | "TEXT_OF_ANOTHER_DEFINITION";
export type TokenPublishedWaitFaults =
  | TransientError<TokenPublishedWaitTransient> | DeployError<TokenPublishedWaitDeploy>
  | InvalidCall<TokenPublishedWaitInvalid>;

// profile output_wait
export type OutputWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type OutputWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type OutputWaitInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type OutputWaitFaults =
  | TransientError<OutputWaitTransient> | DeployError<OutputWaitDeploy> | InvalidCall<OutputWaitInvalid>;

// profile reply_wait
export type ReplyWaitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ReplyWaitDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReplyWaitInvalid =
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type ReplyWaitFaults =
  | TransientError<ReplyWaitTransient> | DeployError<ReplyWaitDeploy> | InvalidCall<ReplyWaitInvalid>;

// profile run_for_key
export type RunForKeyTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type RunForKeyDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type RunForKeyInvalid = "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type RunForKeyFaults =
  | TransientError<RunForKeyTransient> | DeployError<RunForKeyDeploy> | InvalidCall<RunForKeyInvalid>;

// profile held_answer
export type HeldAnswerTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "APP_DATABASE_UNREACHABLE" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type HeldAnswerDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_VALUE_UNREADABLE" | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED" | "APP_DATABASE_READ_REFUSED";
export type HeldAnswerInvalid = "CALL_OF_ANOTHER_DATABASE" | "CALL_STORAGE_MISMATCH" | "APP_DATABASE_NOT_IN_CONFIG";
export type HeldAnswerFaults =
  | TransientError<HeldAnswerTransient> | DeployError<HeldAnswerDeploy> | InvalidCall<HeldAnswerInvalid>;

// profile list_runs
export type ListRunsTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ListRunsDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type ListRunsInvalid =
  | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST" | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "NAME_INVALID"
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
export type ListRunsFaults =
  | TransientError<ListRunsTransient> | DeployError<ListRunsDeploy> | InvalidCall<ListRunsInvalid>;

// profile tx_send
export type TxSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE";
export type TxSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxSendCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxSendFaults = DeployError<TxSendDeploy> | InvalidCall<TxSendInvalid>;
export type TxSendTransactionFailure = CallerTransactionFailed<TxSendCallerCause>;

// profile tx_begin_commit
export type TxBeginCommitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TxBeginCommitFaults = TransientError<TxBeginCommitTransient>;

// profile tx_keyed_send
export type TxKeyedSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxKeyedSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8";
export type TxKeyedSendCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxKeyedSendFaults = DeployError<TxKeyedSendDeploy> | InvalidCall<TxKeyedSendInvalid>;
export type TxKeyedSendTransactionFailure = CallerTransactionFailed<TxKeyedSendCallerCause>;

// profile tx_batch_send
export type TxBatchSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "BATCH_TOO_LARGE";
export type TxBatchSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type TxBatchSendCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxBatchSendFaults = DeployError<TxBatchSendDeploy> | InvalidCall<TxBatchSendInvalid>;
export type TxBatchSendTransactionFailure = CallerTransactionFailed<TxBatchSendCallerCause>;

// profile tx_keyed_batch_send
export type TxKeyedBatchSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE"
  | "BATCH_TOO_LARGE";
export type TxKeyedBatchSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "BATCH_EMPTY";
export type TxKeyedBatchSendCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxKeyedBatchSendFaults = DeployError<TxKeyedBatchSendDeploy> | InvalidCall<TxKeyedBatchSendInvalid>;
export type TxKeyedBatchSendTransactionFailure = CallerTransactionFailed<TxKeyedBatchSendCallerCause>;

// profile tx_start
export type TxStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE";
export type TxStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN";
export type TxStartCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxStartFaults = DeployError<TxStartDeploy> | InvalidCall<TxStartInvalid>;
export type TxStartTransactionFailure = CallerTransactionFailed<TxStartCallerCause>;

// profile tx_keyed_start
export type TxKeyedStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxKeyedStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type TxKeyedStartCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxKeyedStartFaults = DeployError<TxKeyedStartDeploy> | InvalidCall<TxKeyedStartInvalid>;
export type TxKeyedStartTransactionFailure = CallerTransactionFailed<TxKeyedStartCallerCause>;

// profile tx_batch_start
export type TxBatchStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "BATCH_TOO_LARGE";
export type TxBatchStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "KEY_REPEATED_IN_BATCH"
  | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type TxBatchStartCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxBatchStartFaults = DeployError<TxBatchStartDeploy> | InvalidCall<TxBatchStartInvalid>;
export type TxBatchStartTransactionFailure = CallerTransactionFailed<TxBatchStartCallerCause>;

// profile tx_signal
export type TxSignalDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "CALLER_CONNECTION_OTHER_DATABASE" | "RETENTION_CLASS_NOT_REGISTERED";
export type TxSignalInvalid =
  | "PAYLOAD_REFUSED" | "VALUE_TOO_LARGE" | "SIGNAL_NOT_DECLARED" | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "CALLER_TRANSACTION_NOT_OPEN"
  | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxSignalCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxSignalFaults = DeployError<TxSignalDeploy> | InvalidCall<TxSignalInvalid>;
export type TxSignalTransactionFailure = CallerTransactionFailed<TxSignalCallerCause>;

// profile tx_signal_or_start
export type TxSignalOrStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE";
export type TxSignalOrStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8"
  | "ID_GENERATION_FAILED" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxSignalOrStartCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxSignalOrStartFaults = DeployError<TxSignalOrStartDeploy> | InvalidCall<TxSignalOrStartInvalid>;
export type TxSignalOrStartTransactionFailure = CallerTransactionFailed<TxSignalOrStartCallerCause>;

// profile tx_rerun
export type TxRerunDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxRerunCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxRerunFaults = DeployError<TxRerunDeploy> | InvalidCall<TxRerunInvalid>;
export type TxRerunTransactionFailure = CallerTransactionFailed<TxRerunCallerCause>;

// profile tx_keyed_rerun
export type TxKeyedRerunDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxKeyedRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS";
export type TxKeyedRerunCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED" | "CALLER_DRIVER_FAILED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "ID_RANGE_NOT_OPEN";
export type TxKeyedRerunFaults = DeployError<TxKeyedRerunDeploy> | InvalidCall<TxKeyedRerunInvalid>;
export type TxKeyedRerunTransactionFailure = CallerTransactionFailed<TxKeyedRerunCallerCause>;

// profile outbox_call
export type OutboxCallDeploy =
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type OutboxCallInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TIME_ZONE_MISSING"
  | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "BATCH_EMPTY" | "APP_DATABASE_NOT_IN_CONFIG" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8"
  | "ID_GENERATION_FAILED" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type OutboxCallCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "APP_DATABASE_UNREACHABLE" | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED"
  | "DATABASE_SCHEMA_OBJECT_MISSING" | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED"
  | "DATABASE_DATA_CORRUPTED" | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING"
  | "DATABASE_COLUMN_MISSING" | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_READ_ONLY" | "APP_DATABASE_READ_REFUSED" | "TRANSACTION_ALREADY_ABORTED" | "SQLSTATE_NOT_CLASSIFIED"
  | "CALLER_DRIVER_FAILED";
export type OutboxCallFaults = DeployError<OutboxCallDeploy> | InvalidCall<OutboxCallInvalid>;
export type OutboxCallTransactionFailure = CallerTransactionFailed<OutboxCallCallerCause>;

// profile apply_refused
export type ApplyRefusedDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "BATCH_TOO_LARGE" | "RUN_VALUE_UNREADABLE";
export type ApplyRefusedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type ApplyRefusedFaults = DeployError<ApplyRefusedDeploy> | InvalidCall<ApplyRefusedInvalid>;

// profile schedule_create
export type ScheduleCreateTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ScheduleCreateDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEDULE_TARGET_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type ScheduleCreateInvalid =
  | "NAME_INVALID" | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "COUNT_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "TEXT_SIZE_OUT_OF_RANGE"
  | "TEXT_NOT_UTF8" | "TEXT_FORM_MALFORMED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type ScheduleCreateFaults =
  | TransientError<ScheduleCreateTransient> | DeployError<ScheduleCreateDeploy> | InvalidCall<ScheduleCreateInvalid>;

// profile schedule_change
export type ScheduleChangeTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ScheduleChangeDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEDULE_TARGET_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "SCHEDULE_NOT_REGISTERED";
export type ScheduleChangeInvalid =
  | "NAME_INVALID" | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "COUNT_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "TEXT_SIZE_OUT_OF_RANGE"
  | "TEXT_NOT_UTF8" | "TEXT_FORM_MALFORMED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type ScheduleChangeFaults =
  | TransientError<ScheduleChangeTransient> | DeployError<ScheduleChangeDeploy> | InvalidCall<ScheduleChangeInvalid>;

// profile schedule_pause
export type SchedulePauseTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type SchedulePauseDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEDULE_NOT_REGISTERED" | "SCHEDULE_TARGET_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type SchedulePauseInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type SchedulePauseFaults =
  | TransientError<SchedulePauseTransient> | DeployError<SchedulePauseDeploy> | InvalidCall<SchedulePauseInvalid>;

// profile schedule_fire
export type ScheduleFireTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ScheduleFireDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEDULE_NOT_REGISTERED" | "SCHEDULE_TARGET_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type ScheduleFireInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "NOT_A_FIRE_TIME_OF_PATTERN" | "TEXT_NOT_UTF8" | "INPUT_REFUSED" | "INPUT_NOT_JSON"
  | "VALUE_TOO_LARGE" | "TEXT_HAS_NUL" | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
export type ScheduleFireFaults =
  | TransientError<ScheduleFireTransient> | DeployError<ScheduleFireDeploy> | InvalidCall<ScheduleFireInvalid>;

// profile schedule_read
export type ScheduleReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ScheduleReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEDULE_NOT_REGISTERED" | "SCHEDULE_TARGET_NOT_REGISTERED";
export type ScheduleReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type ScheduleReadFaults =
  | TransientError<ScheduleReadTransient> | DeployError<ScheduleReadDeploy> | InvalidCall<ScheduleReadInvalid>;

// profile schedule_fires
export type ScheduleFiresTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ScheduleFiresDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEDULE_NOT_REGISTERED" | "SCHEDULE_TARGET_NOT_REGISTERED";
export type ScheduleFiresInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST"
  | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
export type ScheduleFiresFaults =
  | TransientError<ScheduleFiresTransient> | DeployError<ScheduleFiresDeploy> | InvalidCall<ScheduleFiresInvalid>;

// profile queue_read
export type QueueReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type QueueReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "QUEUE_NOT_REGISTERED";
export type QueueReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type QueueReadFaults =
  | TransientError<QueueReadTransient> | DeployError<QueueReadDeploy> | InvalidCall<QueueReadInvalid>;

// profile queue_command
export type QueueCommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type QueueCommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "QUEUE_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type QueueCommandInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type QueueCommandFaults =
  | TransientError<QueueCommandTransient> | DeployError<QueueCommandDeploy> | InvalidCall<QueueCommandInvalid>;

// profile task_state_read
export type TaskStateReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type TaskStateReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED";
export type TaskStateReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type TaskStateReadFaults =
  | TransientError<TaskStateReadTransient> | DeployError<TaskStateReadDeploy> | InvalidCall<TaskStateReadInvalid>;

// profile task_command
export type TaskCommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type TaskCommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "TASK_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type TaskCommandInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TaskCommandFaults =
  | TransientError<TaskCommandTransient> | DeployError<TaskCommandDeploy> | InvalidCall<TaskCommandInvalid>;

// profile limit_read
export type LimitReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type LimitReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_LIMIT_NOT_REGISTERED";
export type LimitReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type LimitReadFaults =
  | TransientError<LimitReadTransient> | DeployError<LimitReadDeploy> | InvalidCall<LimitReadInvalid>;

// profile limit_runs_read
export type LimitRunsReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type LimitRunsReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_LIMIT_NOT_REGISTERED";
export type LimitRunsReadInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST"
  | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "RUN_LIMIT_HAS_NO_KEY_FIELD"
  | "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN" | "TEXT_SIZE_OUT_OF_RANGE" | "INPUT_REFUSED" | "OPTION_KEY_UNKNOWN";
export type LimitRunsReadFaults =
  | TransientError<LimitRunsReadTransient> | DeployError<LimitRunsReadDeploy> | InvalidCall<LimitRunsReadInvalid>;

// profile limit_set_max_open
export type LimitSetMaxOpenTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type LimitSetMaxOpenDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "RUN_LIMIT_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type LimitSetMaxOpenInvalid =
  | "NAME_INVALID" | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type LimitSetMaxOpenFaults =
  | TransientError<LimitSetMaxOpenTransient> | DeployError<LimitSetMaxOpenDeploy> | InvalidCall<LimitSetMaxOpenInvalid>;

// profile feed_register
export type FeedRegisterTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type FeedRegisterDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type FeedRegisterInvalid =
  | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "FEED_START_POSITION_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type FeedRegisterFaults =
  | TransientError<FeedRegisterTransient> | DeployError<FeedRegisterDeploy> | InvalidCall<FeedRegisterInvalid>;

// profile feed_unregister
export type FeedUnregisterTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type FeedUnregisterDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type FeedUnregisterInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type FeedUnregisterFaults =
  | TransientError<FeedUnregisterTransient> | DeployError<FeedUnregisterDeploy> | InvalidCall<FeedUnregisterInvalid>;

// profile feed_read
export type FeedReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type FeedReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type FeedReadInvalid =
  | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type FeedReadFaults =
  | TransientError<FeedReadTransient> | DeployError<FeedReadDeploy> | InvalidCall<FeedReadInvalid>;

// profile ops_read
export type OpsReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type OpsReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type OpsReadFaults = TransientError<OpsReadTransient> | DeployError<OpsReadDeploy>;

// profile ops_registered_workflow
export type OpsRegisteredWorkflowTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type OpsRegisteredWorkflowDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "NAME_NEVER_REGISTERED" | "WORKFLOW_VERSION_NOT_REGISTERED";
export type OpsRegisteredWorkflowInvalid =
  | "NAME_INVALID" | "COUNT_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type OpsRegisteredWorkflowFaults =
  | TransientError<OpsRegisteredWorkflowTransient> | DeployError<OpsRegisteredWorkflowDeploy>
  | InvalidCall<OpsRegisteredWorkflowInvalid>;

// profile worker_drain
export type WorkerDrainTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type WorkerDrainDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type WorkerDrainInvalid = "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type WorkerDrainFaults =
  | TransientError<WorkerDrainTransient> | DeployError<WorkerDrainDeploy> | InvalidCall<WorkerDrainInvalid>;

// profile outbox_install
export type OutboxInstallTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "APP_DATABASE_UNREACHABLE" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type OutboxInstallDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "APP_DATABASE_READ_REFUSED" | "APP_DATABASE_IS_ENGINE_DATABASE" | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION";
export type OutboxInstallInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "APP_DATABASE_NOT_IN_CONFIG" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type OutboxInstallFaults =
  | TransientError<OutboxInstallTransient> | DeployError<OutboxInstallDeploy> | InvalidCall<OutboxInstallInvalid>;

// profile replay_test
export type ReplayTestTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED";
export type ReplayTestDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type ReplayTestInvalid = "COUNT_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type ReplayTestFaults =
  | TransientError<ReplayTestTransient> | DeployError<ReplayTestDeploy> | InvalidCall<ReplayTestInvalid>;

// profile serve
export type ServeTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "APP_DATABASE_UNREACHABLE";
export type ServeDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS" | "DATABASE_SERVER_VERSION_UNSUPPORTED"
  | "RUN_LIMIT_DEFINITION_CONFLICT" | "TASK_RUN_LIMIT_CONFLICT" | "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD"
  | "WORKFLOW_FORM_CONFLICT" | "VERSION_DEFINITION_CONFLICT" | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "SCHEDULE_NAME_OWNED_BY_OTHER_SET" | "REGISTRY_ID_RANGE_EXHAUSTED" | "END_HOOK_TARGET_MAXIMUM_REACHED"
  | "VALUE_OVER_REGISTERED_LIMIT" | "APP_DATABASE_IS_ENGINE_DATABASE" | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION" | "WORKER_HOST_NAME_INVALID" | "WORKER_PLACEMENT_NOT_ON_LINUX"
  | "WORKER_ALLOWED_CPUS_UNREADABLE" | "WORKER_TOO_FEW_CORES_FOR_OWN_CORE" | "WORKER_CPU_TOPOLOGY_UNREADABLE"
  | "WORKER_THREADS_UNLISTED" | "WORKER_THREADS_ABOVE_MAXIMUM" | "WORKER_THREAD_CPUS_REFUSED"
  | "CHILD_START_HOOK_FAILED" | "CHILD_BOOT_ATTEMPTS_EXHAUSTED" | "CHILD_BASELINE_OVER_LIMIT" | "APP_PRELOAD_REFUSED"
  | "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED" | "LISTENER_SUBSCRIPTION_LIMIT_REACHED" | "QUEUE_NOT_REGISTERED";
export type ServeInvalid = "WORKER_CONFIG_MISSING" | "WORKER_ENTRY_NOT_RERUNNABLE";
export type ServeFaults = TransientError<ServeTransient> | DeployError<ServeDeploy> | InvalidCall<ServeInvalid>;

// profile test_create
export type TestCreateTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "TEST_DATABASE_IN_USE";
export type TestCreateDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS" | "DATABASE_SERVER_VERSION_UNSUPPORTED"
  | "RUN_LIMIT_DEFINITION_CONFLICT" | "TASK_RUN_LIMIT_CONFLICT" | "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD"
  | "WORKFLOW_FORM_CONFLICT" | "VERSION_DEFINITION_CONFLICT" | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "SCHEDULE_NAME_OWNED_BY_OTHER_SET" | "REGISTRY_ID_RANGE_EXHAUSTED" | "END_HOOK_TARGET_MAXIMUM_REACHED"
  | "VALUE_OVER_REGISTERED_LIMIT";
export type TestCreateInvalid = "TEST_DATABASE_IS_PRODUCTION" | "COUNT_OUT_OF_RANGE";
export type TestCreateFaults =
  | TransientError<TestCreateTransient> | DeployError<TestCreateDeploy> | InvalidCall<TestCreateInvalid>;

// profile test_clock_advance
export type TestClockAdvanceTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestClockAdvanceDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type TestClockAdvanceInvalid =
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type TestClockAdvanceFaults =
  | TransientError<TestClockAdvanceTransient> | DeployError<TestClockAdvanceDeploy>
  | InvalidCall<TestClockAdvanceInvalid>;

// profile test_clock_now
export type TestClockNowTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type TestClockNowDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type TestClockNowFaults = TransientError<TestClockNowTransient> | DeployError<TestClockNowDeploy>;

// profile test_run
export type TestRunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestRunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type TestRunFaults = TransientError<TestRunTransient> | DeployError<TestRunDeploy>;

// profile test_run_until_idle
export type TestRunUntilIdleTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestRunUntilIdleDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_PARTITION_MISSING" | "DATABASE_READ_ONLY"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SERVER_CERTIFICATE_REFUSED" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN" | "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SESSION_URL_KEEPS_NO_SESSION_STATE";
export type TestRunUntilIdleInvalid = "COUNT_OUT_OF_RANGE";
export type TestRunUntilIdleFaults =
  | TransientError<TestRunUntilIdleTransient> | DeployError<TestRunUntilIdleDeploy>
  | InvalidCall<TestRunUntilIdleInvalid>;

// profile parse
export type ParseInvalid = "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT";
export type ParseFaults = InvalidCall<ParseInvalid>;

// profile parse_lost
export type ParseLostInvalid =
  | "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT" | "TEXT_OF_ANOTHER_DEFINITION";
export type ParseLostFaults = InvalidCall<ParseLostInvalid>;

// profile parse_held_call
export type ParseHeldCallInvalid =
  | "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT" | "CALL_OF_ANOTHER_DATABASE"
  | "CALL_STORAGE_MISMATCH";
export type ParseHeldCallFaults = InvalidCall<ParseHeldCallInvalid>;

// profile fire_times
export type FireTimesInvalid =
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT" | "WINDOW_ENDS_BEFORE_START"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type FireTimesFaults = InvalidCall<FireTimesInvalid>;

// profile recorded_send
export type RecordedSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "NAME_INVALID" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedSendFaults = InvalidCall<RecordedSendInvalid>;

// profile recorded_keyed_send
export type RecordedKeyedSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "NAME_INVALID" | "QUEUE_NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type RecordedKeyedSendFaults = InvalidCall<RecordedKeyedSendInvalid>;

// profile recorded_signal
export type RecordedSignalInvalid =
  | "PAYLOAD_REFUSED" | "VALUE_TOO_LARGE" | "SIGNAL_NOT_DECLARED" | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type RecordedSignalFaults = InvalidCall<RecordedSignalInvalid>;

// profile recorded_signal_or_start
export type RecordedSignalOrStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "TEXT_NOT_UTF8"
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedSignalOrStartFaults = InvalidCall<RecordedSignalOrStartInvalid>;

// profile recorded_read
export type RecordedReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type RecordedReadFaults = InvalidCall<RecordedReadInvalid>;

// profile recorded_published_read
export type RecordedPublishedReadInvalid =
  | "NAME_INVALID" | "PUBLISHED_VALUE_NOT_DECLARED" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type RecordedPublishedReadFaults = InvalidCall<RecordedPublishedReadInvalid>;

// profile recorded_value
export type RecordedValueInvalid = "VALUE_TOO_LARGE";
export type RecordedValueFaults = InvalidCall<RecordedValueInvalid>;

// profile task_run_end
export type TaskRunEndFailure =
  | "UNHANDLED_EXCEPTION" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT" | "RESULT_DOES_NOT_READ_BACK" | "RETURN_VALUE_NOT_STORABLE" | "RETURN_TEXT_NOT_JSON"
  | "STORED_INPUT_UNREADABLE" | "TASK_RUN_RECORD_UNREADABLE" | "TASK_RUN_BEGIN_REFUSED" | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT" | "TASK_STUCK" | "TASK_STUCK_AFTER_RETURN" | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" | "STEP_TRANSACTION_ABORTED" | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT" | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
  | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED" | "ATTEMPT_LOST_WITH_WORKER" | "ATTEMPT_LOST_NOT_HELD_BY_WORKER"
  | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED" | "ATTEMPT_LOST_SEAT_DEFECT"
  | "ATTEMPT_LOST_SEAT_START_TIMED_OUT" | "ATTEMPT_LOST_SEAT_START_FAILED" | "ATTEMPT_LOST_BEFORE_BODY_START"
  | "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED" | "ATTEMPT_LOST_AFTER_BODY_RETURNED" | "ATTEMPT_LOST_CLIENT_DEFECT"
  | "NEIGHBOUR_BLOCKED_LOOP" | "NEIGHBOUR_STUCK" | "TASK_BLOCKED_EVENT_LOOP" | "RESULT_ENCODE_RAISED"
  | "WORKER_RESOLUTION_ERROR" | "RESULT_REFUSED_BY_VALUE_CODEC" | "RESULT_REFUSED_BY_DATABASE" | "TASK_CANCELLED"
  | "VALUE_TOO_LARGE_TO_RECORD" | "VALUE_TOO_LARGE_TO_PUBLISH";
export type TaskRunEndCancel =
  | "TASK_RUN_CANCELLED_BY_OPERATOR" | "CANCELLED_BY_WORKFLOW_ENDING" | "STOPPED_BY_WORKFLOW_CODE" | "CANCELLED_BY_RUN"
  | "REFUSED_BY_RUN_LIMIT";
export type TaskRunEndDeadline =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT" | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type TaskRunEndReason =
  | BuiltInFailure<TaskRunEndFailure> | FailedOutcomeReturned | Cancelled<TaskRunEndCancel>
  | DeadlinePassed<TaskRunEndDeadline>;

// profile step_end
export type StepEndFailure =
  | "UNHANDLED_EXCEPTION" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT" | "RESULT_DOES_NOT_READ_BACK" | "RETURN_VALUE_NOT_STORABLE" | "RETURN_TEXT_NOT_JSON"
  | "STORED_INPUT_UNREADABLE" | "TASK_RUN_RECORD_UNREADABLE" | "TASK_RUN_BEGIN_REFUSED" | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT" | "TASK_STUCK" | "TASK_STUCK_AFTER_RETURN" | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" | "STEP_TRANSACTION_ABORTED" | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT" | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
  | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED" | "ATTEMPT_LOST_WITH_WORKER" | "ATTEMPT_LOST_NOT_HELD_BY_WORKER"
  | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED" | "ATTEMPT_LOST_SEAT_DEFECT"
  | "ATTEMPT_LOST_SEAT_START_TIMED_OUT" | "ATTEMPT_LOST_SEAT_START_FAILED" | "ATTEMPT_LOST_BEFORE_BODY_START"
  | "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED" | "ATTEMPT_LOST_AFTER_BODY_RETURNED" | "ATTEMPT_LOST_CLIENT_DEFECT"
  | "NEIGHBOUR_BLOCKED_LOOP" | "NEIGHBOUR_STUCK" | "TASK_BLOCKED_EVENT_LOOP" | "RESULT_ENCODE_RAISED"
  | "WORKER_RESOLUTION_ERROR" | "RESULT_REFUSED_BY_VALUE_CODEC" | "RESULT_REFUSED_BY_DATABASE" | "TASK_CANCELLED"
  | "VALUE_TOO_LARGE_TO_RECORD" | "VALUE_TOO_LARGE_TO_PUBLISH" | "STEP_INPUT_REFUSED" | "RUN_LIMIT_FULL";
export type StepEndCancel =
  | "TASK_RUN_CANCELLED_BY_OPERATOR" | "CANCELLED_BY_WORKFLOW_ENDING" | "STOPPED_BY_WORKFLOW_CODE" | "CANCELLED_BY_RUN"
  | "REFUSED_BY_RUN_LIMIT";
export type StepEndDeadline =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT" | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type StepEndReason =
  | BuiltInFailure<StepEndFailure> | FailedOutcomeReturned | Cancelled<StepEndCancel> | DeadlinePassed<StepEndDeadline>;

// profile workflow_run_end
export type WorkflowRunEndFailure =
  | "RESULT_TOO_LARGE" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "FAILED_BY_OPERATOR" | "FAILED_BY_RUN";
export type WorkflowRunEndCancel =
  | "CANCELLED_BY_OPERATOR" | "CANCELLED_BY_RUN" | "CANCELLED_BY_PARENT" | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED" | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED"
  | "REFUSED_BY_RUN_LIMIT";
export type WorkflowRunEndDeadline =
  | "WORKFLOW_RUN_DEADLINE_PASSED" | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type WorkflowRunEndReason =
  | BuiltInFailure<WorkflowRunEndFailure> | FailedOutcomeReturned | Cancelled<WorkflowRunEndCancel>
  | DeadlinePassed<WorkflowRunEndDeadline>;

// profile child_end
export type ChildEndFailure =
  | "RESULT_TOO_LARGE" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "FAILED_BY_OPERATOR" | "FAILED_BY_RUN"
  | "STEP_INPUT_REFUSED" | "RUN_LIMIT_FULL" | "CHILD_DEPTH_LIMIT_REACHED";
export type ChildEndCancel =
  | "CANCELLED_BY_OPERATOR" | "CANCELLED_BY_RUN" | "CANCELLED_BY_PARENT" | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED" | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED"
  | "REFUSED_BY_RUN_LIMIT";
export type ChildEndDeadline =
  | "WORKFLOW_RUN_DEADLINE_PASSED" | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type ChildEndReason =
  | BuiltInFailure<ChildEndFailure> | FailedOutcomeReturned | Cancelled<ChildEndCancel>
  | DeadlinePassed<ChildEndDeadline>;

// profile node_end
export type NodeEndFailure =
  | "UNHANDLED_EXCEPTION" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT" | "RESULT_DOES_NOT_READ_BACK" | "RETURN_VALUE_NOT_STORABLE" | "RETURN_TEXT_NOT_JSON"
  | "STORED_INPUT_UNREADABLE" | "TASK_RUN_RECORD_UNREADABLE" | "TASK_RUN_BEGIN_REFUSED" | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT" | "TASK_STUCK" | "TASK_STUCK_AFTER_RETURN" | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" | "STEP_TRANSACTION_ABORTED" | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT" | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
  | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED" | "ATTEMPT_LOST_WITH_WORKER" | "ATTEMPT_LOST_NOT_HELD_BY_WORKER"
  | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED" | "ATTEMPT_LOST_SEAT_DEFECT"
  | "ATTEMPT_LOST_SEAT_START_TIMED_OUT" | "ATTEMPT_LOST_SEAT_START_FAILED" | "ATTEMPT_LOST_BEFORE_BODY_START"
  | "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED" | "ATTEMPT_LOST_AFTER_BODY_RETURNED" | "ATTEMPT_LOST_CLIENT_DEFECT"
  | "NEIGHBOUR_BLOCKED_LOOP" | "NEIGHBOUR_STUCK" | "TASK_BLOCKED_EVENT_LOOP" | "RESULT_ENCODE_RAISED"
  | "WORKER_RESOLUTION_ERROR" | "RESULT_REFUSED_BY_VALUE_CODEC" | "RESULT_REFUSED_BY_DATABASE" | "TASK_CANCELLED"
  | "VALUE_TOO_LARGE_TO_RECORD" | "VALUE_TOO_LARGE_TO_PUBLISH" | "FAILED_BY_OPERATOR" | "FAILED_BY_RUN"
  | "STEP_INPUT_REFUSED" | "RUN_LIMIT_FULL" | "CHILD_DEPTH_LIMIT_REACHED" | "SIGNAL_WAIT_TIMED_OUT";
export type NodeEndCancel =
  | "TASK_RUN_CANCELLED_BY_OPERATOR" | "CANCELLED_BY_WORKFLOW_ENDING" | "STOPPED_BY_WORKFLOW_CODE" | "CANCELLED_BY_RUN"
  | "REFUSED_BY_RUN_LIMIT" | "CANCELLED_BY_OPERATOR" | "CANCELLED_BY_PARENT" | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED" | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED";
export type NodeEndDeadline =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT" | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED"
  | "WORKFLOW_RUN_DEADLINE_PASSED" | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type NodeEndReason =
  | BuiltInFailure<NodeEndFailure> | FailedOutcomeReturned | Cancelled<NodeEndCancel> | DeadlinePassed<NodeEndDeadline>;

// profile signal_wait_end
export type SignalWaitEndFailure = "SIGNAL_WAIT_TIMED_OUT";
export type SignalWaitEndCancel = "CANCELLED_BY_WORKFLOW_ENDING";
export type SignalWaitEndReason = BuiltInFailure<SignalWaitEndFailure> | Cancelled<SignalWaitEndCancel>;

export {};
