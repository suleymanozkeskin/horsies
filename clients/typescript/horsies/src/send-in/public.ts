// The public names of a send in a transaction that the caller owns and of the answers of commands. `src/index.ts`
// exports this module. The driver adapters of the caller's transaction have their own entries: `horsies/caller/pg`
// and `horsies/caller/postgres`.

export { AppDatabase } from "./app-databases.ts";

export type { CommandIdInvalid } from "./command-id.ts";

export { CommandReadErrorCode, TaskSendInErrorCode } from "../_catalog/send_in.ts";

export {
  type CallerTransactionAfter,
  type CommandAnswerUnreadable,
  type CommandReadError,
  type CommandReadErrorFields,
  type CommandReadFailed,
  type CommandReadHandleConnectFailed,
  type FoundInstallation,
  type LineAdvanceSeen,
  type LineStage,
  type RefusedCommandId,
  type SendInErrorFields,
  type SendInRetry,
  type TaskSendInAppDatabaseNotDeclared,
  type TaskSendInError,
  type TaskSendInHandleConnectFailed,
  type TaskSendInHorsiesSchemaMissing,
  type TaskSendInRefused,
  type TaskSendInReleaseLineMigrationFailed,
  type TaskSendInReleaseLineNewer,
  type TaskSendInReleaseLineNotRead,
  type TaskSendInReleaseLineNotYetAdvanced,
  type TaskSendInReleaseLineSuperseded,
  type TaskSendInRowRefused,
  type TaskSendInStatementFailed,
  type TaskSendInTransactionNotUsable,
  type TaskSendInTransactionOnOtherDatabase,
  type TransactionNotUsableReason,
} from "./errors.ts";

export type {
  AppTransaction,
  CommandApplied,
  CommandId,
  CommandNotRecorded,
  CommandPending,
  CommandRefused,
  CommandResult,
  CommandTypes,
  Queued,
  TaskEnqueued,
  TaskKeyConflict,
  TaskKeyReplayed,
  TaskRetentionClassNotRegistered,
  TaskSendApplied,
  TaskSendRefused,
} from "./types.ts";

export type {
  CallerColumn,
  CallerConnectionState,
  CallerQueryFailure,
  CallerRow,
  CallerStatement,
  CallerTransaction,
  CallerType,
  SqlStateOf,
  SqlText,
} from "../caller/caller.ts";
