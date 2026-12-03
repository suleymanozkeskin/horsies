// The public names of the rerun. `src/index.ts` exports this module. The driver adapters of a transaction that the
// caller owns have their own entries: `horsies/caller/pg` (`src/caller/pg.ts`) and `horsies/caller/postgres`
// (`src/caller/postgres.ts`).

export type {
  RerunApplied,
  RerunCommand,
  RerunCommandId,
  RerunDeadline,
  RerunEnqueued,
  RerunInputChoice,
  RerunInputCorrupt,
  RerunInputUnavailable,
  RerunKeyConflict,
  RerunKeyReplay,
  RerunNotEligible,
  RerunNotEligibleReason,
  RerunOutcome,
  RerunEnqueuePolicy,
  RerunRefused,
  RerunRetention,
  RerunSourceAbsent,
  RerunSourceCorrupt,
  RerunSourceLive,
} from "./types.ts";

export type {
  RerunIdempotencyKeyRefused,
  RerunClassNotRegistered,
  RerunClientFamily,
  RerunClientFamilyMismatch,
  RerunConnectFailed,
  RerunContractViolation,
  RerunError,
  RerunFamilyCheckFailed,
  RerunValidationFailed,
  RerunInvalidCommand,
  RerunInvalidPolicy,
  RerunRequestRefused,
  RerunRetryCodeNotDeclared,
  RerunStatementFailed,
  RerunStatementOutcome,
  RerunStepRefused,
  RerunStoredFamily,
  RerunTaskNotRegistered,
  RerunUnknownStoredFamily,
} from "./errors.ts";


export type { CoreFailure } from "../_catalog/error_detail.ts";

export type { TaskAbsenceReason } from "../_catalog/history.ts";

export { RerunErrorCode } from "../_catalog/history.ts";

export type {
  RefusedRerunCommandId,
  RerunInAppDatabaseNotDeclared,
  RerunInClientFamilyMismatch,
  RerunInError,
  RerunInErrorFields,
  RerunInHandleConnectFailed,
  RerunInHorsiesSchemaMissing,
  RerunInIdempotencyKeyRefused,
  RerunInRefused,
  RerunInReleaseLineMigrationFailed,
  RerunInReleaseLineNewer,
  RerunInReleaseLineNotRead,
  RerunInReleaseLineNotYetAdvanced,
  RerunInReleaseLineSuperseded,
  RerunInRetryCodeNotDeclared,
  RerunInRowRefused,
  RerunInStatementFailed,
  RerunInTaskNotRegistered,
  RerunInTransactionNotUsable,
  RerunInTransactionOnOtherDatabase,
  RerunInUnknownStoredFamily,
} from "./rerun-in-errors.ts";

export { ClientFamily, InputDisposition, RerunInErrorCode } from "../_catalog/send_in.ts";
