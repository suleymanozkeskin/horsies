// The generated declarations of the send-in functions of the `sends` area match the hand-kept ones, function by
// function (arguments and result), and type by type.

import type * as Generated from "../../bridge/index.js";
import type {
  AppDatabasesCheck,
  CommandRead,
  CommandReadErrorCodeName,
  CommandReadErrorDetail,
  CommandResultRecord,
  FoundInstallationRecord,
  LineAdvanceSeenRecord,
  ReleaseLineStageRecord,
  SendInAddon,
  SendInAnswerRecord,
  SendInErrorDetail,
  SendInErrorRecord,
  SendInLineRecord,
  SendInPreparation,
  SendInRecheckRecord,
  SendInRetryName,
  SqlStateRecord,
  TaskSendAppliedRecord,
  TaskSendInErrorCodeName,
  TaskSendRefusedRecord,
  TransactionAfterName,
} from "../../horsies/src/native/sends/send-in.ts";
import type { Mutual, SameFunction } from "./mutual.ts";

export const prepareSendInMatches: SameFunction<typeof Generated.prepareSendIn, SendInAddon["prepareSendIn"]> = true;
export const sendInAnswerMatches: SameFunction<typeof Generated.sendInAnswer, SendInAddon["sendInAnswer"]> = true;
export const sendInFailureMatches: SameFunction<typeof Generated.sendInFailure, SendInAddon["sendInFailure"]> = true;
export const sendInRecheckMatches: SameFunction<typeof Generated.sendInRecheck, SendInAddon["sendInRecheck"]> = true;
export const sendInLineRecordMatches: SameFunction<typeof Generated.sendInLineRecord, SendInAddon["sendInLineRecord"]> = true;
export const commandResultMatches: SameFunction<typeof Generated.commandResult, SendInAddon["commandResult"]> = true;

export const checkAppDatabasesMatches: SameFunction<typeof Generated.checkAppDatabases, SendInAddon["checkAppDatabases"]> =
  true;


export const transactionAfterMatches: Mutual<Generated.TransactionAfterName, TransactionAfterName> = true;
export const retryMatches: Mutual<Generated.SendInRetryName, SendInRetryName> = true;
export const sendCodeMatches: Mutual<Generated.TaskSendInErrorCodeName, TaskSendInErrorCodeName> = true;
export const readCodeMatches: Mutual<Generated.CommandReadErrorCodeName, CommandReadErrorCodeName> = true;
export const appDatabasesCheckMatches: Mutual<Generated.AppDatabasesCheck, AppDatabasesCheck> = true;
export const stageMatches: Mutual<Generated.ReleaseLineStageRecord, ReleaseLineStageRecord> = true;
export const seenMatches: Mutual<Generated.LineAdvanceSeenRecord, LineAdvanceSeenRecord> = true;
export const foundMatches: Mutual<Generated.FoundInstallationRecord, FoundInstallationRecord> = true;
export const sqlStateMatches: Mutual<Generated.SqlStateRecord, SqlStateRecord> = true;
export const refusedMatches: Mutual<Generated.TaskSendRefusedRecord, TaskSendRefusedRecord> = true;
export const appliedMatches: Mutual<Generated.TaskSendAppliedRecord, TaskSendAppliedRecord> = true;
export const detailMatches: Mutual<Generated.SendInErrorDetail, SendInErrorDetail> = true;
export const errorMatches: Mutual<Generated.SendInErrorRecord, SendInErrorRecord> = true;
export const preparationMatches: Mutual<Generated.SendInPreparation, SendInPreparation> = true;
export const answerMatches: Mutual<Generated.SendInAnswerRecord, SendInAnswerRecord> = true;
export const recheckMatches: Mutual<Generated.SendInRecheckRecord, SendInRecheckRecord> = true;
export const lineRecordMatches: Mutual<Generated.SendInLineRecord, SendInLineRecord> = true;
export const resultMatches: Mutual<Generated.CommandResultRecord, CommandResultRecord> = true;
export const readErrorMatches: Mutual<Generated.CommandReadErrorDetail, CommandReadErrorDetail> = true;
export const readMatches: Mutual<Generated.CommandRead, CommandRead> = true;
