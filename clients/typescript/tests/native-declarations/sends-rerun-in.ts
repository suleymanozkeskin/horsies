// The generated declarations of the rerun-in functions of the `sends` area match the hand-kept ones, function by
// function (arguments and result), and type by type.

import type * as Generated from "../../bridge/index.js";
import type { InputDisposition } from "../../horsies/src/_catalog/send_in.ts";
import type {
  RerunAppliedRecord,
  RerunCommandRead,
  RerunCommandResultRecord,
  RerunInAddon,
  RerunInAnswerRecord,
  RerunInDecision,
  RerunInErrorCodeName,
  RerunInErrorDetail,
  RerunInErrorRecord,
  RerunInFacts,
  RerunInLineRecord,
  RerunInPreparation,
  RerunRefusedRecord,
} from "../../horsies/src/native/sends/rerun-in.ts";
import type { Mutual, SameFunction } from "./mutual.ts";

export const prepareRerunInMatches: SameFunction<typeof Generated.prepareRerunIn, RerunInAddon["prepareRerunIn"]> = true;
export const decideRerunInMatches: SameFunction<typeof Generated.decideRerunIn, RerunInAddon["decideRerunIn"]> = true;
export const rerunInAnswerMatches: SameFunction<typeof Generated.rerunInAnswer, RerunInAddon["rerunInAnswer"]> = true;
export const rerunInFailureMatches: SameFunction<typeof Generated.rerunInFailure, RerunInAddon["rerunInFailure"]> = true;
export const rerunInLineRecordMatches: SameFunction<typeof Generated.rerunInLineRecord, RerunInAddon["rerunInLineRecord"]> =
  true;

export const rerunCommandResultMatches: SameFunction<typeof Generated.rerunCommandResult, RerunInAddon["rerunCommandResult"]> =
  true;

export const codeMatches: Mutual<Generated.RerunInErrorCodeName, RerunInErrorCodeName> = true;
export const dispositionMatches: Mutual<Generated.InputDispositionName, InputDisposition> = true;
export const factsMatches: Mutual<Generated.RerunInFacts, RerunInFacts> = true;
export const refusedMatches: Mutual<Generated.RerunRefusedRecord, RerunRefusedRecord> = true;
export const appliedMatches: Mutual<Generated.RerunAppliedRecord, RerunAppliedRecord> = true;
export const detailMatches: Mutual<Generated.RerunInErrorDetail, RerunInErrorDetail> = true;
export const errorMatches: Mutual<Generated.RerunInErrorRecord, RerunInErrorRecord> = true;
export const preparationMatches: Mutual<Generated.RerunInPreparation, RerunInPreparation> = true;
export const decisionMatches: Mutual<Generated.RerunInDecision, RerunInDecision> = true;
export const answerMatches: Mutual<Generated.RerunInAnswerRecord, RerunInAnswerRecord> = true;
export const lineRecordMatches: Mutual<Generated.RerunInLineRecord, RerunInLineRecord> = true;
export const resultMatches: Mutual<Generated.RerunCommandResultRecord, RerunCommandResultRecord> = true;
export const readMatches: Mutual<Generated.RerunCommandRead, RerunCommandRead> = true;
