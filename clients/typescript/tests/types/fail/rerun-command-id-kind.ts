// expect: TS2322 at 13, TS2322 at 14, TS2322 at 15
// The command id of a rerun and the command id of a task send are distinct types: one is not taken where the other is
// due, and a refused rerun id is never an applied one.

import type { CommandId, RerunCommandId, RerunRefused, TaskSendApplied, TaskSendRefused } from "../../../horsies/src/index.ts";

type SendId = CommandId<TaskSendApplied<null, string>, TaskSendRefused>;

declare const sendId: SendId;
declare const rerunId: RerunCommandId;
declare const refusedRerunId: CommandId<never, RerunRefused>;

export const asRerun: RerunCommandId = sendId;
export const asSend: SendId = rerunId;
export const asSendOfRefused: CommandId<never, TaskSendRefused> = refusedRerunId;
