// expect: TS2741 at 12
// A command id is made only by the package (`app.sendIn`, `app.parseCommandId`): a plain object with the text of a
// UUIDv7 is not one, so `app.commandResult` takes no forged value.

import type { CommandId, TaskSendApplied, TaskSendRefused } from "../../../horsies/src/send-in/types.ts";

const forged = {
  text: "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a60",
  toString: (): string => "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a60",
};

export const commandId: CommandId<TaskSendApplied<null, string>, TaskSendRefused> = forged;
