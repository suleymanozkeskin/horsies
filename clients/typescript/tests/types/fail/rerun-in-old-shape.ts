// expect: TS2305 at 5
// `app.rerunTaskIn` answers `Queued` with the errors of `RerunInError`, as `app.sendIn` does with `TaskSendInError`: the
// old error union `CallerRerunError` is gone.

import type { CallerRerunError } from "../../../horsies/src/index.ts";

export type Old = CallerRerunError;
