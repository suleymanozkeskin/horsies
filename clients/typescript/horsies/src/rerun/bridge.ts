// The rerun function of the addon behind one interface: the flow of `rerun.ts` calls it, and a unit
// test gives a fake. Each call goes through the call wrapper, so a thrown envelope is its error and a
// throw of the call itself is a defect.

import { nativeValueAsync } from "../native/call/envelope.ts";
import { rerunAddon } from "../native/facades/rerun.ts";
import type { AppRerunAnswer, RegisteredTaskCodesArg } from "../native/facades/rerun.ts";
import type { CoreHandle } from "../native/handle/core-handle.ts";
import type { TraceArgument } from "../native/values/records.ts";
import type { SeatRelayFullOutcome } from "../seats/relay-full.ts";
import type { RerunRequest } from "./parse.ts";

/** The rerun function of the addon, with its envelope read. */
export interface RerunBridge {
  /** The rerun in a transaction of `handle`; in a seat isolate, `seatRelayFull` when the relay sent nothing. */
  rerunTask(
    handle: CoreHandle,
    request: RerunRequest,
    trace: TraceArgument,
    codes: RegisteredTaskCodesArg,
  ): Promise<AppRerunAnswer | SeatRelayFullOutcome>;
}

/**
 * The rerun function of the loaded addon. It takes the addon before the call wrapper, so a
 * failed load throws its own error (`RuntimeStartFailed`, `AddonOutsideMainThread`), not a defect of the
 * call.
 */
export const addonRerunBridge: RerunBridge = {
  rerunTask: async (
    handle: CoreHandle,
    request: RerunRequest,
    trace: TraceArgument,
    codes: RegisteredTaskCodesArg,
  ): Promise<AppRerunAnswer> => {
    const addon = rerunAddon();

    return nativeValueAsync("rerunTask", () =>
      addon.rerunTask(handle.native, request.command, request.policy, trace, codes),
    );
  },
};
