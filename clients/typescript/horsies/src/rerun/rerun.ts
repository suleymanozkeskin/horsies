// The rerun in the app's transaction. The core builds each statement and decides each outcome; this module parses the
// request, passes the carrier of the caller's active context, and maps the answers to the public values. A rerun opens
// no span. The rerun in the caller's transaction is `rerun-in.ts`.

import { unreachable } from "../native/call/never.ts";
import type { RegisteredTaskCodesArg } from "../native/facades/rerun.ts";
import type { CoreHandle } from "../native/handle/core-handle.ts";
import type { TraceArgument } from "../native/values/records.ts";
import type { Result } from "../wire/result.ts";
import { err, ok } from "../wire/result.ts";
import type { RerunBridge } from "./bridge.ts";
import { appRerunError, rerunOutcome } from "./convert.ts";
import type { RerunError } from "./errors.ts";
import { parseRerunRequest } from "./parse.ts";
import type { RerunCommand, RerunOutcome, RerunEnqueuePolicy } from "./types.ts";

/** The outcome of a rerun in the app's transaction. */
export type AppRerunResult = Result<RerunOutcome, RerunError>;

/**
 * Rerun `command` in a transaction of `handle`, and commit it. The new task stores `trace`. `codes` are the declared
 * custom codes of the app's listed tasks: the core checks the stored retry list of the source against them. A refused
 * command or policy answers before any call.
 */
export async function rerunInApp(
  bridge: RerunBridge,
  handle: CoreHandle,
  trace: TraceArgument,
  codes: RegisteredTaskCodesArg,
  command: RerunCommand,
  policy: RerunEnqueuePolicy,
): Promise<AppRerunResult> {
  const request = parseRerunRequest(command, policy);

  if (!request.ok) {
    return request;
  }

  const answer = await bridge.rerunTask(handle, request.value, trace, codes);

  switch (answer.kind) {
    case "done":
      return ok(rerunOutcome(answer.outcome));
    case "failed":
      return err(appRerunError(answer.error));
    case "seatRelayFull":
      return err(answer.error);
    default:
      return unreachable(answer);
  }
}
