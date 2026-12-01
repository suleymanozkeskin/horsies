// Values and fakes of the rerun unit tests: a command and a policy, a fake bridge that records its
// calls, and a core handle whose addon is never called.

import type { AppRerunAnswer, RegisteredTaskCodesArg } from "../../../horsies/src/native/facades/rerun.ts";
import { TaskId } from "../../../horsies/src/contract/ids.ts";
import type { NativeCoreHandle } from "../../../horsies/src/native/handle/addon.ts";
import { CoreHandle } from "../../../horsies/src/native/handle/core-handle.ts";
import type { TraceArgument } from "../../../horsies/src/native/values/records.ts";
import type { RerunBridge } from "../../../horsies/src/rerun/bridge.ts";
import type { RerunRequest } from "../../../horsies/src/rerun/parse.ts";
import type { RerunCommand, RerunEnqueuePolicy } from "../../../horsies/src/rerun/types.ts";

/** The task id of a canonical UUID text. */
export function taskIdOf(text: string): TaskId {
  const parsed = TaskId.parse(text);

  if (!parsed.ok) {
    throw new Error(`not a task id: ${text}`);
  }

  return parsed.value;
}

export const SOURCE_TASK_ID: TaskId = taskIdOf("01890a5d-ac96-774b-bcce-b302099a8057");
export const NEW_TASK_ID: TaskId = taskIdOf("01890a5d-ac96-774b-bcce-b302099a8058");

/** An unkeyed command with no deadline. */
export const COMMAND: RerunCommand = { sourceTaskId: SOURCE_TASK_ID, goodUntil: { kind: "none" } };

/** A policy that keeps the new task for 7 days and keeps its input, with a key window of one day. */
export const POLICY: RerunEnqueuePolicy = {
  retention: { kind: "period", days: 7 },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ days: 1 }),
};

/** The declared custom codes of an app that lists two tasks: `charge` declares `CARD_DECLINED`, `ping` declares none. */
export const CODES: RegisteredTaskCodesArg = {
  tasks: [
    { taskName: "charge", codes: ["CARD_DECLINED"] },
    { taskName: "ping", codes: [] },
  ],
};

/** The carrier of an active span. */
export const CARRIER: TraceArgument = {
  kind: "carrier",
  carrier: { traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" },
  traceIdHex: "0af7651916cd43dd8448eb211c80319c",
};

/** The calls that a fake bridge got, in order. */
export type BridgeCall = {
  readonly call: "rerunTask";
  readonly handle: CoreHandle;
  readonly request: RerunRequest;
  readonly trace: TraceArgument;
  readonly codes: RegisteredTaskCodesArg;
};

/** The answer of a fake bridge. */
export interface BridgeAnswers {
  readonly rerunTask: AppRerunAnswer;
}

/** A bridge that answers with `answers` and records each call in `calls`. */
export function fakeBridge(answers: BridgeAnswers): { readonly bridge: RerunBridge; readonly calls: BridgeCall[] } {
  const calls: BridgeCall[] = [];

  return {
    calls,
    bridge: {
      rerunTask: async (handle, request, trace, codes) => {
        calls.push({ call: "rerunTask", handle, request, trace, codes });

        return answers.rerunTask;
      },
    },
  };
}

/** The answer of a bridge that writes a new task. */
export const ENQUEUED_ANSWERS: BridgeAnswers = {
  rerunTask: {
    kind: "done",
    outcome: {
      kind: "enqueued",
      newTaskId: NEW_TASK_ID,
      sourceTaskId: SOURCE_TASK_ID,
      rerunRootTaskId: SOURCE_TASK_ID,
    },
  },
};

/** A core handle whose addon methods are never called. */
export function unusedCoreHandle(): CoreHandle {
  const unused = (): never => {
    throw new Error("the core handle of a fake bridge is not called");
  };

  const native: NativeCoreHandle = {
    manifestVersion: unused,
    withInstallCoverage: unused,
    close: unused,
    pingDatabase: unused,
    installSchema: unused,
    schemaStatus: unused,
  };

  return new CoreHandle(native);
}
