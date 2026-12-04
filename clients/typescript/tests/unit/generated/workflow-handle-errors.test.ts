import { describe, expect, test } from "bun:test";

import { handleCoreErrorFromNative } from "../../../horsies/src/_catalog/workflow_handle_errors.ts";
import {
  CONNECTION_FAILURE,
  CONTRACT_VIOLATION,
  expectConverted,
  SERVER_FAILURE,
  WORKFLOW_ID,
} from "./support/catalog-errors.ts";

const MESSAGE = "the workflow call failed";

describe("handleCoreErrorFromNative", () => {
  test("RunHandleNotFound", () => {
    const value = handleCoreErrorFromNative({
      class: "RunHandleNotFound",
      slots: { message: MESSAGE, run_id: WORKFLOW_ID },
    });

    expectConverted(value, {
      shown: { kind: "notFound", code: "RUN_NOT_FOUND", retryable: false, runId: WORKFLOW_ID },
      hidden: ["message"],
      message: MESSAGE,
      cause: null,
    });
  });

  test("RunHandleDatabaseOperationFailed", () => {
    const value = handleCoreErrorFromNative({
      class: "RunHandleDatabaseOperationFailed",
      slots: {
        message: MESSAGE,
        retryable: true,
        run_id: WORKFLOW_ID,
        cause: CONNECTION_FAILURE,
      },
    });

    expectConverted(value, {
      shown: { kind: "databaseOperationFailed", code: "DATABASE_OPERATION_FAILED", retryable: true, runId: WORKFLOW_ID },
      hidden: ["message", "cause"],
      message: MESSAGE,
      cause: CONNECTION_FAILURE,
    });
  });

  test("RunHandleStoredDataInvalid", () => {
    const value = handleCoreErrorFromNative({
      class: "RunHandleStoredDataInvalid",
      slots: { message: MESSAGE, run_id: WORKFLOW_ID, cause: CONTRACT_VIOLATION },
    });

    expectConverted(value, {
      shown: { kind: "storedDataInvalid", code: "STORED_DATA_INVALID", retryable: false, runId: WORKFLOW_ID },
      hidden: ["message", "cause"],
      message: MESSAGE,
      cause: CONTRACT_VIOLATION,
    });
  });

  test("RunHandleResumeRecoveryFailed", () => {
    const value = handleCoreErrorFromNative({
      class: "RunHandleResumeRecoveryFailed",
      slots: { message: MESSAGE, run_id: WORKFLOW_ID, cause: SERVER_FAILURE },
    });

    expectConverted(value, {
      shown: { kind: "resumeRecoveryFailed", code: "RESUME_RECOVERY_FAILED", retryable: false, runId: WORKFLOW_ID },
      hidden: ["message", "cause"],
      message: MESSAGE,
      cause: SERVER_FAILURE,
    });
  });

  test("the class that only a blocking form gives is not a class of this build", () => {
    expect(() =>
      handleCoreErrorFromNative(JSON.parse('{"class":"RunHandleAsyncContext","slots":{}}')),
    ).toThrow("handleCoreErrorFromNative: unknown class name RunHandleAsyncContext");
  });
});
