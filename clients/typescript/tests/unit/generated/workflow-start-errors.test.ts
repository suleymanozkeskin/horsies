import { describe, expect, test } from "bun:test";

import { runStartCoreErrorFromNative } from "../../../horsies/src/_catalog/workflow_start_errors.ts";
import { CONNECTION_FAILURE, expectConverted, NO_CAUSE, WORKFLOW_ID } from "./support/catalog-errors.ts";

const MESSAGE = "the start failed";

const WORKFLOW_NAME = "fulfil_order";

describe("runStartCoreErrorFromNative", () => {
  test("RunStartValidationFailed", () => {
    const value = runStartCoreErrorFromNative({
      class: "RunStartValidationFailed",
      slots: {
        message: MESSAGE,
        workflow_name: WORKFLOW_NAME,
        workflow_id: WORKFLOW_ID,
        cause: NO_CAUSE,
      },
    });

    expectConverted(value, {
      shown: {
        kind: "validationFailed",
        code: "VALIDATION_FAILED",
        retryable: false,
        workflowName: WORKFLOW_NAME,
        workflowId: WORKFLOW_ID,
      },
      hidden: ["message", "cause"],
      message: MESSAGE,
      cause: NO_CAUSE,
    });
  });

  test("RunStartIdConflict names the other workflow", () => {
    const value = runStartCoreErrorFromNative({
      class: "RunStartIdConflict",
      slots: {
        message: MESSAGE,
        workflow_name: WORKFLOW_NAME,
        workflow_id: WORKFLOW_ID,
        existing_workflow_name: "refund_order",
      },
    });

    expectConverted(value, {
      shown: {
        kind: "idConflict",
        code: "WORKFLOW_ID_CONFLICT",
        retryable: false,
        workflowName: WORKFLOW_NAME,
        workflowId: WORKFLOW_ID,
        existingWorkflowName: "refund_order",
      },
      hidden: ["message"],
      message: MESSAGE,
      cause: null,
    });
  });

  test("RunStartCommandConflict", () => {
    const value = runStartCoreErrorFromNative({
      class: "RunStartCommandConflict",
      slots: { message: MESSAGE, workflow_name: WORKFLOW_NAME, workflow_id: WORKFLOW_ID },
    });

    expectConverted(value, {
      shown: {
        kind: "commandConflict",
        code: "WORKFLOW_COMMAND_CONFLICT",
        retryable: false,
        workflowName: WORKFLOW_NAME,
        workflowId: WORKFLOW_ID,
      },
      hidden: ["message"],
      message: MESSAGE,
      cause: null,
    });
  });

  test("RunStartEnqueueFailed", () => {
    const value = runStartCoreErrorFromNative({
      class: "RunStartEnqueueFailed",
      slots: {
        message: MESSAGE,
        retryable: true,
        workflow_name: WORKFLOW_NAME,
        workflow_id: WORKFLOW_ID,
        cause: CONNECTION_FAILURE,
      },
    });

    expectConverted(value, {
      shown: {
        kind: "enqueueFailed",
        code: "ENQUEUE_FAILED",
        retryable: true,
        workflowName: WORKFLOW_NAME,
        workflowId: WORKFLOW_ID,
      },
      hidden: ["message", "cause"],
      message: MESSAGE,
      cause: CONNECTION_FAILURE,
    });
  });

  test("the class that only a blocking form gives is not a class of this build", () => {
    expect(() =>
      runStartCoreErrorFromNative(
        JSON.parse('{"class":"RunStartAsyncContext","slots":{"message":"m"}}'),
      ),
    ).toThrow("runStartCoreErrorFromNative: unknown class name RunStartAsyncContext");
  });
});
