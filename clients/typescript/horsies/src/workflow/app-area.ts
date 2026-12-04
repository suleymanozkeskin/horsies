// The workflows area of the app: `app.start`, `app.resendStart` and `app.workflowHandle`. The app hub builds the area
// with the core of its thread and the app's workflows, and puts the three members on the app.

import type { SendableInput } from "../contract/schema.ts";
import type { WorkflowId } from "../contract/ids.ts";
import type { ParameterSchemas } from "../contract/schema.ts";
import type { Result } from "../wire/result.ts";
import type { GraphWorkflowBuilder } from "./define.ts";
import { type WorkflowHandle, type WorkflowHandleById, workflowHandleByIdOf } from "./handle.ts";
import type { BuildReturn } from "./node.ts";
import { resendStart, type StartContext, type StartOptions, startWorkflow } from "./start.ts";
import type { RetryableStartError, WorkflowStartError } from "./start-error.ts";

/** The members of the workflows area. */
export interface WorkflowArea {
  start<P extends ParameterSchemas, R extends BuildReturn>(
    workflow: GraphWorkflowBuilder<P, R>,
    parameters: NoInfer<SendableInput<P>>,
    options?: StartOptions,
  ): Promise<Result<WorkflowHandle<R>, WorkflowStartError<R>>>;
  resendStart<R extends BuildReturn>(
    error: RetryableStartError<R>,
  ): Promise<Result<WorkflowHandle<R>, WorkflowStartError<R>>>;
  workflowHandle<P extends ParameterSchemas, R extends BuildReturn>(
    workflow: GraphWorkflowBuilder<P, R>,
    workflowId: WorkflowId,
  ): WorkflowHandleById<R>;
}

/** The workflows area over `context`. Pure. */
export function createWorkflowArea(context: StartContext): WorkflowArea {
  return Object.freeze({
    start: async <P extends ParameterSchemas, R extends BuildReturn>(
      workflow: GraphWorkflowBuilder<P, R>,
      parameters: NoInfer<SendableInput<P>>,
      options: StartOptions = {},
    ) => startWorkflow<R>(context, workflow, Object(parameters), options),
    resendStart: async <R extends BuildReturn>(error: RetryableStartError<R>) => resendStart<R>(context, error),
    workflowHandle: <P extends ParameterSchemas, R extends BuildReturn>(
      workflow: GraphWorkflowBuilder<P, R>,
      workflowId: WorkflowId,
    ) =>
      workflowHandleByIdOf<R>({
        core: context.core,
        registry: context.registry,
        workflow,
        workflowId,
        targets: new Map(),
      }),
  });
}
