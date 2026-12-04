// The graph workflows area of the app: `app.start`, `app.resendStart` and `app.graphWorkflowHandle`. The app hub
// builds the area with the core of its thread and the app's graph workflow builders, and puts the three members on the
// app.

import type { SendableInput } from "../contract/schema.ts";
import type { RunId } from "../contract/ids.ts";
import type { ParameterSchemas } from "../contract/schema.ts";
import type { Result } from "../wire/result.ts";
import type { GraphWorkflowBuilder } from "./define.ts";
import { type GraphWorkflowHandle, type GraphWorkflowHandleById, graphWorkflowHandleByIdOf } from "./handle.ts";
import type { BuildReturn } from "./node.ts";
import { resendStart, type StartContext, type StartOptions, startWorkflow } from "./start.ts";
import type { RetryableStartError, WorkflowStartError } from "./start-error.ts";

/** The members of the graph workflows area. */
export interface GraphWorkflowArea {
  start<P extends ParameterSchemas, R extends BuildReturn>(
    builder: GraphWorkflowBuilder<P, R>,
    inputs: NoInfer<SendableInput<P>>,
    options?: StartOptions,
  ): Promise<Result<GraphWorkflowHandle<R>, WorkflowStartError<R>>>;
  resendStart<R extends BuildReturn>(
    error: RetryableStartError<R>,
  ): Promise<Result<GraphWorkflowHandle<R>, WorkflowStartError<R>>>;
  graphWorkflowHandle<P extends ParameterSchemas, R extends BuildReturn>(
    builder: GraphWorkflowBuilder<P, R>,
    runId: RunId,
  ): GraphWorkflowHandleById<R>;
}

/** The graph workflows area over `context`. Pure. */
export function createGraphWorkflowArea(context: StartContext): GraphWorkflowArea {
  return Object.freeze({
    start: async <P extends ParameterSchemas, R extends BuildReturn>(
      builder: GraphWorkflowBuilder<P, R>,
      inputs: NoInfer<SendableInput<P>>,
      options: StartOptions = {},
    ) => startWorkflow<R>(context, builder, Object(inputs), options),
    resendStart: async <R extends BuildReturn>(error: RetryableStartError<R>) => resendStart<R>(context, error),
    graphWorkflowHandle: <P extends ParameterSchemas, R extends BuildReturn>(
      builder: GraphWorkflowBuilder<P, R>,
      runId: RunId,
    ) =>
      graphWorkflowHandleByIdOf<R>({
        core: context.core,
        registry: context.registry,
        workflow: builder,
        runId,
        targets: new Map(),
      }),
  });
}
