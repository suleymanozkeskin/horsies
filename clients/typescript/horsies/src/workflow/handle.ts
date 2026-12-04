// The handle of a graph workflow run: its state, its result (`get`), the result of one node (`resultFor`), the results
// and the nodes, and pause, resume and cancel. Built by a start, by `resendStart`, or by `app.graphWorkflowHandle` from
// a stored run id; it does no I/O until a call.
//
// Every stored text that a read gives passed the core's strict JSON check in the addon; the codec reader then decodes
// it with the types of the handle. `get` reads open custom codes (a workflow holds the codes of many tasks); `resultFor`
// reads one node with that node's contract. `get` of a workflow with no `outputType` reads the plain envelope as
// `NoGraphOutput` (`ok` null) or the stored error.

import { WorkflowNodeStatus } from "../_catalog/status.ts";
import { ContractCode, OperationalCode, OutcomeCode, RetrievalCode } from "../_catalog/task_codes.ts";
import type { HandleCoreError } from "../_catalog/workflow_handle_errors.ts";
import { jsonTextCheckedByCore } from "../codec/json-text.ts";
import { readStoredError } from "../codec/envelope.ts";
import type { JsonValue } from "../codec/json-value.ts";
import { readTree, type TreeValue } from "../codec/number-text.ts";
import { decodeEnvelope, decodeEnvelopeNode } from "../codec/reader.ts";
import { refusalText, ROOT_PATH } from "../codec/refusal.ts";
import { readSubWorkflow } from "../codec/sub-workflow.ts";
import type { Execution } from "../_catalog/monitoring_models.ts";
import type { TaskContract, ContextUse } from "../contract/define-task.ts";
import type { RunId } from "../contract/ids.ts";
import type { OutputSchema, ParameterSchemas, SchemaValue } from "../contract/schema.ts";
import type { CheckedText, StoredNodeRecord, StoredTextFact, WorkflowWaitRead } from "../native/workflows/addon.ts";
import { seatRelayFullRead } from "../read/errors.ts";
import type { GetOptions, ReadForm } from "../read/handle.ts";
import { instantOfMicros, type Recorded } from "../read/info.ts";
import { JSON_KIND } from "../wire/kinds.ts";
import { err, ok, type Result } from "../wire/result.ts";
import type { SubWorkflowSummary, TaskOutcome, WorkflowStatus } from "../wire/task-error.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { WorkflowCore } from "./core.ts";
import {
  handleErrorOfRaw,
  readErrorOfHandle,
  storedDataInvalid,
  type WorkflowHandleError,
  type GraphWorkflowReadError,
  workflowNotFound,
  workflowWait,
} from "./handle-error.ts";
import { isGraphWorkflowBuilder, type GraphWorkflowBuilder } from "./define.ts";
import type { NodeTarget } from "./node-checks.ts";
import type { BuildReturn, GraphWorkflowOutput, NodeById, NodeCode, NodeOutput, ReturnedNodes } from "./node.ts";
import { nodeTargetForm, type WorkflowRegistry, workflowResultForm } from "./registry.ts";

/** The stored result of one node read with no type: its outcome with open codes, or why it does not read. */
export type NodeResult =
  | { readonly kind: "outcome"; readonly outcome: TaskOutcome<JsonValue, string> }
  | { readonly kind: "unreadable"; readonly cause: string };

/** One node of a graph workflow run. */
export interface GraphNodeInfo {
  /** The node id; a node stored without one has none. */
  readonly nodeId: Recorded<string>;
  readonly index: number;
  /** The task name, or the builder name of the child run. */
  readonly name: string;
  readonly status: WorkflowNodeStatus;
  readonly result: Recorded<NodeResult>;
  readonly startedAt: Recorded<Temporal.Instant>;
  readonly completedAt: Recorded<Temporal.Instant>;
  /** The run id of the child run of a child graph node. */
  readonly childRunId: Recorded<string>;
  /** The summary of the ended child run of a child graph node. */
  readonly childRunSummary: Recorded<SubWorkflowSummary>;
}

/** The handle operations that every handle has. */
export interface GraphWorkflowHandleBase<R extends BuildReturn> {
  /** The run id. */
  readonly runId: RunId;
  /** The state of the run. */
  state(): Promise<Result<WorkflowStatus, WorkflowHandleError>>;
  /**
   * The workflow's outcome, waiting while it runs, up to `waitMs`. The custom code is open. The success value is the
   * output node's value, or `NoGraphOutput` for a workflow with no `outputType`.
   */
  get(options?: GetOptions): Promise<Result<TaskOutcome<GraphWorkflowOutput<R>, string>, GraphWorkflowReadError>>;
  /** The stored result of each node that has one, by node id. */
  results(): Promise<Result<ReadonlyMap<string, NodeResult>, WorkflowHandleError>>;
  /** Every node, in index order. */
  nodes(): Promise<Result<readonly GraphNodeInfo[], WorkflowHandleError>>;
  /** Pause an ACTIVE workflow. `true`: it paused. `false`: it is not ACTIVE, no change. */
  pause(): Promise<Result<boolean, WorkflowHandleError>>;
  /** Resume a PAUSED workflow. `true`: it resumed. `false`: it is not PAUSED, no change. */
  resume(): Promise<Result<boolean, WorkflowHandleError>>;
  /** Cancel the workflow and its descendants. */
  cancel(): Promise<Result<void, WorkflowHandleError>>;
}

/** The handle of a started graph workflow run: `resultFor` takes the node id of a node of the returned object. */
export interface GraphWorkflowHandle<R extends BuildReturn> extends GraphWorkflowHandleBase<R> {
  /** The outcome of one node, typed by its contract. Not a wait. */
  resultFor<const Id extends ReturnedNodes<R>["nodeId"]>(
    nodeId: Id,
  ): Promise<
    Result<
      TaskOutcome<NodeOutput<NodeById<ReturnedNodes<R>, Id>>, NodeCode<NodeById<ReturnedNodes<R>, Id>>>,
      GraphWorkflowReadError
    >
  >;
}

/**
 * The handle of a stored run id: it has no build, so `resultFor` takes what the node runs: a task contract, or the
 * builder of a child graph node (read with the builder's declared output, or as `NoGraphOutput` for a builder with no
 * `outputType`, and open custom codes; the app lists the builder, else `noTypeAvailable`).
 */
export interface GraphWorkflowHandleById<R extends BuildReturn> extends GraphWorkflowHandleBase<R> {
  /** The outcome of the task node `nodeId`, read with the output type and the codes of `contract`. Not a wait. */
  resultFor<
    P extends ParameterSchemas,
    O extends OutputSchema,
    E extends string,
    X extends Execution,
    C extends ContextUse,
  >(
    nodeId: string,
    contract: TaskContract<P, O, E, X, C>,
  ): Promise<Result<TaskOutcome<SchemaValue<O>, E>, GraphWorkflowReadError>>;
  /**
   * The outcome of the child graph node `nodeId`, read with the declared output of `builder`, the builder of its
   * child run (`NoGraphOutput` for a builder with no `outputType`). Not a wait.
   */
  resultFor<P extends ParameterSchemas, C extends BuildReturn>(
    nodeId: string,
    builder: GraphWorkflowBuilder<P, C>,
  ): Promise<Result<TaskOutcome<GraphWorkflowOutput<C>, string>, GraphWorkflowReadError>>;
}

/** What a handle reads with: the core, the app's builders, the builder of the run, and the nodes of its build. */
export type HandleFacts = {
  readonly core: WorkflowCore;
  readonly registry: WorkflowRegistry;
  readonly workflow: object;
  readonly runId: RunId;
  /** What each node id runs: the nodes of the build that started the workflow; empty for a handle by id. */
  readonly targets: ReadonlyMap<string, NodeTarget>;
};

type ReadOutcome = Result<TaskOutcome<unknown, string>, GraphWorkflowReadError>;

const WORKFLOW_PAUSED_MESSAGE = "workflow is paused awaiting intervention";

/** A handle of a started graph workflow run. Pure. */
export function graphWorkflowHandleOf<R extends BuildReturn>(facts: HandleFacts): GraphWorkflowHandle<R> {
  const base = handleBase<R>(facts);

  return Object.freeze({
    ...base,
    resultFor: async (nodeId: string) => {
      const target = facts.targets.get(nodeId);

      // SAFETY: the reader decodes with the node's contract: its output type and its codes are the node's types.
      return (
        target === undefined ? err(nodeNotFound()) : targetOutcome(facts, nodeId, target)
      ) as never;
    },
  });
}

/** A handle of a stored run id. Pure. */
export function graphWorkflowHandleByIdOf<R extends BuildReturn>(facts: HandleFacts): GraphWorkflowHandleById<R> {
  return Object.freeze({
    ...handleBase<R>(facts),
    resultFor: async (nodeId: string, contract: object) =>
      // SAFETY: the reader decodes with what `contract` declares: its output type and its codes are the result's types.
      (await targetOutcome(facts, nodeId, targetOf(contract))) as never,
  });
}

function handleBase<R extends BuildReturn>(facts: HandleFacts): GraphWorkflowHandleBase<R> {
  const id = facts.runId;

  return {
    runId: id,
    state: async () => {
      const read = await facts.core.status(id);

      switch (read.kind) {
        case "status":
          return ok(read.status);
        case "failed":
          return err(handleErrorOfRaw(read.error));
        case "seatRelayFull":
          return err(read.error);
        default:
          return unreachable(read, "status");
      }
    },
    // SAFETY: the reader decodes with the result form of the workflow, whose value type is `GraphWorkflowOutput<R>`.
    get: async (options: GetOptions = {}) => (await workflowOutcome(facts, options)) as never,
    results: async () => nodeResults(facts),
    nodes: async () => nodeInfos(facts),
    pause: async () => changed(await facts.core.pause(id)),
    resume: async () => changed(await facts.core.resume(id)),
    cancel: async () => {
      const done = await facts.core.cancel(id);

      switch (done.kind) {
        case "done":
          return ok(undefined);
        case "failed":
          return err(handleErrorOfRaw(done.error));
        case "seatRelayFull":
          return err(done.error);
        default:
          return unreachable(done, "cancel");
      }
    },
  };
}

function changed(read: Awaited<ReturnType<WorkflowCore["pause"]>>): Result<boolean, WorkflowHandleError> {
  switch (read.kind) {
    case "changed":
      return ok(read.changed);
    case "failed":
      return err(handleErrorOfRaw(read.error));
    case "seatRelayFull":
      return err(read.error);
    default:
      return unreachable(read, "changed");
  }
}

/**
 * `get`: the wait, then the outcome of the ended workflow. `invalidInput`, `noTypeAvailable` and `waitInsideTask` are
 * decided before any statement.
 */
async function workflowOutcome(facts: HandleFacts, options: GetOptions): Promise<ReadOutcome> {
  const wait = workflowWait(options.waitMs);

  if (!wait.ok) {
    return wait;
  }

  const result = workflowResultForm(facts.workflow, facts.registry);

  switch (result.kind) {
    case "builderNotListed":
      return err(notListedError(result.builderName));
    case "form":
      break;
    default:
      return unreachable(result, "workflowOutcome");
  }

  if ((await facts.core.processRole()) === "RUNS_TASK_BODIES") {
    return err(Object.freeze({ kind: "waitInsideTask", code: RetrievalCode.WAIT_INSIDE_TASK }));
  }

  const read = await facts.core.waitEnd(facts.runId, wait.value);

  return endOutcome(read, result.form);
}

/** The outcome of one node of the build: the read with its form, or `noTypeAvailable` at once, with no read. */
async function targetOutcome(facts: HandleFacts, nodeId: string, target: NodeTarget): Promise<ReadOutcome> {
  const output = nodeTargetForm(target, facts.registry);

  switch (output.kind) {
    case "form":
      return nodeOutcome(facts, nodeId, output.form);
    case "builderNotListed":
      return err(notListedError(output.builderName));
    default:
      return unreachable(output, "targetOutcome");
  }
}

/** What a node of a handle by id runs: the builder of a child graph node, else a task contract. Pure. */
function targetOf(contract: object): NodeTarget {
  return isGraphWorkflowBuilder(contract)
    ? Object.freeze({ kind: "graphWorkflow", builder: contract })
    : Object.freeze({ kind: "task", contract });
}

/** The read error of a builder that the app does not list: its output has no type to read with. Pure. */
function notListedError(workflowName: string): GraphWorkflowReadError {
  return Object.freeze({ kind: "noTypeAvailable", code: ContractCode.NO_TYPE_AVAILABLE, workflowName });
}

/** `RUN_NOT_FOUND`: no run has the id. Pure. */
function runNotFoundRead(): GraphWorkflowReadError {
  return Object.freeze({ kind: "runNotFound", code: RetrievalCode.RUN_NOT_FOUND });
}

/** `NODE_NOT_FOUND`: the workflow has no node of the id. Pure. */
function nodeNotFound(): GraphWorkflowReadError {
  return Object.freeze({ kind: "nodeNotFound", code: RetrievalCode.NODE_NOT_FOUND });
}

/** `RESULT_NOT_READY`: the node exists and stores no result yet. Pure. */
function resultNotReady(): GraphWorkflowReadError {
  return Object.freeze({ kind: "resultNotReady", code: RetrievalCode.RESULT_NOT_READY });
}

/** The outcome of what a wait for a workflow found, read with the form `reading`. Pure. */
export function endOutcome(read: WorkflowWaitRead, reading: ReadForm): ReadOutcome {
  switch (read.kind) {
    case "completed":
      return completedOutcome(read.result, reading);
    case "endedWithError":
      return erroredOutcome(read.status, read.error);
    case "paused":
      return ok(builtInFailure("RUN_PAUSED", WORKFLOW_PAUSED_MESSAGE));
    case "timedOut":
      return err(Object.freeze({ kind: "waitTimeout", code: RetrievalCode.WAIT_TIMEOUT }));
    case "notFound":
      return err(runNotFoundRead());
    case "failed":
      return err(readErrorOfHandle(handleErrorOfRaw(read.error)));
    default:
      return unreachable(read, "endOutcome");
  }
}

function completedOutcome(result: StoredTextFact, reading: ReadForm): ReadOutcome {
  switch (result.kind) {
    case "none":
      return unreadable("the workflow is COMPLETED and its stored result is NULL");
    case "refused":
      return unreadable(result.cause);
    case "checked":
      return envelopeOutcome(readTree(jsonTextCheckedByCore(result.text)), reading, "open");
    default:
      return unreachable(result, "completedOutcome");
  }
}

function erroredOutcome(status: "FAILED" | "CANCELLED" | "EXPIRED", error: StoredTextFact): ReadOutcome {
  switch (error.kind) {
    case "none":
      return ok(builtInFailure(statusCode(status), statusMessage(status)));
    case "refused":
      return unreadable(error.cause);
    case "checked": {
      const stored = readStoredError(jsonTextCheckedByCore(error.text));

      return stored.ok
        ? ok(Object.freeze({ kind: "failed", error: stored.value }))
        : unreadable(refusalText(stored.error));
    }

    default:
      return unreachable(error, "erroredOutcome");
  }
}

/** The built-in code of an ended status with no stored error (Python `_terminal_outcome_code`). Pure. */
function statusCode(
  status: "FAILED" | "CANCELLED" | "EXPIRED",
): typeof OutcomeCode.RUN_FAILED | typeof OutcomeCode.RUN_CANCELLED | typeof OutcomeCode.RUN_EXPIRED {
  switch (status) {
    case "FAILED":
      return OutcomeCode.RUN_FAILED;
    case "CANCELLED":
      return OutcomeCode.RUN_CANCELLED;
    case "EXPIRED":
      return OutcomeCode.RUN_EXPIRED;
    default:
      return unreachable(status, "statusCode");
  }
}

/** Python's message of an ended status with no stored error. Pure. */
function statusMessage(status: "FAILED" | "CANCELLED" | "EXPIRED"): string {
  switch (status) {
    case "FAILED":
      return "Workflow failed";
    case "CANCELLED":
      return "Workflow cancelled";
    case "EXPIRED":
      return "Workflow expired";
    default:
      return unreachable(status, "statusMessage");
  }
}

function builtInFailure(
  code: "RUN_PAUSED" | "RUN_FAILED" | "RUN_CANCELLED" | "RUN_EXPIRED",
  message: string,
): TaskOutcome<unknown, string> {
  return Object.freeze({
    kind: "failed",
    error: Object.freeze({
      kind: "builtIn",
      code,
      message,
      data: null,
      exception: null,
      subWorkflow: null,
    }),
  });
}

/** Codes of the reader: open (every custom code), or the declared codes of the read form. */
type CodeRule = "open" | "declared";

/** The outcome of the tree of a stored envelope under a read form. Pure. */
function envelopeOutcome(tree: TreeValue, form: ReadForm, codes: CodeRule): ReadOutcome {
  switch (form.kind) {
    case "unreadable":
      return unreadable(form.cause);
    case "readable": {
      const decoded = decodeEnvelopeNode(form.output, tree, ROOT_PATH, "worker");

      if (!decoded.ok) {
        return unreadable(refusalText(decoded.error));
      }

      const outcome = decoded.value;

      if (
        codes === "open" ||
        outcome.kind === "succeeded" ||
        outcome.error.kind === "builtIn" ||
        form.codes.kind === "open"
      ) {
        return ok(outcome);
      }

      return form.codes.codes.includes(outcome.error.code)
        ? ok(outcome)
        : err(
            Object.freeze({
              kind: "unknownCustomCode",
              code: RetrievalCode.UNKNOWN_CUSTOM_CODE,
              storedCode: outcome.error.code,
            }),
          );
    }

    default:
      return unreachable(form, "envelopeOutcome");
  }
}

/** `resultFor`: the stored result of one node, under the node's read form. Not a wait. */
async function nodeOutcome(facts: HandleFacts, nodeId: string, form: ReadForm): Promise<ReadOutcome> {
  const read = await facts.core.nodeResult(facts.runId, nodeId);

  switch (read.kind) {
    case "notStored":
      return err(resultNotReady());
    case "nodeAbsent":
      return err(nodeNotFound());
    case "workflowAbsent":
      return err(runNotFoundRead());
    case "failed":
      return err(readErrorOfHandle(handleErrorOfRaw(read.error)));
    case "seatRelayFull":
      return err(seatRelayFullRead(read.error));
    case "stored":
      return checkedOutcome(read.result, form);
    default:
      return unreachable(read, "nodeOutcome");
  }
}

function checkedOutcome(result: CheckedText, form: ReadForm): ReadOutcome {
  return result.kind === "checked"
    ? envelopeOutcome(readTree(jsonTextCheckedByCore(result.text)), form, "declared")
    : unreadable(result.cause);
}

function unreadable(cause: string): ReadOutcome {
  return err(Object.freeze({ kind: "resultDeserializationError", code: OperationalCode.RESULT_DESERIALIZATION_ERROR, cause }));
}

/** The result of one node with open codes and a JSON value. Pure. */
function nodeResultOf(result: CheckedText): NodeResult {
  if (result.kind === "refused") {
    return Object.freeze({ kind: "unreadable", cause: result.cause });
  }

  const decoded = decodeEnvelope(JSON_KIND, jsonTextCheckedByCore(result.text), "worker");

  // SAFETY: the reader decodes the value with the JSON kind, whose value type is `JsonValue`.
  return decoded.ok
    ? Object.freeze({ kind: "outcome", outcome: decoded.value as TaskOutcome<JsonValue, string> })
    : Object.freeze({ kind: "unreadable", cause: refusalText(decoded.error) });
}

async function nodeResults(facts: HandleFacts): Promise<Result<ReadonlyMap<string, NodeResult>, WorkflowHandleError>> {
  const read = await facts.core.nodeResults(facts.runId);

  switch (read.kind) {
    case "nodes":
      return ok(
        new Map(
          read.nodes.flatMap((node) =>
            node.nodeId.kind === "recorded" ? [[node.nodeId.text, nodeResultOf(node.result)] as const] : [],
          ),
        ),
      );
    case "workflowAbsent":
      return err(workflowNotFound(facts.runId));
    case "failed":
      return err(handleErrorOfRaw(read.error));
    case "seatRelayFull":
      return err(read.error);
    default:
      return unreachable(read, "nodeResults");
  }
}

async function nodeInfos(facts: HandleFacts): Promise<Result<readonly GraphNodeInfo[], WorkflowHandleError>> {
  const read = await facts.core.nodes(facts.runId);

  switch (read.kind) {
    case "nodes": {
      const infos: GraphNodeInfo[] = [];

      for (const node of read.nodes) {
        const info = nodeInfoOf(facts.runId, node);

        if (!info.ok) {
          return info;
        }

        infos.push(info.value);
      }

      return ok(Object.freeze(infos));
    }

    case "workflowAbsent":
      return err(workflowNotFound(facts.runId));
    case "failed":
      return err(handleErrorOfRaw(read.error));
    case "seatRelayFull":
      return err(read.error);
    default:
      return unreachable(read, "nodeInfos");
  }
}

const NOT_RECORDED: Recorded<never> = Object.freeze({ kind: "notRecorded" });

function recorded<T>(value: T): Recorded<T> {
  return Object.freeze({ kind: "recorded", value });
}

const NODE_STATUSES: ReadonlySet<string> = new Set(Object.values(WorkflowNodeStatus));

function isNodeStatus(status: string): status is WorkflowNodeStatus {
  return NODE_STATUSES.has(status);
}

/** One node, or `STORED_DATA_INVALID` for a stored status or summary that does not read. Pure. */
function nodeInfoOf(workflowId: string, node: StoredNodeRecord): Result<GraphNodeInfo, HandleCoreError> {
  if (!isNodeStatus(node.status)) {
    return err(
      storedDataInvalid(
        workflowId,
        `node ${node.index} has the stored status "${node.status}", which is not a node status`,
      ),
    );
  }

  const summary = summaryOf(node);

  if (!summary.ok) {
    return err(
      storedDataInvalid(
        workflowId,
        `node ${node.index} has a stored sub-workflow summary that does not read: ${summary.error}`,
      ),
    );
  }

  return ok(
    Object.freeze({
      nodeId: node.nodeId.kind === "recorded" ? recorded(node.nodeId.text) : NOT_RECORDED,
      index: node.index,
      name: node.name,
      status: node.status,
      result: node.result.kind === "none" ? NOT_RECORDED : recorded(nodeResultOf(node.result)),
      startedAt:
        node.startedAt.kind === "recorded" ? recorded(instantOfMicros(node.startedAt.epochMicros)) : NOT_RECORDED,
      completedAt:
        node.completedAt.kind === "recorded" ? recorded(instantOfMicros(node.completedAt.epochMicros)) : NOT_RECORDED,
      childRunId: node.subWorkflowId.kind === "recorded" ? recorded(node.subWorkflowId.text) : NOT_RECORDED,
      childRunSummary: summary.value,
    }),
  );
}

/** The summary of a sub-workflow node, read with its child id; none when the node stores none. Pure. */
function summaryOf(node: StoredNodeRecord): Result<Recorded<SubWorkflowSummary>, string> {
  switch (node.subWorkflowSummary.kind) {
    case "none":
      return ok(NOT_RECORDED);
    case "refused":
      return err(node.subWorkflowSummary.cause);
    case "checked": {
      const idNode = node.subWorkflowId.kind === "recorded" ? node.subWorkflowId.text : undefined;
      const read = readSubWorkflow(idNode, readTree(jsonTextCheckedByCore(node.subWorkflowSummary.text)), "$");

      return read.ok ? ok(recorded(read.value.summary)) : err(refusalText(read.error));
    }

    default:
      return unreachable(node.subWorkflowSummary, "summaryOf");
  }
}
