// The app: the contract list, the config, and the members that send, read and register implementations. Each area of
// the package adds its members in one block here.

import { implementationOf, type BodyFor, type Implementation, type ImplementOptions } from "./contract/implementation.ts";
import type { Execution } from "./_catalog/monitoring_models.ts";
import type { ContextUse, TaskContract } from "./contract/define-task.ts";
import type { TaskId, RunId } from "./contract/ids.ts";
import type { OutputSchema, ParameterSchemas, SchemaValue, SendableInput } from "./contract/schema.ts";
import { readFormOf, type TaskHandle, taskHandleOf } from "./read/handle.ts";
import type { RetryableSendError, TaskSendError } from "./send/errors.ts";
import type { TaskSendOptions } from "./send/options.ts";
import { resend, sendTask } from "./send/send.ts";
import { err, ok, type Result } from "./wire/result.ts";
import type { AppContext } from "./app/context.ts";
import {
  createApp,
  type CreateEnvironment,
  type ValidationReport,
  type HorsiesConfig,
  processEnvironment,
} from "./app/create.ts";
import { registerImplementation } from "./app/implement.ts";
import { recordAppContext } from "./app/internals.ts";
import { createGraphWorkflowArea, type GraphWorkflowArea } from "./workflow/app-area.ts";
import { workflowCoreOf } from "./workflow/core.ts";
import type { GraphWorkflowBuilder } from "./workflow/define.ts";
import type { GraphWorkflowHandle, GraphWorkflowHandleById } from "./workflow/handle.ts";
import type { BuildReturn } from "./workflow/node.ts";
import type { StartOptions } from "./workflow/start.ts";
import type { RetryableStartError, WorkflowStartError } from "./workflow/start-error.ts";
import { type ChildStartHook, onChildStartFor, provideFor, type ProviderFactory } from "./child/app-members.ts";
import type { StateKey } from "./child/state.ts";
import type { EventTypeName } from "./_catalog/worker_manifest.ts";
import { onEventFor, onHandlerChildStartFor } from "./events/register.ts";
import { tracingPartsOfApp } from "./telemetry/create-hook.ts";
import type { EventHandler, EventHandlerOptions, HandlerChildStartHook } from "./events/types.ts";
import { createMonitoringArea, type Monitoring, type MonitoringArea } from "./monitoring/app-area.ts";
import type { InstallSchemaError, PingDatabaseError, PingWorkersError } from "./monitoring/errors.ts";
import type { DatabasePing, PingWorkersOptions, SchemaInstall, WorkerPong } from "./monitoring/health-types.ts";
import { type RerunArea, rerunAreaOfCore } from "./rerun/app-area.ts";
import { registeredCodesOf } from "./rerun/registered-codes.ts";
import type { RerunError } from "./rerun/errors.ts";
import type { RerunInError } from "./rerun/rerun-in-errors.ts";
import { type RerunInContext, rerunTaskIn } from "./rerun/rerun-in.ts";
import type { RerunApplied, RerunCommand, RerunCommandId, RerunOutcome, RerunEnqueuePolicy, RerunRefused } from "./rerun/types.ts";
import { type CommandIdInvalid, parseRerunCommandId } from "./send-in/command-id.ts";
import { type SendInCore, sendInCoreOf } from "./send-in/core.ts";
import type { CommandReadError, TaskSendInError } from "./send-in/errors.ts";
import { parseCommandIdOf, readCommandResult, type SendInContext, sendTaskIn } from "./send-in/send-in.ts";
import type { AppTransaction, CommandId, CommandResult, Queued, TaskSendApplied, TaskSendRefused } from "./send-in/types.ts";

/** The constructor of an app, for `createHorsies` in this module. */
let constructApp: (context: AppContext) => Horsies;

/** A horsies app. `Horsies.create` builds it. */
export class Horsies {
  readonly #context: AppContext;
  readonly #graphWorkflows: GraphWorkflowArea;
  readonly #monitoringArea: MonitoringArea;
  readonly #rerunArea: RerunArea;
  readonly #sendIn: SendInContext;
  readonly #rerunIn: RerunInContext;

  /**
   * The monitoring reads, the health reads and the operator cancel. A monitoring read installs no schema and writes
   * nothing. A health read installs the schema once per handle, as a send does; then it reads only. The cancel writes
   * the cancellation.
   */
  readonly monitoring: Monitoring;

  static {
    constructApp = (context: AppContext): Horsies => new Horsies(context);
  }

  private constructor(context: AppContext) {
    this.#context = context;
    this.#graphWorkflows = createGraphWorkflowArea({
      core: workflowCoreOf(context.core),
      registry: context.workflows,
      observer: tracingPartsOfApp(context).startObserver,
      now: () => Temporal.Now.instant(),
      newWorkflowId: () => crypto.randomUUID(),
    });
    this.#monitoringArea = createMonitoringArea(context.core);
    this.monitoring = this.#monitoringArea.monitoring;
    this.#rerunArea = rerunAreaOfCore(
      context.core,
      () => context.observer.activeCarrier(),
      () => registeredCodesOf(context.listed),
    );
    this.#sendIn = sendInContextOf(context, sendInCoreOf(context.core));
    this.#rerunIn = Object.freeze({
      appDatabases: context.config.appDatabases,
      core: this.#sendIn.core,
      activeCarrier: () => context.observer.activeCarrier(),
      registeredCodes: () => registeredCodesOf(context.listed),
    });
    recordAppContext(this, context);
  }

  /**
   * The app of `config`, or every refusal: the config first, then the contracts in list order. On a main thread the
   * core checks the config and each contract (the addon loads; the core does not start); on a worker thread only the
   * checks that are TypeScript code run.
   */
  static create(config: HorsiesConfig): Result<Horsies, ValidationReport> {
    return createHorsies(config, processEnvironment());
  }

  /**
   * The implementation of a listed contract. Never throws and calls no addon function: a contract that the app does
   * not list, or a second implementation, is a refusal that `check` and the worker start report.
   */
  implement<
    P extends ParameterSchemas,
    O extends OutputSchema,
    E extends string,
    X extends Execution,
    C extends ContextUse,
  >(
    contract: TaskContract<P, O, E, X, C>,
    body: NoInfer<BodyFor<P, O, E, X, C>>,
    options: ImplementOptions<NoInfer<E>> = {},
  ): Implementation<P, O, E, X, C> {
    const implementation = implementationOf(contract, body, options.exceptionMapper ?? []);

    registerImplementation(this.#context, implementation);

    return implementation;
  }

  /**
   * Add a provider of app state and give its key; `runtime.state(key)` gives the value. Calls nothing: the factory
   * runs in each task child, before the child reports ready, in registration order and before the `onChildStart`
   * hooks, for at most 10 s. In a `SHARED_THREAD` child it runs in each seat isolate instead (a pool cannot cross
   * isolates, so each seat builds its own), and the 10 s bound holds for the boot of all of them. A factory that
   * throws, rejects or runs past its bound stops the worker with `CHILD_HOOK_FAILED` (exit 173). A call after
   * `cli.run` serves a child is a defect: `ClientDefect`.
   */
  provide<T>(factory: ProviderFactory<T>): StateKey<Awaited<T>> {
    return provideFor(this.#context, factory);
  }

  /**
   * Run `hook` once in each task child, a replacement child included, after the providers and before the child
   * reports ready, for at most 10 s. A hook that throws, rejects or runs past its bound stops the worker with
   * `CHILD_HOOK_FAILED` (exit 173). A call after `cli.run` serves a child is a defect: `ClientDefect`.
   */
  onChildStart(hook: ChildStartHook): void {
    onChildStartFor(this.#context, hook);
  }

  /**
   * Run `handler` for each event of `eventType` in the handler child of a worker, never in the worker parent. Several
   * handlers may take one type; each has its own queue of 10,000 events, and a full queue drops the event for that
   * handler and counts it. A throw or a rejection is counted and logged with `name`; the handler takes its next event.
   * Calls nothing and never throws: a refused registration (an unknown type, a handler that is not a function, a
   * name outside the name rule or repeated, a 33rd handler) goes to the refusal list, which `check` reports and the
   * worker start refuses. A call after `cli.run` serves the handler child is a defect: `ClientDefect`.
   */
  onEvent<T extends EventTypeName>(eventType: T, options: EventHandlerOptions, handler: NoInfer<EventHandler<T>>): void {
    onEventFor(this.#context, eventType, options, handler);
  }

  /**
   * Run `hook` once in each handler child, before it takes its first event, in registration order, for at most 10 s.
   * A hook that throws, rejects or runs past its bound ends the handler child with 173; it stays down until the worker
   * restarts, and the worker runs its tasks on. The `onChildStart` hooks do not run there. Set the OpenTelemetry SDK
   * of the handler child here, or at the top of the entry. A call after `cli.run` serves the handler child is a
   * defect: `ClientDefect`.
   */
  onHandlerChildStart(hook: HandlerChildStartHook): void {
    onHandlerChildStartFor(this.#context, hook);
  }

  /** Send a task: its handle, or the send error. A delay is the only start option. */
  async send<P extends ParameterSchemas, O extends OutputSchema, E extends string, X extends Execution>(
    contract: TaskContract<P, O, E, X>,
    input: NoInfer<SendableInput<P>>,
    options: TaskSendOptions = {},
  ): Promise<Result<TaskHandle<SchemaValue<O>, E>, TaskSendError<SchemaValue<O>, E>>> {
    return sendTask<SchemaValue<O>, E>(this.#context.send, contract, Object(input), options);
  }

  /**
   * Send a task in `transaction`, a transaction that the caller owns on the app database `transaction.database`, so
   * the send commits or rolls back with the caller's own writes. One statement runs in the transaction; nothing commits
   * here. `Queued` names the command; `app.commandResult` reads its answer after the caller's commit. A refusal that the
   * statement knows (a key conflict, a retention class that is not registered) is `refused`, and the transaction stays
   * usable. Every error of the send-in catalog names the caller's transaction after it (`transactionAfter`) and its
   * retry rule (`retry`); the errors of a plain send and `seatRelayFull` come before the statement, so the
   * transaction is as it was. A throw (a `CoreError`, a defect) states no after-state: roll the transaction back.
   * The new task stores the carrier of the active trace context; the call opens no span and never resends.
   */
  async sendIn<P extends ParameterSchemas, O extends OutputSchema, E extends string, X extends Execution>(
    transaction: AppTransaction,
    contract: TaskContract<P, O, E, X>,
    input: NoInfer<SendableInput<P>>,
    options: TaskSendOptions = {},
  ): Promise<Result<Queued<TaskSendApplied<SchemaValue<O>, E>, TaskSendRefused>, TaskSendInError>> {
    return sendTaskIn<SchemaValue<O>, E>(this.#sendIn, transaction, contract, Object(input), options);
  }

  /**
   * The answer of the command `commandId`, a task send (`app.sendIn`) or a rerun (`app.rerunTaskIn`), by the kind of
   * its id: `commandApplied`, `commandRefused`, or `commandNotRecorded` (the caller's transaction has not committed,
   * rolled back, wrote nothing, or the answer is past its retention). A command whose statements ran in the horsies
   * database is never `commandPending`. Reads only.
   */
  async commandResult<A, R>(commandId: CommandId<A, R>): Promise<Result<CommandResult<A, R>, CommandReadError>> {
    return readCommandResult(this.#sendIn.core, this.#context.core, commandId);
  }

  /** The typed command id of a stored `text` of a send of `contract`, or why the text is not a command id. Pure. */
  parseCommandId<P extends ParameterSchemas, O extends OutputSchema, E extends string, X extends Execution>(
    contract: TaskContract<P, O, E, X>,
    text: string,
  ): Result<CommandId<TaskSendApplied<SchemaValue<O>, E>, TaskSendRefused>, CommandIdInvalid> {
    return parseCommandIdOf<SchemaValue<O>, E>(contract, text);
  }

  /**
   * Send again the payload of `ENQUEUE_FAILED` or `RELEASE_LINE_NOT_YET_ADVANCED`, under the same task id. Takes an
   * error of another app instance too, when this app lists its task.
   */
  async resend<O, E extends string>(error: RetryableSendError<O, E>): Promise<Result<TaskHandle<O, E>, TaskSendError<O, E>>> {
    return resend(this.#context.send, error);
  }

  /**
   * Start a run of the graph of `builder`: its handle, or the start error. The same `workflowId` with the same inputs
   * returns the existing run; other inputs under the id give `WORKFLOW_COMMAND_CONFLICT`; another builder under it
   * `WORKFLOW_ID_CONFLICT`.
   */
  async start<P extends ParameterSchemas, R extends BuildReturn>(
    builder: GraphWorkflowBuilder<P, R>,
    inputs: NoInfer<SendableInput<P>>,
    options: StartOptions = {},
  ): Promise<Result<GraphWorkflowHandle<R>, WorkflowStartError<R>>> {
    return this.#graphWorkflows.start(builder, inputs, options);
  }

  /** Send again the spec of `ENQUEUE_FAILED` or `RELEASE_LINE_NOT_YET_ADVANCED`, under the same workflow id. */
  async resendStart<R extends BuildReturn>(
    error: RetryableStartError<R>,
  ): Promise<Result<GraphWorkflowHandle<R>, WorkflowStartError<R>>> {
    return this.#graphWorkflows.resendStart(error);
  }

  /**
   * A typed handle of a stored run id of the graph of `builder`, with no I/O. `resultFor` takes the node's contract,
   * or the builder of a child graph node.
   */
  graphWorkflowHandle<P extends ParameterSchemas, R extends BuildReturn>(
    builder: GraphWorkflowBuilder<P, R>,
    runId: RunId,
  ): GraphWorkflowHandleById<R> {
    return this.#graphWorkflows.graphWorkflowHandle(builder, runId);
  }

  /** A typed handle of a stored task id, with no I/O. The contract gives the types only; the app need not list it. */
  taskHandle<P extends ParameterSchemas, O extends OutputSchema, E extends string, X extends Execution>(
    contract: TaskContract<P, O, E, X>,
    taskId: TaskId,
  ): TaskHandle<SchemaValue<O>, E> {
    return taskHandleOf(this.#context.core, readFormOf(contract), taskId);
  }

  /**
   * Run the schema step of the app's handle now: the step that the first send runs otherwise. Call it once at process
   * start, before the first send. `MIGRATE_AND_VALIDATE`: reads the stored release line, applies the pending migrations
   * of this build (an empty database gets the whole chain and this build's release line), records or checks the client
   * family and runs the coverage pass; answers `installed` with the schema version of this build. `OBSERVE_ONLY` and
   * `ASSUME_INITIALIZED`: read the release line only; answer `notRun`. It never advances the release line: only
   * `upgrade` does. The handle keeps a success, so a later call runs nothing and answers the same; a failure is not kept.
   * In a worker child the call runs on the child's producer handle.
   */
  async installSchema(): Promise<Result<SchemaInstall, InstallSchemaError>> {
    return this.#monitoringArea.installSchema();
  }

  /** A timed `SELECT 1` round trip, with no schema statement: the latency of the database, or `DATABASE_PING_FAILED`. */
  async pingDatabase(): Promise<Result<DatabasePing, PingDatabaseError>> {
    return this.#monitoringArea.pingDatabase();
  }

  /**
   * Ping the workers and collect the distinct replies by worker id. The defaults: every worker, a window of 2,000 ms,
   * the full window. A worker in `monitoring.listWorkerStates()` that is not in the answer did not reply.
   */
  async pingWorkers(options: PingWorkersOptions = {}): Promise<Result<readonly WorkerPong[], PingWorkersError>> {
    return this.#monitoringArea.pingWorkers(options);
  }

  /**
   * Rerun a retained terminal task in a transaction of the app's handle, and commit it. The handle connects and
   * installs the schema once, as a send does. Only `enqueued` writes. The new task stores the carrier of the active
   * trace context; the rerun opens no span.
   */
  async rerunTask(command: RerunCommand, policy: RerunEnqueuePolicy): Promise<Result<RerunOutcome, RerunError>> {
    return this.#rerunArea.rerunTask(command, policy);
  }

  /**
   * Rerun a retained terminal task in `transaction`, a transaction that the caller owns on the app database
   * `transaction.database`, so the rerun commits or rolls back with the caller's own writes. Two statements run in the
   * transaction; nothing commits here. `Queued` names the command, whose id is the id of the new task;
   * `app.commandResult` reads its answer after the caller's commit. A refusal that the statements know (the source
   * cannot be rerun, a key conflict, a retention class that is not registered) is `refused`, and the transaction stays
   * usable. Every error of the rerun-in catalog names the caller's transaction after it (`transactionAfter`) and its
   * retry rule (`retry`); `invalidCommand`, `invalidPolicy` and `seatRelayFull` come before any statement, so the
   * transaction is as it was. A throw (a `CoreError`, a defect) states no after-state: roll the transaction back. The
   * new task stores the carrier of the active trace context; the call opens no span and never resends.
   */
  async rerunTaskIn(
    transaction: AppTransaction,
    command: RerunCommand,
    policy: RerunEnqueuePolicy,
  ): Promise<Result<Queued<RerunApplied, RerunRefused>, RerunInError>> {
    return rerunTaskIn(this.#rerunIn, transaction, command, policy);
  }

  /** The typed command id of a stored `text` of a rerun in the caller's transaction, or why it is not one. Pure. */
  parseRerunCommandId(text: string): Result<RerunCommandId, CommandIdInvalid> {
    return parseRerunCommandId(text);
  }
}

/** What a send in the caller's transaction reads from the app context `context`. Pure. */
function sendInContextOf(context: AppContext, core: SendInCore): SendInContext {
  return Object.freeze({
    send: context.send,
    appDatabases: context.config.appDatabases,
    core,
    activeCarrier: () => context.observer.activeCarrier(),
  });
}

/** The app of `config` in the process facts `environment` (a test gives its own). Not exported from an entry point. */
export function createHorsies(config: HorsiesConfig, environment: CreateEnvironment): Result<Horsies, ValidationReport> {
  const created = createApp(config, environment);

  return created.ok ? ok(constructApp(created.value)) : err(created.error);
}
