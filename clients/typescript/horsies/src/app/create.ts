// `Horsies.create`: the checks of the config and of each listed contract, in order, and the app context.
//
// Order of the refusals: the config (the TypeScript parse, the tracing step, then the core's check), then the
// contracts in list order (the list, the queue, the wire types, then the core's checks of the codes and the options).
//
// An accepted create then declares the `schedule` section (`schedules/app-member.ts`): its refusals go to the
// schedules area of the refusal sink, which `check` and the scheduler start read, and never refuse the create.
//
// The thread rule: the addon loads only on the main thread of a process. On a main thread every check runs; the core's
// checks call the addon's pure check functions, which start no core. On a worker thread only the checks that are
// TypeScript code run, and no addon loads: a seat isolate reaches the core through the relay of its seat, another
// worker thread has no core.

import { isMainThread } from "node:worker_threads";

import { type AppConfig, type AppConfigInput, parseAppConfig, resendOnTransientError } from "../config/app-config.ts";
import { queueSetupOf } from "../config/queues.ts";
import type { EnvironmentRead } from "../config/secret.ts";
import type { AnyTaskContract } from "../contract/define-task.ts";
import { buildCoreHandle } from "../native/handle/core-handle.ts";
import type { NativeTaskOptions } from "../native/sends/addon.ts";
import { checkAppDatabases } from "../native/sends/send-in.ts";
import {
  checkAppConfig,
  checkTaskOptions,
  crashRuleLines,
  enqueue,
  getResult,
  keyHorizonCheck,
  keyHorizonLines,
  parseDeclaredErrorCodes,
  prepareSendFacts,
  processRole,
  taskInfo,
} from "../native/sends/sends.ts";
import { workerThreadCore } from "../seats/channel.ts";
import {
  processTracingEnvironment,
  recordTracingParts,
  type TracingParts,
  tracingPartsOf,
} from "../telemetry/create-hook.ts";
import { type OtelApiLoader, requireOtelApi } from "../telemetry/otel-api.ts";
import { tracingSettingOf } from "../telemetry/tracing-config.ts";
import { registeredHandlers } from "../events/register.ts";
import { ClientDefect } from "../thrown-errors.ts";
import type { QueueSetup } from "../config/queues.ts";
import type { AnyGraphWorkflowBuilder } from "../workflow/define.ts";
import { admittedQueueNames, mainThreadWorkflowCore } from "../workflow/core.ts";
import { checkBuildersAtCreate } from "../workflow/create-checks.ts";
import type { WorkflowRegistry } from "../workflow/registry.ts";
import type { NonEmpty } from "../wire/builders.ts";
import { err, ok, type Result } from "../wire/result.ts";
import type { AppContext } from "./context.ts";
import {
  checkContractList,
  contractLookup as contractLookupOf,
  inListOrder,
  type ListedEntry,
  type ListRefusal,
} from "./contract-list.ts";
import {
  type AcceptedConfig,
  appDatabasesRefusals,
  checkConfigWithCore,
  checkTaskWithCore,
  type CoreChecked,
  type CoreChecks,
  keyHorizonRefusals,
} from "./core-checks.ts";
import type { AddonCore, CoreAccess, ProducerCore } from "./core-access.ts";
import type { HorsiesError } from "./refusal.ts";
import { RefusalSink } from "./refusals.ts";
import { declareSchedules, NATIVE_SCHEDULE_CALLS, type ScheduleCoreCalls, scheduleCoreAccess } from "../schedules/app-member.ts";
import type { ScheduleSection } from "../schedules/entry.ts";
import { initialSuppression, type ProcessStart, processStart, SuppressionState } from "./suppression.ts";

/** The config of `Horsies.create`: the app config, the contract lists and the schedules. */
export type HorsiesConfig = AppConfigInput & {
  /** Every task contract of the app. A send of a contract that is not listed is refused. */
  readonly tasks: readonly AnyTaskContract[];
  /**
   * Every graph workflow builder of the app, each with its own name. A start of an unlisted builder, or a child graph
   * node of one, is refused.
   */
  readonly graphWorkflowBuilders?: readonly AnyGraphWorkflowBuilder[];
  /**
   * The schedules of the app and the switches of the scheduler; the `scheduler` command runs them. Each refusal of the
   * section (a contract that the app does not list, a queue that it does not admit, an input that does not fit the task
   * or is over the payload bound, a zone that the runtime does not know, a pattern that breaks a rule, a repeated name,
   * a check interval outside its bound) reaches the check of `check` and of the scheduler start; the worker start skips
   * them. Left out: no scheduler runs.
   */
  readonly schedule?: ScheduleSection;
};

/** Why `Horsies.create` gives no app: every refusal, in order. */
export type ValidationReport = { readonly refusals: NonEmpty<HorsiesError> };

/** The facts of the process that `Horsies.create` reads. A test gives its own. */
export interface CreateEnvironment {
  readonly mainThread: boolean;
  readonly environment: EnvironmentRead;
  readonly processStart: ProcessStart;
  /** The core's check functions. Called on a main thread only; the first call loads the addon. */
  readonly coreChecks: () => CoreChecks;
  /**
   * The core of the app on a main thread: the operations of its sends, reads and workflows, and its one core handle,
   * on which the app's child spec source is registered.
   */
  readonly addonCore: (
    accepted: AcceptedConfig,
    options: ReadonlyMap<string, NativeTaskOptions>,
    workflows: WorkflowsOnMainThread,
  ) => AddonCore;
  /** The load of the OpenTelemetry API; called only for `tracing: { kind: "otelTracing" }`, on every thread. */
  readonly otelApi: OtelApiLoader;
  /** The core's checks of a schedule declaration. Called on a main thread only, for a config with a `schedule` section. */
  readonly scheduleCalls: () => ScheduleCoreCalls;
}

/** The facts of this process. Effects: reads the thread, the environment and the arguments. */
export function processEnvironment(): CreateEnvironment {
  return {
    mainThread: isMainThread,
    environment: (name) => process.env[name],
    processStart: processStart(),
    coreChecks: () => ({
      checkAppDatabases,
      checkAppConfig,
      parseDeclaredErrorCodes,
      checkTaskOptions,
      crashRuleLines,
      keyHorizonLines,
      keyHorizonCheck,
    }),
    addonCore: addonCoreOf,
    otelApi: requireOtelApi,
    scheduleCalls: () => NATIVE_SCHEDULE_CALLS,
  };
}

/** The app context of `config`, or every refusal in order. */
export function createApp(config: HorsiesConfig, environment: CreateEnvironment): Result<AppContext, ValidationReport> {
  const parsed = parseAppConfig(config, environment.environment);
  const tracing = tracingPartsOf(tracingSettingOf(config.tracing), processTracingEnvironment(environment.otelApi));
  // The queue check reads only the queue fields of the input, so a refused config adds no false queue refusal.
  const queues = queueSetupOf(config);
  const list = checkContractList(config.tasks, queues);

  const workflows = checkBuildersAtCreate({
    builders: config.graphWorkflowBuilders ?? [],
    tasks: contractLookupOf(list.entries),
    queues,
  });

  const tracingRefusals = tracing.ok ? [] : [tracing.error];

  // The core's checks need the parsed config: a refused parse leaves them out.
  if (!parsed.ok) {
    return refused([...parsed.error, ...tracingRefusals, ...inListOrder(list.refusals), ...workflows.refusals]);
  }

  if (!environment.mainThread) {
    return !tracing.ok || list.refusals.length > 0 || workflows.refusals.length > 0
      ? refused([...tracingRefusals, ...inListOrder(list.refusals), ...workflows.refusals])
      : ok(scheduledContext(contextOf(parsed.value, list.entries, workerThreadCore(), environment, tracing.value, workflows.registry), config, environment));
  }

  const checks = environment.coreChecks();
  const databases = appDatabasesRefusals(checks, parsed.value.appDatabases);

  const accepted: CoreChecked<AcceptedConfig> =
    databases.length === 0
      ? checkConfigWithCore(checks, parsed.value.coreConfigJson, parsed.value.schemaMode)
      : { kind: "refused", refusals: databases };

  const options = coreCheckedOptions(checks, list.entries);
  const horizons = accepted.kind === "accepted" ? keyHorizonCaps(checks, accepted.value, list.entries) : [];

  const refusals = [
    ...tracingRefusals,
    ...(accepted.kind === "refused" ? accepted.refusals : []),
    ...inListOrder([...list.refusals, ...options.refusals, ...horizons]),
    ...workflows.refusals,
  ];

  if (!tracing.ok || accepted.kind === "refused" || refusals.length > 0) {
    return refused(refusals);
  }

  const onMainThread: WorkflowsOnMainThread = {
    registry: workflows.registry,
    queues,
    resendOnTransientError: resendOnTransientError(parsed.value),
  };

  const core: CoreAccess = { kind: "addon", ...environment.addonCore(accepted.value, options.options, onMainThread) };

  return ok(scheduledContext(contextOf(parsed.value, list.entries, core, environment, tracing.value, workflows.registry), config, environment));
}

/**
 * `context` with the declaration of the `schedule` section of `config`, when it has one: the core's checks on a main
 * thread, the checks that are TypeScript code in a worker thread. Each refusal goes to the refusal sink.
 */
function scheduledContext(context: AppContext, config: HorsiesConfig, environment: CreateEnvironment): AppContext {
  if (config.schedule !== undefined) {
    declareSchedules(context, config.schedule, scheduleCoreAccess(context, environment.scheduleCalls));
  }

  return context;
}

/** The core checks of each listed contract, in list order, and the checked options by task name. */
function coreCheckedOptions(
  checks: CoreChecks,
  entries: readonly ListedEntry[],
): { readonly options: ReadonlyMap<string, NativeTaskOptions>; readonly refusals: readonly ListRefusal[] } {
  const options = new Map<string, NativeTaskOptions>();
  const refusals: ListRefusal[] = [];

  for (const entry of entries) {
    const checked = checkTaskWithCore(checks, entry.task.compiled.record, entry.task.route, entry.path);

    if (checked.kind === "accepted") {
      options.set(entry.task.compiled.record.name, checked.value);
    } else {
      refusals.push(...checked.refusals.map((refused) => ({ index: entry.index, refusal: refused })));
    }
  }

  return { options, refusals };
}

/**
 * The core's cap check of the key horizon of each listed contract under the rules of the accepted config, in list
 * order: one `KEY_HORIZON_ABOVE_RETENTION` refusal per task whose horizon (its own, else the app's) is above the
 * retention period of its queue's class.
 */
function keyHorizonCaps(checks: CoreChecks, accepted: AcceptedConfig, entries: readonly ListedEntry[]): readonly ListRefusal[] {
  return entries.flatMap((entry) =>
    keyHorizonRefusals(checks, accepted.rules, entry.task.compiled.record, entry.task.route, entry.path).map((refused) => ({
      index: entry.index,
      refusal: refused,
    })),
  );
}

function refused(refusals: readonly HorsiesError[]): Result<AppContext, ValidationReport> {
  const [first, ...rest] = refusals;

  if (first === undefined) {
    throw new TypeError("createApp: a refused create with no refusal");
  }

  const all: NonEmpty<HorsiesError> = Object.freeze([first, ...rest]);

  return err(Object.freeze({ refusals: all }));
}

function contextOf(
  config: AppConfig,
  listed: readonly ListedEntry[],
  core: CoreAccess,
  environment: CreateEnvironment,
  tracing: TracingParts,
  workflows: WorkflowRegistry,
): AppContext {
  const suppression = new SuppressionState(initialSuppression(environment.processStart), environment.environment);

  const context: AppContext = {
    config,
    listed,
    core,
    refusals: new RefusalSink(),
    observer: tracing.sendObserver,
    suppression,
    send: {
      contracts: contractLookupOf(listed),
      resendOnTransientError: resendOnTransientError(config),
      keyHorizon: config.keyHorizon,
      core,
      observer: tracing.sendObserver,
      suppression,
      pause: async (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds)),
      now: () => Temporal.Now.instant(),
    },
    implementations: new Map(),
    workflows,
    telemetry: { handlers: () => registeredHandlers(context), tracing: tracing.setting },
  };

  recordTracingParts(context, tracing);

  return context;
}

/** The facts of the app's workflows that the core operations on a main thread read. */
export type WorkflowsOnMainThread = {
  readonly registry: WorkflowRegistry;
  readonly queues: QueueSetup;
  readonly resendOnTransientError: boolean;
};

/**
 * The core of an app on a main thread: one core handle of the app's manifest, and the operations of its sends, reads
 * and workflows on it, with its send rules. The app's child spec source is registered on that handle. Builds the
 * handle and registers the source; starts nothing.
 */
function addonCoreOf(
  accepted: AcceptedConfig,
  options: ReadonlyMap<string, NativeTaskOptions>,
  workflows: WorkflowsOnMainThread,
): AddonCore {
  const handle = buildCoreHandle(accepted.manifestJson, "PRODUCER").withInstallCoverage(accepted.installCoverage);

  const producer: ProducerCore = {
    prepareSend: async (taskName, facts) => prepareSendFacts(accepted.rules, facts, optionsOf(options, taskName)),
    enqueue: async (request, sendKind, trace) => enqueue(handle, request, sendKind, trace),
    getResult: async (taskId, wait) => getResult(handle, taskId, wait),
    taskInfo: async (taskId) => taskInfo(handle, taskId),
    processRole: async () => processRole(),
    workflows: mainThreadWorkflowCore(
      {
        handle,
        rules: accepted.rules,
        options,
        queueNames: admittedQueueNames(workflows.queues),
        resendOnTransientError: workflows.resendOnTransientError,
      },
      workflows.registry,
    ),
  };

  return Object.freeze({ producer: Object.freeze(producer), handle });
}

function optionsOf(options: ReadonlyMap<string, NativeTaskOptions>, taskName: string): NativeTaskOptions {
  const found = options.get(taskName);

  if (found === undefined) {
    throw new ClientDefect({ subject: "prepareSend", rule: `the task ${taskName} has no checked options` });
  }

  return found;
}
