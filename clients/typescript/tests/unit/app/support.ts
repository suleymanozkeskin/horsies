// Fakes at the addon boundary for the tests of the app hub and the send path: the core's check functions, the core
// operations of sends and reads, the process facts of `Horsies.create`, and raw records of the task send catalog.

import type { CoreChecks } from "../../../horsies/src/app/core-checks.ts";
import type { ProducerCore } from "../../../horsies/src/app/core-access.ts";
import { noWorkflowCore } from "../../../horsies/src/workflow/core.ts";
import { CoreHandle } from "../../../horsies/src/native/handle/core-handle.ts";
import type { CreateEnvironment } from "../../../horsies/src/app/create.ts";
import type { ProcessStart } from "../../../horsies/src/app/suppression.ts";
import type {
  AppConfigCheck,
  CoreRefusal,
  DeclaredCodesCheck,
  DeclaredKeyHorizon,
  EnqueueOutcome,
  EnqueueRequest,
  KeyHorizonCheck,
  KeyHorizonLines,
  NativeSendRules,
  NativeTaskOptions,
  PreparedSend,
  ProcessRoleName,
  ResultRead,
  SendFacts,
  SendKind,
  SendPriority,
  TaskInfoRead,
  TaskOptionsCheck,
  TaskOptionsFacts,
  WaitBound,
} from "../../../horsies/src/native/sends/addon.ts";
import type { AppDatabasesCheck } from "../../../horsies/src/native/sends/send-in.ts";
import type {
  ExceptionRecord,
  RawCatalogError,
  RawRecordField,
  TraceArgument,
} from "../../../horsies/src/native/values/records.ts";
import type { OtelApiLoader } from "../../../horsies/src/telemetry/otel-api.ts";
import type { SchemaMode } from "../../../horsies/src/_catalog/manifest.ts";
import type { ScheduleCoreCalls } from "../../../horsies/src/schedules/app-member.ts";

/** A canonical task id of the fakes. */
export const TASK_ID = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a5b";

/** A second canonical task id. */
export const OWNER_TASK_ID = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a5c";

/** 2023-11-14T22:13:20.123456Z in epoch microseconds. */
export const SENT_AT_MICROS = 1_700_000_000_123_456n;

/** The options text that the fake core gives. */
export const OPTIONS_TEXT = '{"task_name":"fake"}';

/** The line that the fake core checks give for the crash rule of every task. */
export const FAKE_CRASH_RULE_LINE = "fake crash rule line";

/** A fake task options record of the core. */
export function fakeTaskOptions(): NativeTaskOptions {
  return { storedText: () => ({ kind: "value", value: OPTIONS_TEXT }) };
}

/** A fake send rules record: never called; the fake producer prepares sends, and the fake checks check the horizons. */
export function fakeSendRules(): NativeSendRules {
  return {
    prepareSendFacts: () => {
      throw new Error("fakeSendRules: the fake producer prepares sends");
    },
    keyHorizonCheck: () => {
      throw new Error("fakeSendRules: the fake checks check the key horizons");
    },
  };
}

/** The text that the fake core gives for a key horizon of `micros` microseconds from `source`. Pure. */
export function fakeHorizonText(micros: number, source: "app" | "task"): string {
  return `${micros} µs (${source})`;
}

/** One cap check of a key horizon that the fake checks received. */
export type KeyHorizonCheckCall = {
  readonly taskName: string;
  readonly queueName: string;
  readonly declared: DeclaredKeyHorizon;
};

/** The scripted answers and the call counters of a fake `CoreChecks`. */
export type FakeChecks = CoreChecks & {
  readonly calls: { databases: number; configs: number; codes: number; options: number };
  /** The names of each app databases check, in order. */
  readonly databaseNames: (readonly string[])[];
  readonly optionsFacts: TaskOptionsFacts[];
  /** The schema mode of each config check, in order. */
  readonly schemaModes: SchemaMode[];
  /** Each cap check of a key horizon, in order. */
  readonly horizonChecks: KeyHorizonCheckCall[];
};

/** The scripted answers of the fake core checks. Each answer left out accepts. */
export type CheckScript = {
  /** The core's refusal of the app database names. */
  readonly databases?: CoreRefusal;
  readonly config?: readonly CoreRefusal[];
  readonly codes?: readonly CoreRefusal[];
  readonly options?: readonly CoreRefusal[];
  /** The refusal of the cap check of each task whose name is a key; a task left out is accepted. */
  readonly horizons?: ReadonlyMap<string, CoreRefusal>;
};

/** A fake of the core's check functions with call counters. */
export function fakeChecks(script: CheckScript = {}): FakeChecks {
  const calls = { databases: 0, configs: 0, codes: 0, options: 0 };
  const databaseNames: (readonly string[])[] = [];
  const optionsFacts: TaskOptionsFacts[] = [];
  const schemaModes: SchemaMode[] = [];
  const horizonChecks: KeyHorizonCheckCall[] = [];

  return {
    calls,
    databaseNames,
    optionsFacts,
    schemaModes,
    horizonChecks,
    checkAppDatabases: (names: readonly string[]): AppDatabasesCheck => {
      calls.databases += 1;
      databaseNames.push([...names]);

      return script.databases === undefined ? { kind: "accepted" } : { kind: "refused", refusal: script.databases };
    },
    checkAppConfig: (_json: string, schemaMode: SchemaMode): AppConfigCheck => {
      calls.configs += 1;
      schemaModes.push(schemaMode);

      return script.config === undefined
        ? {
            kind: "accepted",
            rules: fakeSendRules(),
            manifestJson: "{}",
            installCoverage: { historyHorizonDays: 7, heartbeatHorizonHours: 24, declaredPeriodDays: [] },
          }
        : { kind: "refused", refusals: [...script.config] };
    },
    parseDeclaredErrorCodes: (_codes: readonly string[]): DeclaredCodesCheck => {
      calls.codes += 1;

      return script.codes === undefined ? { kind: "accepted" } : { kind: "refused", refusals: [...script.codes] };
    },
    checkTaskOptions: (facts: TaskOptionsFacts): TaskOptionsCheck => {
      calls.options += 1;
      optionsFacts.push(facts);

      return script.options === undefined
        ? { kind: "accepted", options: fakeTaskOptions() }
        : { kind: "refused", refusals: [...script.options] };
    },
    crashRuleLines: (storedOptions: readonly string[]): readonly string[] => {
      return storedOptions.map(() => FAKE_CRASH_RULE_LINE);
    },
    keyHorizonLines: (appHorizonMicros: number, tasks: readonly DeclaredKeyHorizon[]): KeyHorizonLines => ({
      app: fakeHorizonText(appHorizonMicros, "app"),
      tasks: tasks.map((declared) =>
        declared.kind === "declared" ? fakeHorizonText(declared.micros, "task") : fakeHorizonText(appHorizonMicros, "app"),
      ),
    }),
    keyHorizonCheck: (_rules: NativeSendRules, taskName: string, queueName: string, declared: DeclaredKeyHorizon): KeyHorizonCheck => {
      horizonChecks.push({ taskName, queueName, declared });
      const refusal = script.horizons?.get(taskName);

      return refusal === undefined ? { kind: "accepted" } : { kind: "refused", refusal };
    },
  };
}

/** A core refusal with a catalog code and no help. */
export function catalogRefusal(code: string, message: string): CoreRefusal {
  return { code, message, notes: [], help: { kind: "noHelp" } };
}

/** One recorded enqueue of the fake producer. */
export type EnqueueCall = { readonly request: EnqueueRequest; readonly sendKind: SendKind; readonly trace: TraceArgument };

/** The scripted answers of a fake producer: each list is used in order; the last answer repeats. */
export type ProducerScript = {
  readonly prepared?: readonly PreparedSend[];
  readonly enqueued?: readonly EnqueueOutcome[];
  readonly results?: readonly ResultRead[];
  readonly infos?: readonly TaskInfoRead[];
  readonly role?: ProcessRoleName;
};

/** One recorded prepare of the fake producer: the task name and the facts of the send. */
export type PrepareCall = { readonly taskName: string; readonly facts: SendFacts };

/** A fake producer with recorded calls. */
export type FakeProducer = ProducerCore & {
  readonly prepares: PrepareCall[];
  readonly enqueues: EnqueueCall[];
  readonly results: { readonly taskId: string; readonly wait: WaitBound }[];
  readonly infos: string[];
  readonly roles: number[];
};

/** The prepared facts of an accepted send with `priority`. */
export function preparedWith(priority: SendPriority): PreparedSend {
  return {
    kind: "prepared",
    taskId: TASK_ID,
    taskOptions: OPTIONS_TEXT,
    retention: { kind: "classKey", key: "standard_30d" },
    priority,
  };
}

/** The prepared facts of an accepted send on the queue of the default queue mode. */
export const PREPARED: PreparedSend = preparedWith({ kind: "defaultQueue" });

/** The outcome of an accepted enqueue. */
export const ENQUEUED: EnqueueOutcome = { kind: "enqueued", taskId: TASK_ID };

function nth<T>(list: readonly T[] | undefined, index: number, fallback: T): T {
  if (list === undefined || list.length === 0) {
    return fallback;
  }

  return list[Math.min(index, list.length - 1)] ?? fallback;
}

/** A fake of the core operations of sends and reads. */
export function fakeProducer(script: ProducerScript = {}): FakeProducer {
  const prepares: PrepareCall[] = [];
  const enqueues: EnqueueCall[] = [];
  const results: { readonly taskId: string; readonly wait: WaitBound }[] = [];
  const infos: string[] = [];
  const roles: number[] = [];

  return {
    prepares,
    enqueues,
    results,
    infos,
    roles,
    workflows: noWorkflowCore(),
    prepareSend: async (taskName, facts) => {
      prepares.push({ taskName, facts });

      return nth(script.prepared, prepares.length - 1, PREPARED);
    },
    enqueue: async (request, sendKind, trace) => {
      enqueues.push({ request, sendKind, trace });

      return nth(script.enqueued, enqueues.length - 1, ENQUEUED);
    },
    getResult: async (taskId, wait) => {
      results.push({ taskId, wait });

      return nth(script.results, results.length - 1, { kind: "absent", reason: "NOT_CLASSIFIED" });
    },
    taskInfo: async (taskId) => {
      infos.push(taskId);

      return nth(script.infos, infos.length - 1, { kind: "absent", reason: "NOT_CLASSIFIED" });
    },
    processRole: async () => {
      roles.push(1);

      return script.role ?? "RUNS_NO_TASK_BODIES";
    },
  };
}

/** A core handle whose operations fail the test: the fakes of the app hub call none of them. */
export function fakeCoreHandle(): CoreHandle {
  const notCalled = (operation: string): never => {
    throw new TypeError(`fakeCoreHandle: ${operation} is not called by the fakes`);
  };

  return new CoreHandle({
    manifestVersion: () => notCalled("manifestVersion"),
    withInstallCoverage: () => notCalled("withInstallCoverage"),
    close: async () => notCalled("close"),
    pingDatabase: async () => notCalled("pingDatabase"),
    installSchema: async () => notCalled("installSchema"),
    schemaStatus: async () => notCalled("schemaStatus"),
  });
}

/** The start facts of a plain producer process. */
export const PLAIN_START: ProcessStart = { argumentAfterScript: undefined, seatIsolate: false };

/** The parts of a fake create environment. */
export type EnvironmentParts = {
  readonly mainThread?: boolean;
  readonly variables?: Readonly<Record<string, string>>;
  readonly start?: ProcessStart;
  readonly checks?: FakeChecks;
  readonly producer?: FakeProducer;
  readonly handle?: CoreHandle;
  readonly otelApi?: OtelApiLoader;
  /** The core's checks of a schedule declaration. Left out: calls that fail the test (an app with no `schedule`). */
  readonly scheduleCalls?: ScheduleCoreCalls;
};

/** The environment of a fake create, and the counter of the loads of the core checks. */
export type FakeEnvironment = CreateEnvironment & {
  readonly loads: { checks: number; producers: number };
  readonly checks: FakeChecks;
  readonly fakeProducer: FakeProducer;
  /** The core handle that the fake addon core gives the app. */
  readonly handle: CoreHandle;
};

/** A create environment with fakes: a main thread, no variables, a plain start, accepting checks. */
export function fakeEnvironment(parts: EnvironmentParts = {}): FakeEnvironment {
  const loads = { checks: 0, producers: 0 };
  const checks = parts.checks ?? fakeChecks();
  const producer = parts.producer ?? fakeProducer();
  const handle = parts.handle ?? fakeCoreHandle();
  const variables = parts.variables ?? {};

  return {
    loads,
    checks,
    fakeProducer: producer,
    handle,
    mainThread: parts.mainThread ?? true,
    environment: (name) => variables[name],
    processStart: parts.start ?? PLAIN_START,
    coreChecks: () => {
      loads.checks += 1;

      return checks;
    },
    addonCore: () => {
      loads.producers += 1;

      return { producer, handle };
    },
    otelApi: parts.otelApi ?? (() => ({ kind: "otelApiMissing", cause: "the fake environment loads no API" })),
    scheduleCalls: () => parts.scheduleCalls ?? uncalledScheduleCalls(),
  };
}

/** Schedule calls whose every call fails the test: an app with no `schedule` section calls none of them. */
function uncalledScheduleCalls(): ScheduleCoreCalls {
  const notCalled = (call: string): never => {
    throw new TypeError(`fakeEnvironment: ${call} is called with no schedule calls given`);
  };

  return {
    checkPattern: () => notCalled("checkPattern"),
    checkTimezone: () => notCalled("checkTimezone"),
    configFacts: () => notCalled("configFacts"),
    optionsText: () => notCalled("optionsText"),
    prepare: () => notCalled("prepare"),
  };
}

/** A database URL secret given as a value. */
export const DATABASE_URL = { kind: "value", value: "postgresql://postgres@127.0.0.1:55432/horsies" } as const;

/** The exception record of no cause. */
export const NO_CAUSE: ExceptionRecord = { kind: "noCause" };

/** The key horizon of the send payload of the fakes: 3 days, in microseconds. */
export const PAYLOAD_KEY_HORIZON_MICROS = 259_200_000_000n;

/** The fields of a send payload record, as the bridge gives them. */
export function payloadFields(taskName: string): RawRecordField[] {
  return [
    { name: "task_name", value: { kind: "text", text: taskName } },
    { name: "queue", value: { kind: "text", text: "default" } },
    { name: "priority", value: { kind: "integer", value: 100n } },
    { name: "input_json", value: { kind: "text", text: '{"n":1}' } },
    { name: "sent_at", value: { kind: "instant", epochMicros: SENT_AT_MICROS } },
    { name: "good_until", value: { kind: "instant", epochMicros: SENT_AT_MICROS + 60_000_000n } },
    { name: "enqueue_delay_seconds", value: { kind: "integer", value: 30n } },
    { name: "task_options", value: { kind: "text", text: OPTIONS_TEXT } },
    { name: "idempotency_key", value: { kind: "text", text: "key-1" } },
    { name: "idempotency_key_horizon_micros", value: { kind: "integer", value: PAYLOAD_KEY_HORIZON_MICROS } },
    { name: "retention_class_key", value: { kind: "retainForever" } },
  ];
}

/** A raw `TaskSendEnqueueFailed`. */
export function rawEnqueueFailed(taskName: string, retryable: boolean): RawCatalogError {
  return {
    class: "TaskSendEnqueueFailed",
    slots: [
      { name: "task_id", value: { kind: "uuid", text: TASK_ID } },
      { name: "payload", value: { kind: "sendPayload", fields: payloadFields(taskName) } },
      { name: "message", value: { kind: "text", text: "connection refused" } },
      { name: "retryable", value: { kind: "flag", value: retryable } },
      {
        name: "cause",
        value: {
          kind: "exception",
          exception: {
            kind: "coreFailure",
            cause: { kind: "connection", subject: "enqueue", message: "connection refused", retryable },
          },
        },
      },
    ],
  };
}

/** A raw `TaskSendPayloadMismatch`. */
export function rawPayloadMismatch(taskName: string): RawCatalogError {
  return {
    class: "TaskSendPayloadMismatch",
    slots: [
      { name: "task_id", value: { kind: "uuid", text: TASK_ID } },
      { name: "payload", value: { kind: "sendPayload", fields: payloadFields(taskName) } },
      { name: "message", value: { kind: "text", text: "the task id holds another payload" } },
    ],
  };
}

/** A raw `TaskSendIdempotencyKeyConflict`. */
export function rawKeyConflict(taskName: string): RawCatalogError {
  return {
    class: "TaskSendIdempotencyKeyConflict",
    slots: [
      { name: "task_id", value: { kind: "uuid", text: TASK_ID } },
      { name: "payload", value: { kind: "sendPayload", fields: payloadFields(taskName) } },
      { name: "message", value: { kind: "text", text: "the key is reserved by another task" } },
      { name: "owner_task_id", value: { kind: "uuid", text: OWNER_TASK_ID } },
    ],
  };
}

/** The class of a send that the release line refused. */
export type ReleaseLineSendClass = "TaskSendReleaseLineNewer" | "TaskSendReleaseLineSuperseded" | "TaskSendReleaseLineNotYetAdvanced";

/** A raw send error of `className`: the stored line `Settled(3)` (not for `Superseded`), the line of this build 2, and `to_line` 3 (`Superseded` only). */
export function rawReleaseLineRefused(taskName: string, className: ReleaseLineSendClass): RawCatalogError {
  return {
    class: className,
    slots: [
      { name: "task_id", value: { kind: "uuid", text: TASK_ID } },
      { name: "payload", value: { kind: "sendPayload", fields: payloadFields(taskName) } },
      { name: "message", value: { kind: "text", text: "the release line refused the write" } },
      ...releaseLineSlots(className),
    ],
  };
}

/** A raw `TaskSendPayloadTooLarge`. */
export function rawPayloadTooLarge(): RawCatalogError {
  return {
    class: "TaskSendPayloadTooLarge",
    slots: [
      { name: "message", value: { kind: "text", text: "the payload is above the reject bound" } },
      { name: "size_bytes", value: { kind: "integer", value: 2_000_000n } },
      { name: "limit_bytes", value: { kind: "integer", value: 1_000_000n } },
    ],
  };
}

/** A raw `TaskSendValidationFailed` with a rule cause. */
export function rawValidationFailed(message: string): RawCatalogError {
  return {
    class: "TaskSendValidationFailed",
    slots: [
      { name: "message", value: { kind: "text", text: message } },
      { name: "cause", value: { kind: "exception", exception: { kind: "clientClass", class: "valueError", text: message } } },
    ],
  };
}

/** The release line slots of a class: `Superseded` has `own_line` and `to_line`; the others have `stored` and `own_line`. */
function releaseLineSlots(className: ReleaseLineSendClass): RawCatalogError["slots"] {
  switch (className) {
    case "TaskSendReleaseLineSuperseded":
      return [
        { name: "own_line", value: { kind: "integer", value: 2n } },
        { name: "to_line", value: { kind: "integer", value: 3n } },
      ];
    case "TaskSendReleaseLineNewer":
    case "TaskSendReleaseLineNotYetAdvanced":
      return [
        { name: "stored", value: { kind: "text", text: "Settled(3)" } },
        { name: "own_line", value: { kind: "integer", value: 2n } },
      ];
  }
}
