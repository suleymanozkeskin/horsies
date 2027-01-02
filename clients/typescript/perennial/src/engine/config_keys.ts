// The keys of the app configuration, by the place of each object (`[]` is each entry of a list). `Perennial.create`
// refuses a key that the configuration does not have, so a typo never leaves a setting at its default in silence.
// Each list is checked against its type.

import type {
  AppDatabase,
  ChildProcessStart,
  Database,
  PerennialApi,
  IsolatedProcesses,
  RelayWake,
  Scheduler,
  SharedAsyncProcesses,
  MetricsEndpoint, Telemetry,
  Worker,
  WorkflowPolicy,
} from "../api/types.ts";
import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem } from "../api/types.ts";
import { unknownOption } from "./option_keys.ts";
import type { OptionKeys } from "./option_keys.ts";

const SEATS: OptionKeys<SharedAsyncProcesses> = {
  count: true, seatsPerProcess: true, maxDrainTime: true, databaseStepConnections: true, recycleAfterCount: true,
  recycleAboveMemoryBytes: true,
};

const WORKER: OptionKeys<Worker> = {
  name: true, sharedAsync: true, sharedThread: true, isolated: true, workflows: true, prefetchBuffer: true,
  childProcessStart: true, claimLease: true, beatInterval: true, selfStopAfter: true, livenessMargin: true,
  shutdownWaitLimit: true, parentCpu: true,
};

const TOP: OptionKeys<Parameters<PerennialApi["create"]>[1]> = {
  database: true, giveUpAfter: true, worker: true, scheduler: true, appDatabases: true, telemetry: true,
  valueCodec: true, refuseSendsAndStarts: true,
};

const DATABASE: OptionKeys<Database> = {
  url: true, poolSize: true, acquireTimeout: true, recycleAfter: true, closeIdleAfter: true, tcpUserTimeout: true,
  poolerSessionUrl: true, logStatements: true,
};

const APP_DATABASE: OptionKeys<AppDatabase> = { name: true, url: true, relayWake: true, schema: true };
const ISOLATED: OptionKeys<IsolatedProcesses> = { count: true, recycleAfterCount: true, recycleAboveMemoryBytes: true };
const WORKFLOWS: OptionKeys<WorkflowPolicy> = { wakeUpCrashLimit: true, wakeUpTimeLimit: true, wakeUpTimeSlice: true, linger: true };
const CHILD_PROCESS_START: OptionKeys<ChildProcessStart> = { run: true, maxDuration: true };
const SCHEDULER: OptionKeys<Scheduler> = { checkInterval: true };
const TELEMETRY: OptionKeys<Telemetry> = { logs: true, metrics: true, otlpTraceEndpoint: true };
const METRICS: OptionKeys<MetricsEndpoint> = { port: true, host: true };

const RELAY_WAKE: Readonly<Record<RelayWake["kind"], Readonly<Record<string, true>>>> = {
  LISTEN_ON_DATABASE_URL: { kind: true },
  LISTEN_ON_SESSION_URL: { kind: true, url: true },
  POLL: { kind: true, every: true },
};

/** Each object of the configuration with its place and the keys of that place. An absent object has no entry. */
function configObjects(config: Readonly<Record<string, unknown>>): readonly (readonly [string, unknown, Readonly<Record<string, true>>])[] {
  // SAFETY: each member is read as unknown; `unknownOption` reads the keys of an object only.
  const worker = (config["worker"] ?? {}) as Readonly<Record<string, unknown>>;
  // SAFETY: each member is read as unknown, as for `worker`.
  const telemetry = (config["telemetry"] ?? {}) as Readonly<Record<string, unknown>>;
  // SAFETY: an array is read as a list of unknown entries; each entry is read as an object of unknown members.
  const appDatabases = Array.isArray(config["appDatabases"]) ? (config["appDatabases"] as readonly unknown[]) : [];

  return [
    ["", config, TOP],
    ["database", config["database"], DATABASE],
    ["worker", config["worker"], WORKER],
    ["worker.sharedAsync", worker["sharedAsync"], SEATS],
    ["worker.sharedThread", worker["sharedThread"], SEATS],
    ["worker.isolated", worker["isolated"], ISOLATED],
    ["worker.workflows", worker["workflows"], WORKFLOWS],
    ["worker.childProcessStart", worker["childProcessStart"], CHILD_PROCESS_START],
    ["scheduler", config["scheduler"], SCHEDULER],
    ["telemetry", config["telemetry"], TELEMETRY],
    ["telemetry.metrics", telemetry["metrics"], METRICS],
    ...appDatabases.flatMap((entry, index) => {
      // SAFETY: an entry is read as an object of unknown members; a kind outside the union has no key list here, and the
      // check of the closed choices refuses it.
      const wake = (entry as { readonly relayWake?: { readonly kind?: RelayWake["kind"] } } | undefined)?.relayWake;
      const keys = wake?.kind === undefined ? undefined : RELAY_WAKE[wake.kind];

      return [
        [`appDatabases[${String(index)}]`, entry, APP_DATABASE] as const,
        ...(keys === undefined ? [] : [[`appDatabases[${String(index)}].relayWake`, wake, keys] as const]),
      ];
    }),
  ];
}

/** Whether `value` has keys of its own to read: `Object` returns an object as it is, and wraps every other value. */
function isObject(value: unknown): value is object {
  return Object(value) === value;
}

/** One problem for each object of the configuration that has a key that it does not take. Pure. */
export function unknownConfigKeys(config: object): readonly ConfigProblem[] {
  // SAFETY: a configuration is an object; its members are read as unknown.
  return configObjects(config as Readonly<Record<string, unknown>>).flatMap(([place, value, keys]) => {
    const unknown = isObject(value) ? unknownOption(value, keys) : undefined;

    if (unknown === undefined) {
      return [];
    }

    const path = place === "" ? unknown.field : `${place}.${unknown.field}`;

    return [
      {
        severity: "PROBLEM" as const,
        location: { cause: "NOT_CAPTURED" as const },
        code: "CONFIG_KEY_UNKNOWN" as const,
        subject: checkSubject(`config ${path}`),
        detail: `the configuration has no key ${JSON.stringify(path)}`,
      },
    ];
  });
}
