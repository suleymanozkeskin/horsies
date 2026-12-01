// The config of an app: the core's `AppConfig` fields in camelCase (`core/src/core/config/app.rs`), parsed at the
// boundary and written as the core's config text.
//
// - A field that the config leaves out is left out of the text, so the core's default applies: each default has one
//   source.
// - `schemaMode`, `logFormat` and `tracing` are not fields of the core's `AppConfig`: the parsed config keeps the first
//   two with their defaults filled (`process-settings.ts`), and `Horsies.create` reads `tracing`.
// - `appDatabases` is the core's `app_databases`, written as its manifest map; the parse checks its entries
//   (`parseAppDatabases`), and the parsed config keeps the set for `app.sendIn`.
// - The parse checks only what the core's config reader needs before it can read the text (`checked.ts`); the core
//   checks every rule of the config (the bridge's `checkAppConfig`).
// - A refusal of the cluster cap has the code `HRS-201`; a refusal of a claim field has the code of the prefetch
//   setting (`HRS-202`); a refusal of an outage duration or a held results budget has the code `HRS-230`; a refusal of
//   the key horizon has the code `HRS-233`; a refusal of the app databases has the code `HRS-235`.

import { HorsiesErrorCode } from "../_catalog/error_codes.ts";
import { refusal, type HorsiesError } from "../app/refusal.ts";
import type { TracingConfigInput } from "../telemetry/tracing-config.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import { type DatabaseConfigInput, databaseJson } from "./database.ts";
import { KEY_HORIZON_HELP, type KeyHorizonMicros, keyHorizonRule, parseKeyHorizon } from "./key-horizon.ts";
import { type OutageTolerance, outageToleranceJson } from "./outage-tolerance.ts";
import {
  accepted,
  type Checked,
  checkedEntries,
  type ConfigJson,
  checkedInteger,
  checkedObject,
  type ConfigObject,
  entry,
  type IntegerBound,
  type JsonEntry,
  mapChecked,
  memberPath,
  optionalEntry,
  refused,
  U32_MAX,
  u32Field,
} from "./checked.ts";
import { type PayloadPolicyInput, payloadJson } from "./payload.ts";
import { type LogFormat, logFormatOf, type SchemaMode, schemaModeOf } from "./process-settings.ts";
import { type QueueConfigInput, queueEntries, type QueueSetup, queueSetupOf } from "./queues.ts";
import { type RecoveryConfigInput, recoveryJson } from "./recovery.ts";
import { type ResilienceConfigInput, resilienceJson } from "./resilience.ts";
import { type RetentionConfigInput, retentionJson } from "./retention.ts";
import type { EnvironmentRead } from "./secret.ts";
import { type WorkerProfileInput, workerProfilesJson } from "./worker-profiles.ts";
import {
  type AppDatabase,
  type AppDatabases,
  appDatabasesManifest,
  appDatabasesRefusedText,
  NO_APP_DATABASES,
  parseAppDatabases,
} from "../send-in/app-databases.ts";

/**
 * How a worker claims tasks:
 * - `hardCap`: a worker claims no task past its free seats. `leaseMs`: how long a claim holds before it expires, in
 *   milliseconds; left out, the core's default.
 * - `softCap`: a worker claims up to `prefetchBuffer` tasks (at least 1) past its free seats, and each claim holds for
 *   `leaseMs` milliseconds.
 */
export type ClaimMode =
  | { readonly kind: "hardCap"; readonly leaseMs?: number }
  | { readonly kind: "softCap"; readonly prefetchBuffer: number; readonly leaseMs: number };

/**
 * The cluster-wide cap of `RUNNING` tasks: at most `tasks` tasks (1 or more) run at once across every queue of the
 * cluster, or no cluster-wide cap (only the queue and worker limits apply).
 */
export type ClusterCapSetting =
  | { readonly kind: "clusterCap"; readonly tasks: number }
  | { readonly kind: "noClusterCap" };

/**
 * The config of an app, without its task and workflow lists. `database.databaseUrl`, `databaseOutageTolerance` and
 * `idempotencyKeyHorizon` are required; every field left out has the core's default.
 */
export type AppConfigInput = QueueConfigInput & {
  readonly database: DatabaseConfigInput;
  /**
   * What the workers do while the database is away: `OutageTolerance.tolerate({ durationMs, heldResultsBudget })` rides
   * through an outage of `durationMs` and holds finished results up to `heldResultsBudget`; `OutageTolerance.none()`
   * holds no result. No default: the value is a choice of the workload.
   */
  readonly databaseOutageTolerance: OutageTolerance;
  /**
   * How long an idempotency key holds its task after the end of that task, for every keyed send of the app: a
   * `Temporal.Duration` in days and smaller units, a whole number of microseconds, from 1 microsecond to 1825 days, and
   * at most the retention period of the history record of each task. A task (`idempotencyKeyHorizon` of `defineTask`)
   * or a key (`idempotencyKey: { key, horizon }`) can replace it. No default: the value is how late a repeat of the
   * workload can arrive.
   */
  readonly idempotencyKeyHorizon: Temporal.Duration;
  /** The most tasks that run at once in the whole cluster, or no cap. Left out: `{ kind: "noClusterCap" }`. */
  readonly clusterWideCap?: ClusterCapSetting;
  readonly claim?: ClaimMode;
  /** The age of a claimed task past which a heartbeat no longer renews it, in milliseconds. */
  readonly maxClaimRenewAgeMs?: number;
  readonly payload?: PayloadPolicyInput;
  readonly recovery?: RecoveryConfigInput;
  readonly retention?: RetentionConfigInput;
  readonly resilience?: ResilienceConfigInput;
  /** The settings of each worker, by name: a worker runs the profile of its name. */
  readonly workerProfiles?: Readonly<Record<string, WorkerProfileInput>>;
  /** Send again, up to 3 times, after a send fails with a transient database error. Left out: no resend. */
  readonly resendOnTransientError?: boolean;
  /** The spans and producer metrics of the app. Left out: `{ kind: "noTracing" }`. `Horsies.create` reads it; the core does not. */
  readonly tracing?: TracingConfigInput;
  /**
   * What the app's core handle does with the database schema. Left out: `"MIGRATE_AND_VALIDATE"` (the first operation
   * that needs the schema applies the migrations and checks the schema version). `"OBSERVE_ONLY"` runs no schema
   * statement; `"ASSUME_INITIALIZED"` runs no schema statement and uses no listener. The producer, the scheduler, `web`
   * and the task sends of each worker child use this mode. The worker's own connection always migrates and validates,
   * and the live step of `check` reads through a connection of its own with `"OBSERVE_ONLY"`.
   */
  readonly schemaMode?: SchemaMode;
  /** The format of the core log records on stderr in the worker, the scheduler, `check` and each worker child. Left out: `{ kind: "textLogs" }`. */
  readonly logFormat?: LogFormat;
  /**
   * The databases whose transactions `app.sendIn` joins, by name: `{ core: AppDatabase.sameAsHorsiesDatabase() }`. A
   * name is 1 to 63 bytes of `[a-z][a-z0-9_]*`; at most 64 entries. Left out: none, and every `app.sendIn` is refused
   * with `appDatabaseNotDeclared`.
   */
  readonly appDatabases?: Readonly<Record<string, AppDatabase>>;
};

/** A parsed config. The core's config text is not enumerable, so a log of the value never shows a secret. */
export type AppConfig = {
  readonly queues: QueueSetup;
  readonly resendOnTransientError: boolean;
  readonly schemaMode: SchemaMode;
  readonly logFormat: LogFormat;
  /** The app's key horizon: the horizon of a keyed send whose task and key declare none. */
  readonly keyHorizon: KeyHorizonMicros;
  /** The JSON text of the core's `AppConfig`. It holds the database URLs. */
  readonly coreConfigJson: string;
  /** The app databases that `app.sendIn` joins. */
  readonly appDatabases: AppDatabases;
};

/** A `u32` field of the cluster cap. */
const CLUSTER_CAP_U32 = u32Field(HorsiesErrorCode.CONFIG_INVALID_CLUSTER_CAP);

/** A `u32` field of the claim settings. */
const PREFETCH_U32 = u32Field(HorsiesErrorCode.CONFIG_INVALID_PREFETCH);

/** The core's value of `prefetch_buffer` in the hard cap mode. */
const HARD_CAP_PREFETCH_BUFFER = 0;

/**
 * A prefetch buffer of the soft cap mode: at least 1, because the core reads `0` as the hard cap mode (`ClaimMode`
 * gives that mode its own variant).
 */
const SOFT_CAP_PREFETCH_BUFFER: IntegerBound = Object.freeze({
  min: 1,
  max: U32_MAX,
  code: HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
});

/**
 * The parsed config of `input`, or every refusal in field order. Reads each `fromEnv` secret through `environment`.
 * The parse checks the shape that the core's config reader needs; the bridge's `checkAppConfig` checks the rules.
 */
export function parseAppConfig(input: AppConfigInput, environment: EnvironmentRead): Result<AppConfig, readonly HorsiesError[]> {
  const horizon = checkedKeyHorizon(input.idempotencyKeyHorizon, "idempotencyKeyHorizon");
  const appDatabases = checkedAppDatabases(input.appDatabases, "appDatabases");
  const parsed = coreConfigObject(input, environment, horizon, appDatabases);

  switch (parsed.kind) {
    case "refused":
      return err(parsed.refusals);
    case "accepted":
      // The object holds the members of the horizon and of the app databases, so an accepted object comes with both.
      return horizon.kind === "accepted" && appDatabases.kind === "accepted"
        ? ok(appConfigOf(input, parsed.value, horizon.value, appDatabases.value))
        : err([...refusalsOf(horizon), ...refusalsOf(appDatabases)]);
    default:
      return unreachable(parsed, "parseAppConfig");
  }
}

/** The app's key horizon, or its refusal at `path` with the code `KEY_HORIZON_INVALID`. Pure. */
function checkedKeyHorizon(value: Temporal.Duration, path: string): Checked<KeyHorizonMicros> {
  const parsed = parseKeyHorizon(value);

  return parsed.ok
    ? accepted(parsed.value)
    : refused(refusal(HorsiesErrorCode.KEY_HORIZON_INVALID, path, keyHorizonRule(parsed.error), [KEY_HORIZON_HELP]));
}

/** The refusals of a checked value: none for an accepted one. Pure. */
function refusalsOf<T>(checked: Checked<T>): readonly HorsiesError[] {
  return checked.kind === "refused" ? checked.refusals : [];
}

/** The app databases of `entries` (none when left out), or the refusal at `path` with `CONFIG_INVALID_APP_DATABASES`. */
function checkedAppDatabases(entries: Readonly<Record<string, AppDatabase>> | undefined, path: string): Checked<AppDatabases> {
  if (entries === undefined) {
    return accepted(NO_APP_DATABASES);
  }

  const parsed = parseAppDatabases(entries);

  return parsed.ok
    ? accepted(parsed.value)
    : refused(
        refusal(HorsiesErrorCode.CONFIG_INVALID_APP_DATABASES, path, appDatabasesRefusedText(parsed.error), [APP_DATABASES_HELP]),
      );
}

/** How to declare app databases that the parse accepts. */
const APP_DATABASES_HELP =
  "name each entry with 1 to 63 bytes of [a-z][a-z0-9_]* (at most 64 entries), each value AppDatabase.sameAsHorsiesDatabase()";

/** The JSON text of the core's `AppConfig` of a parsed config. Pure. */
export function coreAppConfigJson(config: AppConfig): string {
  return config.coreConfigJson;
}

/** The queues of a parsed config. Pure. */
export function queueSetup(config: AppConfig): QueueSetup {
  return config.queues;
}

/** Whether a send of the app resends after a transient database error. Pure. */
export function resendOnTransientError(config: AppConfig): boolean {
  return config.resendOnTransientError;
}

/** The core's `AppConfig` object of `input`, in the order of the core's fields. */
function coreConfigObject(
  input: AppConfigInput,
  environment: EnvironmentRead,
  horizon: Checked<KeyHorizonMicros>,
  appDatabases: Checked<AppDatabases>,
): Checked<ConfigObject> {
  return checkedObject([
    queueEntries(input),
    entry("database", databaseJson(input.database, environment, "database")),
    entry(
      "database_outage_tolerance",
      outageToleranceJson(input.databaseOutageTolerance, "databaseOutageTolerance"),
    ),
    // The core reads the horizon as a count of microseconds.
    entry("idempotency_key_horizon_micros", mapChecked(horizon, (micros): ConfigJson => micros)),
    optionalEntry("cluster_wide_cap", input.clusterWideCap, (cap) => clusterCapJson(cap, "clusterWideCap")),
    claimEntries(input.claim, "claim"),
    optionalEntry("max_claim_renew_age_ms", input.maxClaimRenewAgeMs, (value) =>
      checkedInteger(value, PREFETCH_U32, "maxClaimRenewAgeMs"),
    ),
    optionalEntry("payload", input.payload, (payload) => payloadJson(payload, "payload")),
    optionalEntry("recovery", input.recovery, (recovery) => recoveryJson(recovery, "recovery")),
    optionalEntry("retention", input.retention, (retention) => retentionJson(retention, "retention")),
    optionalEntry("resilience", input.resilience, (resilience) => resilienceJson(resilience, "resilience")),
    optionalEntry("worker_profiles", input.workerProfiles, (profiles) =>
      workerProfilesJson(profiles, "workerProfiles"),
    ),
    entry("resend_on_transient_error", accepted(input.resendOnTransientError === true)),
    optionalEntry("app_databases", input.appDatabases, () =>
      mapChecked(appDatabases, (databases): ConfigJson => appDatabasesManifest(databases)),
    ),
  ]);
}

/** The core's tagged `cluster_wide_cap` value of a cap setting. Pure. */
function clusterCapJson(cap: ClusterCapSetting, path: string): Checked<ConfigJson> {
  switch (cap.kind) {
    case "clusterCap":
      return checkedObject([
        accepted([["kind", "cluster_cap"]]),
        entry("tasks", checkedInteger(cap.tasks, CLUSTER_CAP_U32, memberPath(path, "tasks"))),
      ]);
    case "noClusterCap":
      return accepted({ kind: "no_cluster_cap" });
    default:
      return unreachable(cap, "clusterCapJson");
  }
}

/**
 * The core's members `prefetch_buffer` and `claim_lease_ms` of a claim mode; none when the config leaves the mode out.
 * Pure.
 */
function claimEntries(claim: ClaimMode | undefined, path: string): Checked<readonly JsonEntry[]> {
  if (claim === undefined) {
    return accepted([]);
  }

  switch (claim.kind) {
    case "hardCap":
      return checkedEntries([
        accepted([["prefetch_buffer", HARD_CAP_PREFETCH_BUFFER]]),
        optionalEntry("claim_lease_ms", claim.leaseMs, (value) =>
          checkedInteger(value, PREFETCH_U32, memberPath(path, "leaseMs")),
        ),
      ]);
    case "softCap":
      return checkedEntries([
        entry(
          "prefetch_buffer",
          checkedInteger(claim.prefetchBuffer, SOFT_CAP_PREFETCH_BUFFER, memberPath(path, "prefetchBuffer")),
        ),
        entry("claim_lease_ms", checkedInteger(claim.leaseMs, PREFETCH_U32, memberPath(path, "leaseMs"))),
      ]);
    default:
      return unreachable(claim, "claimEntries");
  }
}

/** The parsed config of an accepted input, its core object and its key horizon. Pure. */
function appConfigOf(
  input: AppConfigInput,
  core: ConfigObject,
  keyHorizon: KeyHorizonMicros,
  appDatabases: AppDatabases,
): AppConfig {
  const config = {
    queues: queueSetupOf(input),
    resendOnTransientError: input.resendOnTransientError === true,
    schemaMode: schemaModeOf(input.schemaMode),
    logFormat: logFormatOf(input.logFormat),
    keyHorizon,
    coreConfigJson: JSON.stringify(core),
    appDatabases,
  };

  return Object.freeze(Object.defineProperty(config, "coreConfigJson", { enumerable: false }));
}
