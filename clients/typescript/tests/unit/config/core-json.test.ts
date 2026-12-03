// The core's config text of a parsed config: the serde form of `AppConfig` (`core/src/core/config/*.rs`), and the
// queues of the config.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  type AppConfig,
  type AppConfigInput,
  coreAppConfigJson,
  parseAppConfig,
  queueSetup,
  resendOnTransientError,
} from "../../../horsies/src/config/app-config.ts";
import { ByteSize, OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";

const DATABASE_URL = "postgresql://horsies@127.0.0.1:55432/horsies";
const SESSION_URL = "postgresql://horsies@127.0.0.1:55433/horsies";

/** A parsed config of an input that the parse must accept. The environment holds `SESSION_URL`. */
function parsed(input: AppConfigInput): AppConfig {
  const outcome = parseAppConfig(input, (name) => (name === "SESSION_URL" ? SESSION_URL : undefined));

  assert.equal(outcome.ok, true, outcome.ok ? "" : JSON.stringify(outcome.error));

  if (!outcome.ok) {
    throw new Error("the config must be accepted");
  }

  return outcome.value;
}

const FULL_INPUT: AppConfigInput = {
  queueMode: "custom",
  customQueues: [
    { name: "urgent", priority: 1, maxConcurrency: { kind: "cap", tasks: 10 } },
    { name: "bulk", priority: 90, maxConcurrency: { kind: "noCap" } },
    { name: "standard", priority: 50 },
  ],
  database: {
    databaseUrl: { kind: "value", value: DATABASE_URL },
    connection: { kind: "pgbouncerTransaction", sessionDatabaseUrl: { kind: "fromEnv", name: "SESSION_URL" } },
    poolPrePing: false,
    workerPoolPrePing: true,
    poolSize: 8,
    maxOverflow: 2,
    retainRerunInputDefault: "keep",
    poolTimeoutSeconds: 15,
    poolRecycle: { kind: "after", seconds: 600 },
    echo: true,
    tcpKeepalives: { kind: "on", idleSeconds: 60, intervalSeconds: 5, probes: 4 },
    tcpUserTimeout: { kind: "after", milliseconds: 20_000 },
  },
  databaseOutageTolerance: OutageTolerance.tolerate({ durationMs: 60_000, heldResultsBudget: ByteSize.mebibytes(256) }),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
  clusterWideCap: { kind: "clusterCap", tasks: 200 },
  claim: { kind: "softCap", prefetchBuffer: 4, leaseMs: 30_000 },
  maxClaimRenewAgeMs: 600_000,
  payload: { warnBytes: { kind: "noBound" }, rejectBytes: { kind: "bytes", bytes: 4_194_304 } },
  recovery: {
    requeueStaleClaimed: false,
    claimedStaleThresholdMs: 120_000,
    failStaleRunning: true,
    terminateOrphanedWorkflowTasks: false,
    orphanTaskAuditIntervalMs: 3_600_000,
    runningStaleThresholdMs: 300_000,
    finalizingStaleThresholdMs: 300_000,
    crashedWorkerRecoveryGraceMs: 10_000,
    finalizationQuarantineAfterAttempts: 5,
    workflowRecoveryFailureLimit: 20,
    noCapableWorkerGraceMs: 60_000,
    checkIntervalMs: 30_000,
    runnerHeartbeatIntervalMs: 15_000,
    claimerHeartbeatIntervalMs: 20_000,
    workerStateSnapshotIntervalMs: 5000,
  },
  retention: {
    workerStateRetention: { kind: "hours", hours: 48 },
    terminalRecordRetention: { kind: "noPruning" },
    pausedWorkflowCancelAfter: { kind: "after", age: Temporal.Duration.from({ days: 2, microseconds: 1500 }) },
    historyLeafHorizonDays: 4,
    heartbeatLeafHorizonHours: 12,
    retentionPeriods: [{ days: 7 }, { days: 90 }],
    queueRetention: { urgent: { kind: "forever" }, bulk: { kind: "days", days: 14 } },
    partitionMaintenanceIntervalSeconds: 600,
    retentionSweepIntervalSeconds: 120,
    retentionDeleteBatchSize: 1000,
  },
  resilience: {
    databaseRetryInitialMs: 200,
    databaseRetryMaxMs: 10_000,
    databaseRetryMaxAttempts: { kind: "noLimit" },
    notifyPollIntervalMs: 2000,
  },
  workerProfiles: {
    default: { isolated: { kind: "isolatedChildren", count: 2 }, heldResultsBudget: ByteSize.mebibytes(64) },
  },
  resendOnTransientError: true,
};

/** The serde form of `FULL_INPUT`. */
const FULL_CORE_OBJECT = {
  queue_mode: "custom",
  custom_queues: [
    { name: "urgent", priority: 1, max_concurrency: 10 },
    { name: "bulk", priority: 90, max_concurrency: null },
    { name: "standard", priority: 50 },
  ],
  database: {
    database_url: DATABASE_URL,
    session_database: { kind: "SEPARATE", url: SESSION_URL },
    pgbouncer_transaction_mode: true,
    pool_pre_ping: false,
    worker_pool_pre_ping: true,
    pool_size: 8,
    max_overflow: 2,
    retain_rerun_input_default: true,
    pool_timeout_seconds: 15,
    pool_recycle: { kind: "AFTER_SECONDS", seconds: 600 },
    echo: true,
    tcp_keepalives: { kind: "ON", idle_seconds: 60, interval_seconds: 5, probes: 4 },
    tcp_user_timeout: { kind: "AFTER", milliseconds: 20_000 },
  },
  database_outage_tolerance: { kind: "tolerate", duration_ms: 60_000, held_results_budget_bytes: 268_435_456 },
  idempotency_key_horizon_micros: 86_400_000_000,
  cluster_wide_cap: { kind: "cluster_cap", tasks: 200 },
  prefetch_buffer: 4,
  claim_lease_ms: 30_000,
  max_claim_renew_age_ms: 600_000,
  payload: { warn_bytes: null, reject_bytes: 4_194_304 },
  recovery: {
    requeue_stale_claimed: false,
    claimed_stale_threshold_ms: 120_000,
    fail_stale_running: true,
    terminate_orphaned_workflow_tasks: false,
    orphan_task_audit_interval_ms: 3_600_000,
    running_stale_threshold_ms: 300_000,
    finalizing_stale_threshold_ms: 300_000,
    crashed_worker_recovery_grace_ms: 10_000,
    finalization_quarantine_after_attempts: 5,
    workflow_recovery_failure_limit: 20,
    no_capable_worker_grace_ms: 60_000,
    check_interval_ms: 30_000,
    runner_heartbeat_interval_ms: 15_000,
    claimer_heartbeat_interval_ms: 20_000,
    worker_state_snapshot_interval_ms: 5000,
  },
  retention: {
    worker_state_retention_hours: 48,
    terminal_record_retention_hours: null,
    paused_workflow_cancel_after: [172_800, 1_500_000],
    history_leaf_horizon_days: 4,
    heartbeat_leaf_horizon_hours: 12,
    retention_periods: [
      [604_800, 0],
      [7_776_000, 0],
    ],
    queue_retention: { urgent: null, bulk: [1_209_600, 0] },
    partition_maintenance_interval_seconds: 600,
    retention_sweep_interval_seconds: 120,
    retention_delete_batch_size: 1000,
  },
  resilience: {
    database_retry_initial_ms: 200,
    database_retry_max_ms: 10_000,
    database_retry_max_attempts: 0,
    notify_poll_interval_ms: 2000,
  },
  worker_profiles: { default: { isolated: { kind: "isolated_children", count: 2 }, held_results_budget: 67_108_864 } },
  resend_on_transient_error: true,
};

describe("coreAppConfigJson", () => {
  test("a config with every field gives the serde form of the core's AppConfig", () => {
    assert.deepEqual(JSON.parse(coreAppConfigJson(parsed(FULL_INPUT))), FULL_CORE_OBJECT);
  });

  test("a config with only a database URL and no outage tolerance gives those and the resend flag; the core fills every other default", () => {
    const config = parsed({ database: { databaseUrl: { kind: "value", value: DATABASE_URL } }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }) });

    assert.equal(
      coreAppConfigJson(config),
      `{"database":{"database_url":"${DATABASE_URL}"},"database_outage_tolerance":{"kind":"none"},"idempotency_key_horizon_micros":86400000000,"resend_on_transient_error":false}`,
    );
  });

  test("no cluster-wide cap writes the core's no_cluster_cap tag", () => {
    const config = parsed({
      database: { databaseUrl: { kind: "value", value: DATABASE_URL } },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      clusterWideCap: { kind: "noClusterCap" },
    });

    assert.deepEqual(JSON.parse(coreAppConfigJson(config)).cluster_wide_cap, { kind: "no_cluster_cap" });
  });

  test("a direct connection whose session uses the database URL writes the core's SAME_AS_DATABASE_URL tag", () => {
    const config = parsed({
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      database: {
        databaseUrl: { kind: "value", value: DATABASE_URL },
        connection: { kind: "direct", sessionDatabase: { kind: "sameAsDatabaseUrl" } },
      },
    });

    assert.deepEqual(JSON.parse(coreAppConfigJson(config)).database, {
      database_url: DATABASE_URL,
      session_database: { kind: "SAME_AS_DATABASE_URL" },
      pgbouncer_transaction_mode: false,
    });
  });

  test("a direct connection with a separate session database gives the session URL and no PgBouncer mode", () => {
    const config = parsed({
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      database: {
        databaseUrl: { kind: "value", value: DATABASE_URL },
        connection: { kind: "direct", sessionDatabase: { kind: "separate", url: { kind: "fromEnv", name: "SESSION_URL" } } },
      },
    });

    assert.deepEqual(JSON.parse(coreAppConfigJson(config)).database, {
      database_url: DATABASE_URL,
      session_database: { kind: "SEPARATE", url: SESSION_URL },
      pgbouncer_transaction_mode: false,
    });
  });

  test("the hard cap mode gives a prefetch buffer of 0, and its lease only when the config gives one", () => {
    const withoutLease = parsed({ database: { databaseUrl: { kind: "value", value: DATABASE_URL } }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), claim: { kind: "hardCap" } });

    const withLease = parsed({
      database: { databaseUrl: { kind: "value", value: DATABASE_URL } },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      claim: { kind: "hardCap", leaseMs: 90_000 },
    });

    assert.equal(
      coreAppConfigJson(withoutLease),
      `{"database":{"database_url":"${DATABASE_URL}"},"database_outage_tolerance":{"kind":"none"},"idempotency_key_horizon_micros":86400000000,"prefetch_buffer":0,"resend_on_transient_error":false}`,
    );
    assert.equal(
      coreAppConfigJson(withLease),
      `{"database":{"database_url":"${DATABASE_URL}"},"database_outage_tolerance":{"kind":"none"},"idempotency_key_horizon_micros":86400000000,"prefetch_buffer":0,"claim_lease_ms":90000,"resend_on_transient_error":false}`,
    );
  });

  test("a custom queue that names no priority has no priority member: the core's default applies", () => {
    const config = parsed({
      database: { databaseUrl: { kind: "value", value: DATABASE_URL } },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      queueMode: "custom",
      customQueues: [{ name: "bulk" }],
    });

    assert.equal(coreAppConfigJson(config).includes('"custom_queues":[{"name":"bulk"}]'), true);
  });

  test("a queue named __proto__ in the queue retention is a member of the text", () => {
    const config = parsed({
      database: { databaseUrl: { kind: "value", value: DATABASE_URL } },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      retention: { queueRetention: { ["__proto__"]: { kind: "forever" } } },
    });

    assert.equal(coreAppConfigJson(config).includes('"queue_retention":{"__proto__":null}'), true);
  });
});

describe("queueSetup", () => {
  test("a config with no queue mode has the default queue", () => {
    assert.deepEqual(queueSetup(parsed({ database: { databaseUrl: { kind: "value", value: DATABASE_URL } }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }) })), {
      kind: "default",
    });
  });

  test("a custom config has each queue by name, and a queue with no cap of its own has the core's default", () => {
    const setup = queueSetup(parsed(FULL_INPUT));

    assert.equal(setup.kind, "custom");

    if (setup.kind !== "custom") {
      return;
    }

    assert.deepEqual([...setup.queues.keys()], ["urgent", "bulk", "standard"]);
    assert.deepEqual(setup.queues.get("urgent"), {
      name: "urgent",
      maxConcurrency: { kind: "cap", tasks: 10 },
    });
    assert.deepEqual(setup.queues.get("standard")?.maxConcurrency, { kind: "coreDefault" });
  });
});

describe("resendOnTransientError", () => {
  test("the flag is the config's, and off when the config leaves it out", () => {
    assert.equal(resendOnTransientError(parsed(FULL_INPUT)), true);
    assert.equal(resendOnTransientError(parsed({ database: { databaseUrl: { kind: "value", value: DATABASE_URL } }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }) })), false);
  });
});
