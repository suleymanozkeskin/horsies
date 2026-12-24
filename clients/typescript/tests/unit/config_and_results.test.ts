import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  Cap,
  ChangeOf,
  check,
  defineDurableFunction,
  definePublishedValue,
  defineTask,
  Duration,
  err,
  h,
  Horsies,
  HorsiesDefect,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  RunFilter,
  TaskRunId,
  TaskRunRef,
  WorkflowRunId,
  DurableRunRef,
} from "../../horsies/src/index.ts";
import type { Cluster, SignalAwaitingReply } from "../../horsies/src/index.ts";
import type { RefusalRecord, WireJsonObject } from "../../horsies/src/_catalog/wire_common.ts";
import { getAddon, unwrapSync } from "../../horsies/src/engine/bridge.ts";
import { refusalFromRecord } from "../../horsies/src/engine/results.ts";
import { brand } from "../../horsies/src/engine/types.ts";
import { refusalRecordOf } from "../support/refusal_records.ts";

const VALID_DB_URL = "postgresql://postgres:secret@127.0.0.1:5432/horsies_test";
const VALID_SESSION_URL = "postgresql://postgres:secret@127.0.0.1:5433/horsies_test";
const VALID_APP_DB_URL = "postgresql://postgres:secret@127.0.0.1:5434/app_db";
const SAMPLE_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";

const defaultQueue = Queue("default", { priority: 1 });
const statusPub = definePublishedValue({ name: "status", value: h.string() });

const sampleTask = defineTask({
  name: "sample_task",
  input: h.string(), output: h.string(),
  execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
  published: [statusPub],
});

const sampleWorkflow = defineDurableFunction({
  name: "sample_wf",
  version: 1,
  input: h.string(), output: h.string(),
  execution: "SHARED_ASYNC", queue: defaultQueue,
  deadline: Duration.minutes(5),
  retention: Retention.days(7),
  published: [statusPub],
});

const taskOnlyDefs = DefinitionsForTasks();
const fullDefs = DefinitionsForTasksAndWorkflows();

function DefinitionsForTasks() {
  // Using Horsies.create definitions helper inline via `defineTask` + `implement`.
  return createBundle(false);
}

function DefinitionsForTasksAndWorkflows() {
  return createBundle(true);
}

import { Definitions } from "../../horsies/src/index.ts";

function createBundle(withWorkflow: boolean, cluster: Cluster = {}) {
  return Definitions({
    tasks: [implement(sampleTask, async (_attempt, input) => ok(input))],
    workflows: withWorkflow ? [implement(sampleWorkflow, async (_ctx, input) => ok(input))] : [],
    cluster,
  });
}

/** A refusal of the core with a code of its own. */
function domainRecord(code: string, payload: WireJsonObject = {}): RefusalRecord {
  return refusalRecordOf({ code, payload });
}

describe("Horsies.create pure configuration validation", () => {
  it("accepts a valid sender-only configuration", async () => {
    const res = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      refuseSendsAndStarts: false,
    });

    assert.equal(res.kind, "OK", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));
    await res.value.close();
  });

  it("accepts a full worker configuration with sharedAsync, isolated, childProcessStart, workflows, cluster, scheduler, appDatabases, telemetry, and valueCodec", async () => {
    const res = Horsies.create(createBundle(true, {
      storedValueLimitBytes: 4 * 1024 * 1024,
      repeatRecords: Duration.days(2),
      workerSnapshots: Duration.days(7),
      incidentRecords: Duration.days(30),
      batchesAtOnce: 4,
      lockEntriesForOtherApps: 1000,
      clusterCap: Cap.atMost(32),
    }), {
      database: {
        url: VALID_DB_URL,
        poolerSessionUrl: VALID_SESSION_URL,
        poolSize: 10,
        acquireTimeout: Duration.seconds(15),
        recycleAfter: Duration.minutes(30),
        tcpUserTimeout: Duration.seconds(20),
      },
      worker: {
        name: "worker-primary",
        sharedAsync: {
          count: 2,
          seatsPerProcess: 8,
          maxDrainTime: Duration.seconds(15),
          databaseStepConnections: 2,
          recycleAfterCount: 500,
          recycleAboveMemoryBytes: 512 * 1024 * 1024,
        },
        isolated: {
          count: 1,
          recycleAfterCount: 100,
        },
        workflows: {
          wakeUpCrashLimit: 3,
          wakeUpTimeLimit: Duration.seconds(60),
          wakeUpTimeSlice: Duration.seconds(10),
          linger: Duration.seconds(2),
        },
        childProcessStart: {
          run: async () => {},
          maxDuration: Duration.seconds(5),
        },
        claimLease: Duration.seconds(60),
        beatInterval: Duration.seconds(20),
        selfStopAfter: Duration.seconds(90),
        livenessMargin: Duration.seconds(30),
        shutdownWaitLimit: Duration.seconds(120),
      },
      scheduler: {
        checkInterval: Duration.seconds(2),
      },
      appDatabases: [
        {
          name: "billing",
          url: VALID_APP_DB_URL,
          schema: "public",
          relayWake: { kind: "LISTEN_ON_DATABASE_URL" },
        },
        {
          name: "analytics",
          url: VALID_APP_DB_URL,
          relayWake: { kind: "LISTEN_ON_SESSION_URL", url: VALID_SESSION_URL },
        },
        {
          name: "reporting",
          url: VALID_APP_DB_URL,
          relayWake: { kind: "POLL", every: Duration.milliseconds(500) },
        },
      ],
      telemetry: {
        logs: "JSON",
        metricsPort: 9090,
        otlpTraceEndpoint: "http://127.0.0.1:4318",
      },
      valueCodec: {
        encode: (plain) => plain,
        decode: (encoded) => encoded,
      },
    });

    assert.equal(res.kind, "OK", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));
    await res.value.close();
  });

  it("rejects empty or malformed database URL with DATABASE_URL_MALFORMED", () => {
    const emptyRes = Horsies.create(taskOnlyDefs, { database: { url: "" } });

    assert.equal(emptyRes.kind, "ERR");
    assert.ok(emptyRes.error.problems.some((p) => p.code === "DATABASE_URL_MALFORMED"));

    const badRes = Horsies.create(taskOnlyDefs, { database: { url: "not-a-postgres-url" } });

    assert.equal(badRes.kind, "ERR");
    assert.ok(badRes.error.problems.some((p) => p.code === "DATABASE_URL_MALFORMED"));
  });

  it("rejects poolerSessionUrl equal to database url", () => {
    const res = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL, poolerSessionUrl: VALID_DB_URL },
    });

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "POOLER_SESSION_URL_EQUALS_DATABASE_URL"));
  });

  it("a refused worker name has the code of its length or of its characters", () => {
    const refused = [
      ["", "NAME_INVALID"],
      ["w".repeat(256), "NAME_INVALID"],
      ["my\nworker", "NAME_TEXT_INVALID"],
      ["orders\u0085", "NAME_TEXT_INVALID"],
    ] as const;

    for (const [name, code] of refused) {
      const created = Horsies.create(taskOnlyDefs, {
        database: { url: VALID_DB_URL },
        worker: { name, sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(15) } },
      });

      assert.equal(created.kind, "ERR", name);
      assert.deepEqual(created.error.problems.map((problem) => [problem.code, problem.subject.text]), [[code, "worker"]], name);
    }
  });

  it("a worker name is a free text", () => {
    for (const name of ["my worker", "-orders", "wörker", "w".repeat(255)]) {
      const created = Horsies.create(taskOnlyDefs, {
        database: { url: VALID_DB_URL },
        worker: { name, sharedAsync: { count: 1, seatsPerProcess: 1, maxDrainTime: Duration.seconds(15) } },
      });

      assert.equal(created.kind, "OK", name);
    }
  });

  it("rejects out-of-range database tcpUserTimeout and worker sharedAsync.count", () => {
    const hugeTcpTimeout = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL, tcpUserTimeout: Duration.days(60) },
    });

    assert.equal(hugeTcpTimeout.kind, "ERR");
    assert.ok(hugeTcpTimeout.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND"));

    const zeroChildCount = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      worker: {
        name: "zero-child-count",
        sharedAsync: {
          count: 0,
          seatsPerProcess: 4,
          maxDrainTime: Duration.seconds(10),
        },
      },
    });

    assert.equal(zeroChildCount.kind, "ERR");
    assert.ok(zeroChildCount.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND"));
  });

  it("rejects OTLP text, app schema, relay poll and queue priority outside the bridge bounds as INVALID_CONFIG", () => {
    const otlp = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      telemetry: { otlpTraceEndpoint: "" },
    });

    assert.equal(otlp.kind, "ERR");
    assert.ok(otlp.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND" && p.subject.text === "config telemetry.otlp_trace"));

    const schema = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      appDatabases: [{
        name: "ledger",
        url: VALID_APP_DB_URL,
        schema: "",
        relayWake: { kind: "LISTEN_ON_DATABASE_URL" },
      }],
    });

    assert.equal(schema.kind, "ERR");
    assert.ok(schema.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND" && p.subject.text === "config app_databases.ledger.schema"));

    const poll = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      appDatabases: [{
        name: "ledger",
        url: VALID_APP_DB_URL,
        relayWake: { kind: "POLL", every: Duration.milliseconds(99) },
      }],
    });

    assert.equal(poll.kind, "ERR");
    assert.ok(poll.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND" && p.subject.text === "config app_databases.ledger.relay_wake.every_micros"));

    const negativePoll = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      appDatabases: [{
        name: "ledger",
        url: VALID_APP_DB_URL,
        relayWake: { kind: "POLL", every: Duration.microseconds(-1) },
      }],
    });

    assert.equal(negativePoll.kind, "ERR");
    assert.ok(negativePoll.error.problems.some((p) => p.code === "DURATION_NOT_ABOVE_ZERO" && p.subject.text === "config appDatabases[0].relayWake.every"));

    const wideQueue = Queue("wide", { priority: 32_768 });

    const task = defineTask({
      name: "wide_priority_task",
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: wideQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const defs = Definitions({ tasks: [implement(task, async () => ok(null))], workflows: [] });
    const priority = Horsies.create(defs, { database: { url: VALID_DB_URL } });

    assert.equal(priority.kind, "ERR");
    assert.ok(priority.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND" && p.subject.text === "queue wide"));
    assert.equal(check(defs).kind, "ERR");
  });

  it("rejects worker with no child processes (WORKER_HAS_NO_CHILD_PROCESSES)", () => {
    const res = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      worker: { name: "empty-worker" },
    });

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "WORKER_HAS_NO_CHILD_PROCESSES"));
  });

  it("reports WORKER_HAS_NO_SEAT_FOR_TASK_MODE when the worker has no isolated seat", () => {
    const isolated = defineTask({
      name: "isolated_task",
      input: h.string(), output: h.string(),
      execution: "ISOLATED", queue: defaultQueue,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(1),
    });

    const defs = Definitions({
      tasks: [implement(isolated, async (_attempt, input) => ok(input))],
      workflows: [],
    });

    const res = Horsies.create(defs, {
      database: { url: VALID_DB_URL },
      worker: {
        name: "shared-only",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
      },
    });

    assert.equal(res.kind, "ERR");

    if (res.kind === "ERR") {
      assert.ok(res.error.problems.some((p) => p.code === "WORKER_HAS_NO_SEAT_FOR_TASK_MODE"));
    }
  });

  it("rejects worker with workflows in definitions but missing workflows policy", () => {
    const res = Horsies.create(fullDefs, {
      database: { url: VALID_DB_URL },
      worker: {
        name: "missing-wf-policy",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
      },
    });

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "WORKFLOW_POLICY_MISSING"));
  });

  it("rejects clusterCap combined with non-zero prefetchBuffer (CLUSTER_CAP_WITH_PREFETCH)", () => {
    const res = Horsies.create(createBundle(false, { clusterCap: Cap.atMost(10) }), {
      database: { url: VALID_DB_URL },
      worker: {
        name: "cap-and-prefetch",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
        prefetchBuffer: 4,
      },
    });

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "CLUSTER_CAP_WITH_PREFETCH"));
  });

  it("rejects invalid clusterCap limit", () => {
    const res = Horsies.create(createBundle(false, { clusterCap: Cap.atMost(0) }), {
      database: { url: VALID_DB_URL },
      worker: {
        name: "bad-cap",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
      },
    });

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND"));
  });

  it("rejects selfStopAfter <= beatInterval and wakeUpTimeSlice + linger >= wakeUpTimeLimit", () => {
    const resBeat = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      worker: {
        name: "bad-beat",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
        beatInterval: Duration.seconds(30),
        selfStopAfter: Duration.seconds(20),
      },
    });

    assert.equal(resBeat.kind, "ERR");
    assert.ok(resBeat.error.problems.some((p) => p.code === "SELF_STOP_NOT_ABOVE_BEAT_INTERVAL"));

    const resWake = Horsies.create(fullDefs, {
      database: { url: VALID_DB_URL },
      worker: {
        name: "bad-wake",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
        workflows: {
          wakeUpCrashLimit: 3,
          wakeUpTimeLimit: Duration.seconds(10),
          wakeUpTimeSlice: Duration.seconds(8),
          linger: Duration.seconds(4),
        },
      },
    });

    assert.equal(resWake.kind, "ERR");
    assert.ok(
      resWake.error.problems.some((p) => p.code === "WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT"),
    );
  });

  it("lists a selfStopAfter that is not above the beatInterval together with a refused claimLease of the same section", () => {
    const res = Horsies.create(taskOnlyDefs, {
      database: { url: VALID_DB_URL },
      worker: {
        name: "two-in-recovery",
        sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
        beatInterval: Duration.seconds(30),
        selfStopAfter: Duration.seconds(30),
        claimLease: Duration.hours(2),
      },
    });

    assert.equal(res.kind, "ERR");

    const codes = res.error.problems.map((p) => p.code);

    assert.ok(codes.includes("VALUE_OUT_OF_BOUND"), codes.join(","));
    assert.ok(codes.includes("SELF_STOP_NOT_ABOVE_BEAT_INTERVAL"), codes.join(","));
  });
});

describe("ok, err, HorsiesDefect, and refusalFromRecord exhaustive coverage", () => {
  it("constructs ok, err, and HorsiesDefect with subject, cause, message, and Error prototype", () => {
    assert.deepEqual(ok(123), { kind: "OK", value: 123 });
    assert.deepEqual(err("BAD"), { kind: "ERR", error: "BAD" });

    const defect = new HorsiesDefect("TestSurface", "CONTRACT_BROKEN");

    assert.ok(defect instanceof Error);
    assert.ok(defect instanceof HorsiesDefect);
    assert.equal(defect.name, "HorsiesDefect");
    assert.equal(defect.subject, "TestSurface");
    assert.equal(defect.cause, "CONTRACT_BROKEN");
    assert.equal(defect.message, "TestSurface: CONTRACT_BROKEN");
  });

  it("decodes infrastructure refusal classes: TransientError, DeployError, InvalidCall", () => {
    const transient = refusalFromRecord(
      refusalRecordOf({
        refusalClass: "Transient",
        code: "DATABASE_UNREACHABLE",
        target: { kind: "named", named: { name_kind: "TASK", name: "sample_task" } },
      }),
    );

    assert.equal(transient.kind, "TRANSIENT_ERROR");
    assert.equal(transient.code, "DATABASE_UNREACHABLE");
    assert.equal(transient.retry, "LATER");
    assert.deepEqual(transient.subject.target, { kind: "TASK", name: "sample_task" });

    const deploy = refusalFromRecord(refusalRecordOf({ refusalClass: "Deploy", code: "TASK_NOT_REGISTERED" }));

    assert.equal(deploy.kind, "DEPLOY_ERROR");
    assert.equal(deploy.code, "TASK_NOT_REGISTERED");
    assert.equal(deploy.retry, "AFTER_DEPLOYMENT_CHANGE");

    const invalid = refusalFromRecord(
      refusalRecordOf({ refusalClass: "InvalidCall", code: "INPUT_REFUSED", field: "input" }),
    );

    assert.equal(invalid.kind, "INVALID_CALL");
    assert.equal(invalid.code, "INPUT_REFUSED");
    assert.equal(invalid.retry, "AFTER_CALL_CHANGE");

    if (invalid.kind === "INVALID_CALL") {
      assert.equal(invalid.field, "input");
    }
  });

  it("decodes every domain and recovery refusal variant with exact kind, code, retry, and payload fields", () => {
    const addon = getAddon();
    const taskIdText = unwrapSync("formatTaskRunId", () => addon.formatTaskRunId(SAMPLE_UUID)).value!;

    const wfIdText = unwrapSync("formatWorkflowRunId", () =>
      addon.formatWorkflowRunId(SAMPLE_UUID),
    ).value!;

    const qidText = unwrapSync("formatQuarantineId", () =>
      addon.formatQuarantineId(9n, SAMPLE_UUID),
    ).value!;

    const fpText = unwrapSync("formatFeedPosition", () =>
      addon.formatFeedPosition("EVENT", 5n, 1),
    ).value!;

    const tsUs = 1_780_000_000_000_000;

    const keyConflict = refusalFromRecord(
      domainRecord("KEY_CONFLICT", { existing: { kind: "task", id: SAMPLE_UUID } }),
    );

    assert.equal(keyConflict.kind, "KEY_CONFLICT");

    if (keyConflict.kind === "KEY_CONFLICT") {
      assert.equal(keyConflict.run.toText(), taskIdText);
    }

    const otherDef = refusalFromRecord(
      domainRecord("RUN_OF_ANOTHER_DEFINITION", {
        found: { name_kind: "WORKFLOW", name: "other_wf" },
      }),
    );

    assert.equal(otherDef.kind, "RUN_OF_ANOTHER_DEFINITION");
    assert.equal(otherDef.retry, "AFTER_CALL_CHANGE");

    if (otherDef.kind === "RUN_OF_ANOTHER_DEFINITION") {
      assert.deepEqual(otherDef.found, { kind: "WORKFLOW", name: "other_wf" });
    }

    const stepOfWf = refusalFromRecord(
      domainRecord("TASK_RUN_IS_STEP_OF_WORKFLOW_RUN", { workflow_run: SAMPLE_UUID }),
    );

    assert.equal(stepOfWf.kind, "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN");
    assert.equal(stepOfWf.retry, "AFTER_CALL_CHANGE");

    if (stepOfWf.kind === "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN") {
      assert.equal(stepOfWf.workflowRun.toText(), wfIdText);
    }

    const sigDedup = refusalFromRecord(
      domainRecord("SIGNAL_DEDUP_KEY_CONFLICT", { first_sent_at: tsUs }),
    );

    assert.equal(sigDedup.kind, "SIGNAL_DEDUP_KEY_CONFLICT");
    assert.equal(sigDedup.retry, "AFTER_CALL_CHANGE");

    if (sigDedup.kind === "SIGNAL_DEDUP_KEY_CONFLICT") {
      assert.equal(sigDedup.firstSentAt.getTime(), Math.trunc(tsUs / 1_000));
    }

    const schedTaken = refusalFromRecord(domainRecord("SCHEDULE_NAME_TAKEN"));
    assert.equal(schedTaken.kind, "SCHEDULE_NAME_TAKEN");

    const stepLimit = refusalFromRecord(domainRecord("ITEM_LIMIT_REACHED", { items: 1000 }));
    assert.equal(stepLimit.kind, "ITEM_LIMIT_REACHED");

    if (stepLimit.kind === "ITEM_LIMIT_REACHED") {
      assert.equal(stepLimit.items, 1000);
    }

    const rerunChild = refusalFromRecord(
      domainRecord("RERUN_SOURCE_IS_CHILD", { root: SAMPLE_UUID }),
    );

    assert.equal(rerunChild.kind, "RERUN_SOURCE_IS_CHILD");

    if (rerunChild.kind === "RERUN_SOURCE_IS_CHILD") {
      assert.equal(rerunChild.root.toText(), wfIdText);
    }

    const fireTaken = refusalFromRecord(
      domainRecord("FIRE_TIME_TAKEN_BY_ANOTHER_RUN", { run: { kind: "task", id: SAMPLE_UUID } }),
    );

    assert.equal(fireTaken.kind, "FIRE_TIME_TAKEN_BY_ANOTHER_RUN");

    if (fireTaken.kind === "FIRE_TIME_TAKEN_BY_ANOTHER_RUN") {
      assert.equal(fireTaken.run.toText(), taskIdText);
    }

    const newSegOpen = refusalFromRecord(
      domainRecord("NEW_SEGMENT_WITH_OPEN_STEPS", { open_steps: 3 }),
    );

    assert.equal(newSegOpen.kind, "NEW_SEGMENT_WITH_OPEN_STEPS");

    if (newSegOpen.kind === "NEW_SEGMENT_WITH_OPEN_STEPS") {
      assert.equal(newSegOpen.openSteps, 3);
    }

    const verDropsSig = refusalFromRecord(
      domainRecord("VERSION_MOVE_DROPS_BUFFERED_SIGNAL", { signal: "approved" }),
    );

    assert.equal(verDropsSig.kind, "VERSION_MOVE_DROPS_BUFFERED_SIGNAL");

    if (verDropsSig.kind === "VERSION_MOVE_DROPS_BUFFERED_SIGNAL") {
      assert.equal(verDropsSig.signal, "approved");
    }

    const batchItemKeyConflict = refusalFromRecord(
      domainRecord("BATCH_ITEM_KEY_CONFLICT", {
        item: 2,
        existing: { kind: "task", id: SAMPLE_UUID },
      }),
    );

    // v10: a key conflict of one batch item has its own reason.
    assert.equal(batchItemKeyConflict.kind, "BATCH_ITEM_KEY_CONFLICT");

    if (batchItemKeyConflict.kind === "BATCH_ITEM_KEY_CONFLICT") {
      assert.equal(batchItemKeyConflict.item, 2);
    }

    const batchItemInvalid = refusalFromRecord(
      domainRecord("BATCH_ITEM_REFUSED", {
        item: 1,
        cause: { class: "InvalidCall", code: "INPUT_REFUSED", field: "items" },
      }),
    );

    assert.equal(batchItemInvalid.kind, "BATCH_ITEM_REFUSED");

    if (batchItemInvalid.kind === "BATCH_ITEM_REFUSED") {
      assert.equal(batchItemInvalid.item, 1);
      assert.equal(batchItemInvalid.cause.kind, "INVALID_CALL");
    }

    const alreadyEnded = refusalFromRecord(
      domainRecord("RUN_ALREADY_ENDED", { end: "COMPLETED", ended_at: tsUs }),
    );

    assert.equal(alreadyEnded.kind, "RUN_ALREADY_ENDED");
    assert.equal(alreadyEnded.retry, "NEVER");

    if (alreadyEnded.kind === "RUN_ALREADY_ENDED") {
      assert.equal(alreadyEnded.end, "COMPLETED");
      assert.equal(alreadyEnded.endedAt.getTime(), Math.trunc(tsUs / 1_000));
    }

    const sigReplied = refusalFromRecord(
      domainRecord("SIGNAL_ALREADY_REPLIED", { replied_at: tsUs }),
    );

    // v10: a second reply is a defect of the code, not a reason.
    assert.equal(sigReplied.kind, "DEFECT");
    assert.equal(sigReplied.kind === "DEFECT" ? sigReplied.wireCode : "", "SIGNAL_ALREADY_REPLIED");

    const qNotCurrent = refusalFromRecord(
      refusalRecordOf({
        code: "QUARANTINE_NOT_CURRENT",
        payload: { current: { kind: "quarantine", quarantine_id: "9" } },
        target: { kind: "run", run: { kind: "workflow", id: SAMPLE_UUID } },
      }),
    );

    assert.equal(qNotCurrent.kind, "QUARANTINE_NOT_CURRENT");

    if (qNotCurrent.kind === "QUARANTINE_NOT_CURRENT") {
      assert.equal(qNotCurrent.current?.toText(), qidText);
    }

    const feedGap = refusalFromRecord(
      domainRecord("FEED_GAP", { lowest_position: { text: fpText } }),
    );

    assert.equal(feedGap.kind, "FEED_GAP");
    assert.equal(feedGap.retry, "NEVER");

    if (feedGap.kind === "FEED_GAP") {
      assert.equal(feedGap.lowestPosition.toText(), fpText);
    }

    const workerDead = refusalFromRecord(
      domainRecord("WORKER_ALREADY_DECLARED_DEAD", { dead_at: tsUs }),
    );

    assert.equal(workerDead.kind, "WORKER_ALREADY_DECLARED_DEAD");
    assert.equal(workerDead.retry, "NEVER");

    if (workerDead.kind === "WORKER_ALREADY_DECLARED_DEAD") {
      assert.equal(workerDead.deadAt.getTime(), Math.trunc(tsUs / 1_000));
    }

    const limitFull = refusalFromRecord(
      domainRecord("RUN_LIMIT_FULL", { limit: "api_limit", max_open: 5 }),
    );

    assert.equal(limitFull.kind, "RUN_LIMIT_FULL");
    assert.equal(limitFull.retry, "AFTER_TARGET_STATE_CHANGE");

    if (limitFull.kind === "RUN_LIMIT_FULL") {
      assert.equal(limitFull.limit, "api_limit");
      assert.equal(limitFull.maxOpen, 5);
    }

    const batchLimitFull = refusalFromRecord(
      domainRecord("BATCH_ITEM_RUN_LIMIT_FULL", { item: 3, limit: "api_limit" }),
    );

    assert.equal(batchLimitFull.kind, "BATCH_ITEM_RUN_LIMIT_FULL");
    assert.equal(batchLimitFull.retry, "AFTER_TARGET_STATE_CHANGE");

    if (batchLimitFull.kind === "BATCH_ITEM_RUN_LIMIT_FULL") {
      assert.equal(batchLimitFull.item, 3);
      assert.equal(batchLimitFull.limit, "api_limit");
    }

    const cmdState = refusalFromRecord(
      domainRecord("COMMAND_NOT_ALLOWED_IN_STATE", { state: { run_kind: "workflow", state: "PAUSED" } }),
    );

    assert.equal(cmdState.kind, "COMMAND_NOT_ALLOWED_IN_STATE");

    if (cmdState.kind === "COMMAND_NOT_ALLOWED_IN_STATE") {
      assert.equal(cmdState.state, "PAUSED");
    }

    const sigBufFull = refusalFromRecord(
      domainRecord("SIGNAL_BUFFER_FULL", { buffer_limit: 16 }),
    );

    assert.equal(sigBufFull.kind, "SIGNAL_BUFFER_FULL");
    assert.equal(sigBufFull.retry, "AFTER_TARGET_STATE_CHANGE");

    if (sigBufFull.kind === "SIGNAL_BUFFER_FULL") {
      assert.equal(sigBufFull.bufferLimit, 16);
    }

    const keyEnding = refusalFromRecord(domainRecord("KEY_RUN_ENDING", { run: SAMPLE_UUID }));
    assert.equal(keyEnding.kind, "KEY_RUN_ENDING");

    if (keyEnding.kind === "KEY_RUN_ENDING") {
      assert.equal(keyEnding.run.toText(), wfIdText);
    }

    const keyWindow = refusalFromRecord(
      domainRecord("KEY_RUN_ENDED_INSIDE_WINDOW", {
        ended_run: SAMPLE_UUID,
        window_ends_at: tsUs,
      }),
    );

    assert.equal(keyWindow.kind, "KEY_RUN_ENDED_INSIDE_WINDOW");
    assert.equal(keyWindow.retry, "AFTER_TARGET_STATE_CHANGE");

    if (keyWindow.kind === "KEY_RUN_ENDED_INSIDE_WINDOW") {
      assert.equal(keyWindow.endedRun.toText(), wfIdText);
      assert.equal(keyWindow.windowEndsAt.getTime(), Math.trunc(tsUs / 1_000));
    }

    const keyForever = refusalFromRecord(
      domainRecord("KEY_RUN_ENDED_KEY_KEPT_FOREVER", { ended_run: SAMPLE_UUID }),
    );

    assert.equal(keyForever.kind, "KEY_RUN_ENDED_KEY_KEPT_FOREVER");
    assert.equal(keyForever.retry, "AFTER_CALL_CHANGE");

    if (keyForever.kind === "KEY_RUN_ENDED_KEY_KEPT_FOREVER") {
      assert.equal(keyForever.endedRun.toText(), wfIdText);
    }

    const applyRefusedDeploy = refusalFromRecord(
      domainRecord("APPLY_REFUSED", {
        cause: { class: "Deploy", code: "TASK_NOT_REGISTERED" },
      }),
    );

    assert.equal(applyRefusedDeploy.kind, "APPLY_REFUSED");
    assert.equal(applyRefusedDeploy.retry, "AFTER_DEPLOYMENT_CHANGE");

    if (applyRefusedDeploy.kind === "APPLY_REFUSED") {
      assert.equal(applyRefusedDeploy.cause.kind, "DEPLOY_ERROR");
    }

    const applyRefusedInvalid = refusalFromRecord(
      domainRecord("APPLY_REFUSED", {
        cause: { class: "InvalidCall", code: "INPUT_REFUSED", field: "input" },
      }),
    );

    assert.equal(applyRefusedInvalid.kind, "APPLY_REFUSED");

    if (applyRefusedInvalid.kind === "APPLY_REFUSED") {
      assert.equal(applyRefusedInvalid.cause.kind, "INVALID_CALL");
    }

    const outcomeUnknown = refusalFromRecord(
      domainRecord("OUTCOME_UNKNOWN", {
        lost_call: { keying: "UNKEYED", text: "ou_test", new_runs: [{ kind: "task", id: SAMPLE_UUID }] },
      }),
    );

    assert.equal(outcomeUnknown.kind, "LOST_REPLY");
    assert.equal(outcomeUnknown.kind === "LOST_REPLY" ? outcomeUnknown.retry : "", "ONLY_AS_REPEAT");

    const outcomeAgain = refusalFromRecord(domainRecord("OUTCOME_UNKNOWN_CALL_AGAIN"));
    assert.equal(outcomeAgain.kind, "LOST_REPLY");
    assert.equal(outcomeAgain.kind === "LOST_REPLY" ? outcomeAgain.retry : "", "SAME_CALL_AGAIN");

    const outcomeReadsTheState = refusalFromRecord(domainRecord("OUTCOME_UNKNOWN_READS_THE_STATE"));
    assert.equal(outcomeReadsTheState.kind, "LOST_REPLY");
    assert.equal(outcomeReadsTheState.kind === "LOST_REPLY" ? outcomeReadsTheState.retry : "", "SAME_CALL_READS_THE_STATE");

    const outcomeUnknowable = refusalFromRecord(
      domainRecord("OUTCOME_UNKNOWABLE", {
        run_ids: { kind: "runs", runs: [{ kind: "task", id: SAMPLE_UUID }, { kind: "workflow", id: SAMPLE_UUID }] },
      }),
    );

    assert.equal(outcomeUnknowable.kind, "OUTCOME_UNKNOWABLE");
    assert.equal(outcomeUnknowable.retry, "RECONCILE_BY_IDS");

    if (outcomeUnknowable.kind === "OUTCOME_UNKNOWABLE") {
      assert.equal(outcomeUnknowable.runIds.length, 2);
    }

    const callerTxFailed = refusalFromRecord(
      domainRecord("CALLER_TRANSACTION_FAILED", {
        cause: { class: "Transient", code: "DATABASE_TRANSACTION_CONFLICT" },
      }),
    );

    assert.equal(callerTxFailed.kind, "CALLER_TRANSACTION_FAILED");
    assert.equal(callerTxFailed.retry, "AFTER_CALLER_TRANSACTION_RESTART");

    if (callerTxFailed.kind === "CALLER_TRANSACTION_FAILED") {
      assert.equal(callerTxFailed.cause, "DATABASE_TRANSACTION_CONFLICT");
    }

    const simpleCases: readonly [string, string][] = [
      ["TOKEN_OF_ANOTHER_RUN", "AFTER_CALL_CHANGE"],
      ["WAIT_TARGET_RUNS_INSIDE_WAKE_UP", "AFTER_CALL_CHANGE"],
      ["COMMAND_ON_OWN_RUN", "AFTER_CALL_CHANGE"],
      ["VERSION_MOVE_CHANGES_RUN_LIMIT", "AFTER_CALL_CHANGE"],
      ["FEED_POSITION_AHEAD_OF_READER", "AFTER_CALL_CHANGE"],
      ["SCHEDULE_OWNED_BY_CODE", "AFTER_CALL_CHANGE"],
      ["ATTEMPT_LOST_CLAIM", "NEVER"],
      ["RUN_NOT_FOUND", "NEVER"],
      ["RUN_DROPPED_BY_RETENTION", "NEVER"],
      ["SIGNAL_REFUSED_WORKFLOW_RUN_ENDING", "NEVER"],
      ["SCHEDULE_WAS_REMOVED", "NEVER"],
      ["REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED", "NEVER"],
      ["NOT_QUARANTINED", "NEVER"],
      ["RERUN_REFUSED_SOURCE_COMPLETED", "NEVER"],
      ["STEP_NOT_IN_GRAPH", "NEVER"],
      ["ID_RANGE_CLOSED", "NEVER"],
      ["WORKER_NOT_FOUND", "NEVER"],
      ["VALUE_ERASED", "NEVER"],
      ["RUN_NOT_FOUND_MAY_STILL_COMMIT", "AFTER_TARGET_STATE_CHANGE"],
      ["CANCEL_REFUSED_TASK_RUNNING", "AFTER_TARGET_STATE_CHANGE"],
      ["RERUN_REFUSED_SOURCE_NOT_ENDED", "AFTER_TARGET_STATE_CHANGE"],
      ["STEP_NOT_RECORDED_YET", "AFTER_TARGET_STATE_CHANGE"],
      ["GRAPH_NOT_BUILT_YET", "AFTER_TARGET_STATE_CHANGE"],
      ["FEED_READER_NOT_REGISTERED", "AFTER_TARGET_STATE_CHANGE"],
    ];

    for (const [code, expectedRetry] of simpleCases) {
      const refusal = refusalFromRecord(domainRecord(code));

      // SAFETY: every code of this table decodes to a `Reason`, which has `code` and `retry`.
      const reason = refusal as unknown as { readonly kind: string; readonly code: string; readonly retry: string };

      assert.equal(reason.kind, code);
      assert.equal(reason.code, code);
      assert.equal(reason.retry, expectedRetry);
    }

    for (const wireCode of ["OUTPUT_AFTER_LIMIT", "INLINE_STEP_HAS_NO_OUTPUT"]) {
      const defect = refusalFromRecord(domainRecord(wireCode));

      assert.equal(defect.kind, "DEFECT");
      assert.equal(defect.kind === "DEFECT" ? defect.wireCode : "", wireCode);
    }

    assert.throws(
      () => refusalFromRecord(domainRecord("NOT_A_REAL_CODE")),
      { name: "WireDecodeError", subject: "wire decode" },
    );
  });
});

describe("RunFilter (9 builders) and ChangeOf (5 builders)", () => {
  const addon = getAddon();
  const taskIdText = unwrapSync("formatTaskRunId", () => addon.formatTaskRunId(SAMPLE_UUID)).value!;

  const wfIdText = unwrapSync("formatWorkflowRunId", () =>
    addon.formatWorkflowRunId(SAMPLE_UUID),
  ).value!;

  const parsedTaskId = TaskRunId.parse(taskIdText);
  const parsedWfId = WorkflowRunId.parse(wfIdText);

  assert.equal(parsedTaskId.kind, "OK");
  assert.equal(parsedWfId.kind, "OK");

  const taskRef = sampleTask.ref(parsedTaskId.value);
  const wfRef = sampleWorkflow.ref(parsedWfId.value);
  const untypedTaskRef = TaskRunRef.ofId(parsedTaskId.value);
  const untypedWfRef = DurableRunRef.ofId(parsedWfId.value);

  it("takes a state or an end of a run list, and refuses the two together", () => {
    // @ts-expect-error -- SAFETY: a run is in a state, or it ended: the options exclude each other.
    assert.throws(() => RunFilter.workflowRuns({ state: "ACTIVE", end: "FAILED" }), /RunFilter\.workflowRuns.*state and end/u);
    // @ts-expect-error -- SAFETY: a run is in a state, or it ended: the options exclude each other.
    assert.throws(() => RunFilter.taskRuns({ state: "RUNNING", end: "FAILED" }), /RunFilter\.taskRuns.*state and end/u);
  });

  it("constructs all 9 RunFilter builders cleanly", () => {
    const before = new Date("2026-07-01T00:00:00.000Z");

    const f1 = RunFilter.taskRuns({ task: sampleTask, state: "RUNNING", before });
    const f1b = RunFilter.taskRuns({ task: "sample_task", end: "FAILED" });
    const f2 = RunFilter.workflowRuns({ workflow: sampleWorkflow, state: "ACTIVE", before });
    const f2b = RunFilter.workflowRuns({ workflow: "sample_wf", end: "COMPLETED" });

    const f3 = RunFilter.quarantined({
      workflow: sampleWorkflow,
      reasons: ["WORKFLOW_CODE_RAISED", "JOURNAL_MISMATCH"],
      before,
    });

    const f4 = RunFilter.notCompletedTaskRuns({ task: sampleTask, before });
    const f5 = RunFilter.notCompletedWorkflowRuns({ workflow: sampleWorkflow, before });
    const f6 = RunFilter.liveTaskRuns({ task: sampleTask });
    const f7 = RunFilter.childrenOf(wfRef);
    const f8 = RunFilter.stepsOf(wfRef);
    const f9Task = RunFilter.rerunsOf(taskRef);
    const f9Wf = RunFilter.rerunsOf(wfRef);

    for (const filter of [f1, f1b, f2, f2b, f3, f4, f5, f6, f7, f8, f9Task, f9Wf]) {
      assert.ok(Object.isFrozen(filter));
    }
  });

  it("constructs all 5 ChangeOf builders cleanly (end task, end workflow, state, published, reply)", () => {
    const cEndTask = ChangeOf.end(taskRef);
    const cEndTaskUntyped = ChangeOf.end(untypedTaskRef);
    const cEndWf = ChangeOf.end(wfRef);
    const cEndWfUntyped = ChangeOf.end(untypedWfRef);
    const cState = ChangeOf.state(wfRef);
    const cPubTask = ChangeOf.published(taskRef, statusPub);
    const cPubWf = ChangeOf.published(wfRef, statusPub);

    // SAFETY: constructing a minimal branded SignalAwaitingReply stand-in to test ChangeOf.reply builder.
    const fakeSent = {
      [brand]: "SignalAwaitingReply",
      run: parsedWfId.value,
      signal: "approve",
      sentAt: new Date("2026-07-01T00:00:00.000Z"),
    } as unknown as SignalAwaitingReply<string>;

    const cReply = ChangeOf.reply(fakeSent);

    for (const member of [
      cEndTask,
      cEndTaskUntyped,
      cEndWf,
      cEndWfUntyped,
      cState,
      cPubTask,
      cPubWf,
      cReply,
    ]) {
      assert.ok(Object.isFrozen(member));
    }
  });
});
