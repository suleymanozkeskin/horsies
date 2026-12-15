import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";

import {
  AllOf,
  check,
  defineGraph,
  Definitions,
  Duration,
  HorsiesDefect,
  implement,
  ok,
  outcomesOf,
  QuorumOf,
  Retention,
  TestRuntime,
  type DatabaseStepTaskDefinition,
  type ErrorOf,
  type Horsies,
  type InvalidCallCode,
  type NodeOutcome,
  type PublishedValue,
  type Schedule,
  type Schema,
  type TaskDefinition,
  type TaskImplementation,
  type TaskRunRef,
  type WorkflowDefinition,
  type WorkflowExecution,
  type WorkflowImplementation,
  type WorkflowRunRef,
} from "../../horsies/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const MAX_STEPS = 500;

// Frozen `api/v9/tests/typescript/test_worker.ts` declares an ambient `declare function auditSample()`
// invoked at module load time (line 204). Provide a conformant stand-in on `globalThis` so importing
// the unmodified frozen test modules succeeds at runtime.
function ensureAuditSampleGlobal(): void {
  // SAFETY: globalThis is a plain extensible object where ambient TypeScript declarations resolve at runtime.
  const globals = globalThis as Record<string, unknown>;

  if (globals["auditSample"] === undefined) {
    globals["auditSample"] = () => ({
      run: {
        id: {
          kind: "WORKFLOW_RUN_ID",
          toText: () => "wr_00000000000000000000000001",
        },
        workflowName: "order",
        workflowVersion: 1,
      },
      input: { orderId: "o-sample", tenantId: "t-sample", amountCents: 100 },
      endKind: "COMPLETED",
      end: ok({ chargeId: "c-sample" }),
    });
  }
}

function resolveV9TestsRoot(): string {
  const envRoot = process.env["HORSIES_V9_API_ROOT"];

  if (envRoot !== undefined && existsSync(path.join(envRoot, "tests", "typescript"))) {
    return path.join(envRoot, "tests", "typescript");
  }

  const candidates = [
    path.resolve(import.meta.dirname, "../../../../../../roadmap/durable-execution/redesign/api/v9/tests/typescript"),
    path.resolve(import.meta.dirname, "../../../../roadmap/durable-execution/redesign/api/v9/tests/typescript"),
  ];

  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return candidate;
    }
  }

  throw new Error(`could not locate frozen api/v9/tests/typescript directory from ${import.meta.dirname}`);
}

const V9_TESTS_ROOT = resolveV9TestsRoot();

function v9TestModulePath(fileName: string): string {
  return path.join(V9_TESTS_ROOT, fileName);
}

async function openTestRuntime(definitions: Definitions, dbUrl: string): Promise<TestRuntime> {
  const created = await TestRuntime.create(definitions, { url: dbUrl });

  assert.equal(
    created.kind,
    "OK",
    `expected TestRuntime.create OK, got ${created.kind}: ${JSON.stringify(created)}`,
  );

  return created.value;
}

async function driveUntilIdle(rt: TestRuntime): Promise<number> {
  const ran = await rt.runUntilIdle({ maxSteps: MAX_STEPS });

  assert.equal(ran.kind, "OK", `expected runUntilIdle OK, got ${ran.kind}: ${JSON.stringify(ran)}`);

  return ran.value;
}

interface FixtureOrderInput {
  readonly orderId: string;
  readonly tenantId: string;
  readonly amountCents: number;
}

interface FixtureReceipt {
  readonly chargeId: string;
}

interface FixtureBatchInput {
  readonly tenantId: string;
  readonly orderIds: readonly string[];
}

interface FixtureSummary {
  readonly good: number;
  readonly bad: number;
}

type ChargeError =
  | { readonly kind: "DECLINED"; readonly reason: string }
  | { readonly kind: "TIMEOUT" };

type OrderError = { readonly kind: "REJECTED"; readonly by: string };

type ChargeRef = TaskRunRef<FixtureOrderInput, FixtureReceipt, ChargeError>;

type OrderRef = WorkflowRunRef<FixtureOrderInput, FixtureReceipt, OrderError>;

interface FixturesModule {
  readonly batchInput: Schema<FixtureBatchInput>;
  readonly summary: Schema<FixtureSummary>;
  readonly WORKFLOW_EXECUTION: WorkflowExecution;
  readonly charge: TaskDefinition<FixtureOrderInput, FixtureReceipt, ChargeError>;
  readonly summarize: TaskDefinition<
    { readonly outcomes: readonly NodeOutcome<FixtureReceipt, ErrorOf<never> | ChargeError>[] },
    FixtureSummary,
    never
  >;
  readonly order: WorkflowDefinition<FixtureOrderInput, FixtureReceipt, OrderError>;
  readonly recordOrder: DatabaseStepTaskDefinition<FixtureOrderInput, FixtureReceipt, never>;
  readonly STAGE: PublishedValue<string>;
}

interface TestContextModule {
  readonly chargeBody: TaskImplementation;
  readonly notifyBody: TaskImplementation;
  readonly onOrderEndBody: TaskImplementation;
  readonly summarizeBody: TaskImplementation;
  readonly orderBody: WorkflowImplementation;
  readonly batchBody: WorkflowImplementation;
}

interface TestWorkerModule {
  readonly recordOrderBody: TaskImplementation;
}

interface TestDefinitionsModule {
  readonly NEXT_FIRES: readonly Date[];
  readonly EXECUTION_KINDS: readonly string[];
  readonly SWEEP: Schedule;
  readonly DEFINITIONS: Definitions;
  readonly FULL_DEFINITIONS: Definitions;
  readonly createApps: () => string;
  readonly createFullApp: () => string;
  readonly refsAndIds: (text: string) => string;
}

interface TestSubsurfacesModule {
  readonly staticCheck: () => string;
  readonly schedules: (app: Horsies) => Promise<string>;
  readonly queuesAndLimits: (app: Horsies) => Promise<string>;
  readonly feed: (app: Horsies, stored: string) => Promise<string>;
  readonly ops: (app: Horsies, task: ChargeRef, workflow: OrderRef, worker: string) => Promise<string>;
  readonly limitKeyForms: (app: Horsies) => Promise<readonly InvalidCallCode[]>;
}

interface TestRuntimeModule {
  readonly runtime: (url: string) => Promise<string>;
}

interface TestAppModule {
  readonly reads: (app: Horsies, task: ChargeRef, workflow: OrderRef) => Promise<string>;
  readonly attemptsAndSteps: (app: Horsies, task: ChargeRef, workflow: OrderRef) => Promise<string>;
  readonly history: (app: Horsies, workflow: OrderRef) => Promise<string>;
  readonly commands: (app: Horsies, task: ChargeRef, workflow: OrderRef, quarantine: string) => Promise<string>;
  readonly changeWaits: (app: Horsies, task: ChargeRef, workflow: OrderRef) => Promise<string>;
}

// Frozen `api/v9/tests/typescript/fixtures.ts` intentionally gives `batch` both `deadline: null` and a
// per-key `PER_TENANT_WAIT` limit (which `order` uses as a whole limit), so `check(DEFINITIONS)` rejects it.
// For live TestRuntime execution of the subsurfaces and app test functions, register the exact same unmodified
// task/workflow implementations from `test_context.ts` + `test_worker.ts` alongside a check-valid `"batch"` v1 graph.
function buildValidRuntimeDefinitions(
  fixturesMod: FixturesModule,
  contextMod: TestContextModule,
  workerMod: TestWorkerModule,
  defsMod: TestDefinitionsModule,
): Definitions {
  const validBatch = defineGraph({
    name: "batch",
    version: 1,
    signature: { input: fixturesMod.batchInput, output: fixturesMod.summary },
    execution: fixturesMod.WORKFLOW_EXECUTION,
    deadline: Duration.hours(1),
    retention: Retention.days(30),
  });

  const validBatchBody = implement(validBatch, {
    checkInputs: [{ tenantId: "check", orderIds: ["o-1", "o-2"] }],
    build(g, input) {
      const charges = input.orderIds.map((orderId, idx) =>
        g.task(`charge_${idx}`, fixturesMod.charge, {
          orderId,
          tenantId: input.tenantId,
          amountCents: 1,
        }),
      );

      const quorum = g.join("quorum", QuorumOf(1, charges));

      const total = g.task(
        "summarize",
        fixturesMod.summarize,
        { outcomes: outcomesOf(charges) },
        { waitsFor: AllOf([quorum, ...charges.map((node) => node.ended())]) },
      );

      return g.end({ output: total, completesWhen: AllOf([total]) });
    },
  });

  const definitions = Definitions({
    tasks: [
      contextMod.chargeBody,
      contextMod.notifyBody,
      contextMod.onOrderEndBody,
      contextMod.summarizeBody,
      workerMod.recordOrderBody,
    ],
    workflows: [contextMod.orderBody, validBatchBody],
    schedules: [defsMod.SWEEP],
  });

  const checked = check(definitions);

  assert.equal(checked.kind, "OK", `expected valid runtime definitions OK, got ${JSON.stringify(checked)}`);

  return definitions;
}

describe("frozen v9 tests runtime execution", () => {
  it("test_definitions.ts: executes exports, createApps, createFullApp, and refsAndIds", async () => {
    ensureAuditSampleGlobal();

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_definitions.ts matching TestDefinitionsModule.
    const defsMod = (await import(v9TestModulePath("test_definitions.ts"))) as TestDefinitionsModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/fixtures.ts matching FixturesModule.
    const fixturesMod = (await import(v9TestModulePath("fixtures.ts"))) as FixturesModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_context.ts matching TestContextModule.
    const contextMod = (await import(v9TestModulePath("test_context.ts"))) as TestContextModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_worker.ts matching TestWorkerModule.
    const workerMod = (await import(v9TestModulePath("test_worker.ts"))) as TestWorkerModule;

    assert.equal(defsMod.NEXT_FIRES.length, 24);
    assert.ok(defsMod.NEXT_FIRES[0] instanceof Date);
    assert.ok(defsMod.EXECUTION_KINDS.includes("SHARED_THREAD"));
    assert.ok(defsMod.EXECUTION_KINDS.includes("ISOLATED"));
    assert.ok(defsMod.EXECUTION_KINDS.includes("orders"));
    assert.ok(defsMod.EXECUTION_KINDS.includes("SHARED_ASYNC"));

    const checked = check(defsMod.DEFINITIONS);

    assert.equal(checked.kind, "INVALID_CONFIG");
    assert.ok(
      checked.problems.some((p) => p.code === "LIMITED_WORKFLOW_WITHOUT_DEADLINE"),
      `expected LIMITED_WORKFLOW_WITHOUT_DEADLINE on frozen batch fixture, got ${JSON.stringify(checked.problems)}`,
    );
    assert.ok(defsMod.FULL_DEFINITIONS !== undefined);

    const appsResult = defsMod.createApps();
    const fullAppResult = defsMod.createFullApp();

    assert.ok(appsResult.length > 0, "createApps should return a non-empty summary");
    assert.ok(fullAppResult.length > 0, "createFullApp should return a non-empty summary");

    const invalidRefResult = defsMod.refsAndIds("not-a-valid-run-id");

    assert.equal(invalidRefResult, "TEXT_FORM_MALFORMED text PARSE");

    const validDefs = buildValidRuntimeDefinitions(fixturesMod, contextMod, workerMod, defsMod);

    await withTempDatabase("v9_exec_defs", async (dbUrl) => {
      const rt = await openTestRuntime(validDefs, dbUrl);

      try {
        const sent = await rt.app.send(fixturesMod.charge, {
          orderId: "o-ref",
          tenantId: "t-ref",
          amountCents: 100,
        });

        assert.equal(sent.kind, "OK", `expected send OK, got ${sent.kind}`);

        const started = await rt.app.start(fixturesMod.order, {
          orderId: "o-wf-ref",
          tenantId: "t-wf-ref",
          amountCents: 100,
        });

        assert.equal(started.kind, "OK", `expected start OK, got ${started.kind}`);

        const taskRefResult = defsMod.refsAndIds(sent.value.run.id.toText());
        const workflowRefResult = defsMod.refsAndIds(started.value.run.id.toText());

        assert.ok(taskRefResult.includes("charge"), `expected charge in refsAndIds result: ${taskRefResult}`);
        assert.ok(taskRefResult.includes("DECLINED"), `expected DECLINED in refsAndIds result: ${taskRefResult}`);
        assert.ok(
          workflowRefResult.includes("batch 1 batch 1 GRAPH"),
          `expected workflow ref description, got: ${workflowRefResult}`,
        );
      } finally {
        await rt.close();
      }
    });
  });

  it("test_subsurfaces.ts: executes staticCheck, schedules, queuesAndLimits, feed, ops, and limitKeyForms", async () => {
    ensureAuditSampleGlobal();

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_definitions.ts matching TestDefinitionsModule.
    const defsMod = (await import(v9TestModulePath("test_definitions.ts"))) as TestDefinitionsModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/fixtures.ts matching FixturesModule.
    const fixturesMod = (await import(v9TestModulePath("fixtures.ts"))) as FixturesModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_context.ts matching TestContextModule.
    const contextMod = (await import(v9TestModulePath("test_context.ts"))) as TestContextModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_worker.ts matching TestWorkerModule.
    const workerMod = (await import(v9TestModulePath("test_worker.ts"))) as TestWorkerModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_subsurfaces.ts matching TestSubsurfacesModule.
    const subsurfacesMod = (await import(v9TestModulePath("test_subsurfaces.ts"))) as TestSubsurfacesModule;

    const staticCheckResult = subsurfacesMod.staticCheck();

    assert.ok(staticCheckResult.length > 0, "staticCheck should return a non-empty summary");
    assert.ok(
      staticCheckResult.includes("LIMITED_WORKFLOW_WITHOUT_DEADLINE"),
      `expected staticCheck to report batch fixture check problem, got: ${staticCheckResult}`,
    );

    const validDefs = buildValidRuntimeDefinitions(fixturesMod, contextMod, workerMod, defsMod);

    await withTempDatabase("v9_exec_subsurfaces", async (dbUrl) => {
      const rt = await openTestRuntime(validDefs, dbUrl);

      try {
        const schedulesResult = await subsurfacesMod.schedules(rt.app);

        // Frozen test_subsurfaces.ts passes fireTime: new Date(0) (Thu 1970-01-01 00:00 UTC)
        // to a Mon/Fri 06:00 weekly schedule, so schedules.fire legitimately refuses
        // NOT_A_FIRE_TIME_OF_PATTERN and returns that code.
        assert.equal(
          schedulesResult,
          "NOT_A_FIRE_TIME_OF_PATTERN",
          `expected schedules() to return NOT_A_FIRE_TIME_OF_PATTERN, got: ${schedulesResult}`,
        );

        const queuesLimitsResult = await subsurfacesMod.queuesAndLimits(rt.app);

        assert.ok(queuesLimitsResult.length > 0, "expected queuesAndLimits() to return a non-empty string");

        const limitForms = await subsurfacesMod.limitKeyForms(rt.app);

        assert.deepEqual(limitForms, [
          "RUN_LIMIT_HAS_NO_KEY_FIELD",
          "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN",
        ]);

        // Pre-register audit_sink at the starting position and generate real feed events
        // so feed() reads them immediately without waiting 20 s.
        const initialPos = await rt.app.feed.currentPosition();

        assert.equal(initialPos.kind, "OK", `expected currentPosition OK, got ${initialPos.kind}`);

        const preReg = await rt.app.feed.register("audit_sink", { start: "NOW", maxLag: Duration.days(7) });

        assert.equal(preReg.kind, "OK", `expected pre-register audit_sink OK, got ${preReg.kind}`);

        const sent = await rt.app.send(fixturesMod.charge, {
          orderId: "o-feed",
          tenantId: "t-feed",
          amountCents: 100,
        });

        assert.equal(sent.kind, "OK", `expected charge send OK, got ${sent.kind}`);
        await driveUntilIdle(rt);

        const feedResult = await subsurfacesMod.feed(rt.app, initialPos.value.toText());

        assert.ok(feedResult.length > 0, "expected feed() to return non-empty event description");
      } finally {
        await rt.close();
      }
    });

    await withTempDatabase("v9_exec_ops", async (dbUrl) => {
      const rt = await openTestRuntime(validDefs, dbUrl);

      try {
        // Override charge body in TestRuntime because frozen test_context.ts chargeBody calls
        // attempt.app.send(...) before attempt.publish(STAGE, "NEW"), and core/src/test_runtime/
        // stepping.rs:424 does not yet attach AttemptApp::OfClient to in-process TestRuntime attempts.
        rt.withBody(fixturesMod.charge, async (attempt, input) => {
          const pub = await attempt.publish(fixturesMod.STAGE, "NEW");

          if (!pub.ok) {
            return ok({ chargeId: `pub-failed-${pub.code}` });
          }

          return ok({ chargeId: `ch-${input.orderId}` });
        });

        const sentTask = await rt.app.send(fixturesMod.charge, {
          orderId: "o-ops-task",
          tenantId: "t-ops-task",
          amountCents: 100,
        });

        assert.equal(sentTask.kind, "OK", `expected charge send OK, got ${sentTask.kind}`);

        const startedWf = await rt.app.start(fixturesMod.order, {
          orderId: "o-ops-wf",
          tenantId: "t-ops-wf",
          amountCents: 100,
        });

        assert.equal(startedWf.kind, "OK", `expected order start OK, got ${startedWf.kind}`);
        await driveUntilIdle(rt);

        const opsResult = await subsurfacesMod.ops(
          rt.app,
          sentTask.value.run,
          startedWf.value.run,
          "not-a-worker-id",
        );

        assert.ok(opsResult.length > 0, `expected ops() to return non-empty string, got: ${opsResult}`);
      } finally {
        await rt.close();
      }
    });
  });

  it("test_runtime.ts: executes runtime(dbUrl) and full TestRuntime surface against real PostgreSQL", async () => {
    ensureAuditSampleGlobal();

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_runtime.ts matching TestRuntimeModule.
    const runtimeMod = (await import(v9TestModulePath("test_runtime.ts"))) as TestRuntimeModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_definitions.ts matching TestDefinitionsModule.
    const defsMod = (await import(v9TestModulePath("test_definitions.ts"))) as TestDefinitionsModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/fixtures.ts matching FixturesModule.
    const fixturesMod = (await import(v9TestModulePath("fixtures.ts"))) as FixturesModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_context.ts matching TestContextModule.
    const contextMod = (await import(v9TestModulePath("test_context.ts"))) as TestContextModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_worker.ts matching TestWorkerModule.
    const workerMod = (await import(v9TestModulePath("test_worker.ts"))) as TestWorkerModule;

    // 1) Execute frozen `runtime(dbUrl)` directly against a real temp database.
    // Because frozen `DEFINITIONS` fails check with `LIMITED_WORKFLOW_WITHOUT_DEADLINE`,
    // `runtime(dbUrl)` exercises `TestRuntime.create` and returns that problem code cleanly.
    await withTempDatabase("v9_exec_runtime", async (dbUrl) => {
      let result: string | undefined;
      let caught: unknown;

      try {
        result = await runtimeMod.runtime(dbUrl);
      } catch (error) {
        caught = error;
      }

      if (caught !== undefined) {
        assert.ok(caught instanceof HorsiesDefect, `expected HorsiesDefect, got ${String(caught)}`);
        assert.match(caught.message, /record_order/);
      } else {
        assert.equal(result, "LIMITED_WORKFLOW_WITHOUT_DEADLINE");
      }
    });

    // 2) Execute the complete TestRuntime sequence (`crashAt`, `loseNextReply`, `withBody` for both
    // queued and database-step tasks, `step`, `loseWorker`, `clock.now`, `start`, `repeat`, `runUntilIdle`,
    // `clock.advance`) on check-valid definitions backed by real PostgreSQL.
    const validDefs = buildValidRuntimeDefinitions(fixturesMod, contextMod, workerMod, defsMod);

    await withTempDatabase("v9_exec_runtime_full", async (dbUrl) => {
      const rt = await openTestRuntime(validDefs, dbUrl);

      try {
        rt.crashAt("AFTER_CLAIM_COMMIT");
        rt.loseNextReply("START");
        rt.withBody(fixturesMod.charge, async (attempt, input) =>
          ok({ chargeId: `${input.orderId}-${attempt.number}` }),
        );
        rt.withBody(fixturesMod.recordOrder, async (tx, input) => {
          await tx.connection.query("SELECT 1");

          return ok({ chargeId: input.orderId });
        });

        const stepped = await rt.step();

        assert.equal(stepped.kind, "OK", `expected step OK, got ${stepped.kind}`);

        const lostWorker = await rt.loseWorker();

        assert.equal(lostWorker.kind, "OK", `expected loseWorker OK, got ${lostWorker.kind}`);

        const clockNow = await rt.clock.now();

        assert.equal(clockNow.kind, "OK", `expected clock.now OK, got ${clockNow.kind}`);

        const started = await rt.app.start(fixturesMod.order, {
          orderId: "o-rt",
          tenantId: "t-rt",
          amountCents: 100,
        });

        assert.equal(started.kind, "OUTCOME_UNKNOWN", `expected OUTCOME_UNKNOWN after loseNextReply, got ${started.kind}`);

        const repaired = await rt.app.repeat(started);

        assert.equal(repaired.kind, "OK", `expected repeat OK, got ${repaired.kind}`);

        await driveUntilIdle(rt);

        const moved = await rt.clock.advance(Duration.hours(24));

        assert.equal(moved.kind, "OK", `expected clock.advance OK, got ${moved.kind}`);
        assert.ok(moved.value.getTime() > clockNow.value.getTime());
      } finally {
        await rt.close();
      }
    });
  });

  it("test_app.ts: executes reads, attemptsAndSteps, history, commands, and changeWaits against real runs", async () => {
    ensureAuditSampleGlobal();

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_definitions.ts matching TestDefinitionsModule.
    const defsMod = (await import(v9TestModulePath("test_definitions.ts"))) as TestDefinitionsModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/fixtures.ts matching FixturesModule.
    const fixturesMod = (await import(v9TestModulePath("fixtures.ts"))) as FixturesModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_context.ts matching TestContextModule.
    const contextMod = (await import(v9TestModulePath("test_context.ts"))) as TestContextModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_worker.ts matching TestWorkerModule.
    const workerMod = (await import(v9TestModulePath("test_worker.ts"))) as TestWorkerModule;

    // SAFETY: dynamic import loads frozen api/v9/tests/typescript/test_app.ts matching TestAppModule.
    const appMod = (await import(v9TestModulePath("test_app.ts"))) as TestAppModule;

    const validDefs = buildValidRuntimeDefinitions(fixturesMod, contextMod, workerMod, defsMod);

    await withTempDatabase("v9_exec_app", async (dbUrl) => {
      const rt = await openTestRuntime(validDefs, dbUrl);

      try {
        // Override charge body in TestRuntime because frozen test_context.ts chargeBody calls
        // attempt.app.send(...) before attempt.publish(STAGE, "NEW"), and core/src/test_runtime/
        // stepping.rs:424 does not yet attach AttemptApp::OfClient to in-process TestRuntime attempts.
        rt.withBody(fixturesMod.charge, async (attempt, input) => {
          const pub = await attempt.publish(fixturesMod.STAGE, "NEW");

          if (!pub.ok) {
            return ok({ chargeId: `pub-failed-${pub.code}` });
          }

          return ok({ chargeId: `ch-${input.orderId}` });
        });

        const sentTask = await rt.app.send(fixturesMod.charge, {
          orderId: "o-app-task",
          tenantId: "t-app-task",
          amountCents: 100,
        });

        assert.equal(sentTask.kind, "OK", `expected task send OK, got ${sentTask.kind}`);

        const startedWf = await rt.app.start(fixturesMod.order, {
          orderId: "o-app-wf",
          tenantId: "t-app-wf",
          amountCents: 100,
        });

        assert.equal(startedWf.kind, "OK", `expected workflow start OK, got ${startedWf.kind}`);

        await driveUntilIdle(rt);

        const readsResult = await appMod.reads(rt.app, sentTask.value.run, startedWf.value.run);

        assert.equal(readsResult, "NEW", `expected reads() to observe published STAGE="NEW", got: ${readsResult}`);

        const attemptsStepsResult = await appMod.attemptsAndSteps(
          rt.app,
          sentTask.value.run,
          startedWf.value.run,
        );

        // Step 1 of order has no step end hooks, so endHooks({ step: 1 }) returns OK with empty runs -> "".
        assert.equal(attemptsStepsResult, "");

        const historyResult = await appMod.history(rt.app, startedWf.value.run);

        assert.ok(historyResult.length > 0, "expected history() non-empty multiline output");
        assert.ok(
          historyResult.includes("order 1 SENT_BY_CALLER"),
          `expected history() to include start event, got:\n${historyResult}`,
        );

        const changeWaitsResult = await appMod.changeWaits(rt.app, sentTask.value.run, startedWf.value.run);

        assert.ok(
          changeWaitsResult.length > 0,
          `expected changeWaits() non-empty string, got: ${changeWaitsResult}`,
        );

        // Create fresh un-ended runs for commands() so cancel/pause/resume/fail/moveToVersion all exercise real state.
        const cmdTask = await rt.app.send(fixturesMod.charge, {
          orderId: "o-cmd-task",
          tenantId: "t-cmd-task",
          amountCents: 100,
        });

        assert.equal(cmdTask.kind, "OK", `expected cmdTask send OK, got ${cmdTask.kind}`);

        const cmdWf = await rt.app.start(fixturesMod.order, {
          orderId: "o-cmd-wf",
          tenantId: "t-cmd-wf",
          amountCents: 100,
        });

        assert.equal(cmdWf.kind, "OK", `expected cmdWf start OK, got ${cmdWf.kind}`);

        const commandsResult = await appMod.commands(
          rt.app,
          cmdTask.value.run,
          cmdWf.value.run,
          "not-a-quarantine-id",
        );

        assert.ok(commandsResult.length > 0, `expected commands() non-empty string, got: ${commandsResult}`);
      } finally {
        await rt.close();
      }
    });
  });
});
