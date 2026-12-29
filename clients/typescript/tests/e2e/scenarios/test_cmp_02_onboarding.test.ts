// Scenario CMP-02 (composition): tenant onboarding three levels deep, through a worker kill.

import assert from "node:assert/strict";
import { inspect } from "node:util";
import { describe, test } from "bun:test";

import {
  Duration,
  WorkflowRunId,
  type AttemptFacts,
  type DurableRunRef,
  type GraphRunRef,
  type Perennial,
  type Origin,
  type StepKind,
  type StepState,
  type TaskRunId,
  type WorkflowRunEvent,
} from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { ofKind } from "./helpers_o.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import * as nestedWaits from "./programs/nested_waits.ts";
import { originText } from "./programs/surface_ops.ts";
import * as surveyProgram from "./programs/survey.ts";
import {
  PHASE,
  PHASE_PROVISIONED,
  MIGRATE_GATE,
  SERVICE_GATE,
  hostOf,
  installTenantRows,
  program,
  tenantRows,
  type Tenant,
} from "./programs/onboarding.ts";

const TENANT: Tenant = { tenantId: "t1", services: ["db", "cache"] };
const END_BOUND = Duration.milliseconds(harness.durationMs(harness.RECOVERY_BOUND) + 30_000);
/** From the opening of the gate to the end of the root: the retries of four steps, two child graphs, the 2 s sleep. */

// The specification of CMP-02, written out from the scenario (never read from the program).
const EXPECTED_ROOT = { kind: "COMPLETED", value: { tenantId: "t1", services: ["db", "cache"] } };
const EXPECTED_PROVISION = { kind: "COMPLETED", value: { tenantId: "t1", services: ["db", "cache"] } };

function expectedService(name: string): { readonly kind: string; readonly value: unknown } {
  return { kind: "COMPLETED", value: { tenantId: "t1", name, host: hostOf("t1") } };
}

function expectedMigrate(name: string): { readonly kind: string; readonly value: unknown } {
  return { kind: "COMPLETED", value: { tenantId: "t1", name } };
}

function expectedEffects(): Record<string, ReadonlySet<string>> {
  const keys = ["t1:db", "t1:cache"];

  return {
    validate: new Set(["t1"]),
    dns: new Set(["t1"]),
    schema: new Set(keys),
    seed: new Set(keys),
    migrate_up: new Set(keys),
    verify: new Set(keys),
    smoke: new Set(["t1"]),
    notify: new Set(["t1"]),
  };
}

function expectedBodyStarts(): Record<string, number> {
  const K = invariants.pairKey;

  const starts: Record<string, number> = {
    [K("validate", "t1")]: 1,
    [K("dns", "t1")]: 1,
    [K("smoke", "t1")]: 1,
    [K("notify", "t1")]: 1,
  };

  for (const key of ["t1:db", "t1:cache"]) {
    starts[K("schema", key)] = 2; // the attempt that the kill ended, and its retry
    starts[K("seed", key)] = 2;
    starts[K("migrate_up", key)] = 1;
    starts[K("verify", key)] = 1;
  }

  return starts;
}

describe("CMP-02 tenant onboarding three levels deep through a worker kill", () => {
  for (const mode of MODES) {
    test(`cmp_02_onboarding_three_levels_deep_survives_a_worker_kill [${mode}]`, async () => {
      await harness.withScenario("cmp02_onboarding", async ({ url, workers }) => {
        const prog = program(mode);

        await installTenantRows(url);
        const first = workers.start(`onboarding:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.onboardTenant, TENANT));

          // guarantee: W1
          assert.equal(started.kind, "STARTED", inspect(started, { depth: 3 }));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;

          // The tree: the root, the graph, one durable function per service, one child graph per service.
          const provision = await helpers.childRun(app, root, 3, prog.provision, {
            what: "the run of the child graph provision",
          });

          const services = new Map<string, DurableRunRef<any, any, any>>();

          for (const name of TENANT.services) {
            const run = await helpers.childRun(app, provision, `svc_${name}`, prog.configureService, {
              what: `the run of svc_${name}`,
            });

            services.set(name, run);
          }

          // Deterministic kill place: four step bodies stand at the gate; both durable functions wait for them; the
          // graph and the root are suspended.
          await helpers.waitBodyKeys(url, "schema", new Set(["t1:db", "t1:cache"]));
          await helpers.waitBodyKeys(url, "seed", new Set(["t1:db", "t1:cache"]));

          await harness.waitUntil(
            async () => {
              for (const run of services.values()) {
                if (!await helpers.suspendedInStepOfKind(app, run, "WAIT_FOR_ALL")) {
                  return undefined;
                }
              }

              if (!await helpers.lastWakeUpSuspended(app, provision)) {
                return undefined;
              }

              return (await helpers.suspendedInStepOfKind(app, root, "CHILD")) ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the root, the graph and both services suspended" },
          );

          const killedPids = new Set([first.pid, ...first.descendants()]);

          await first.killTree();

          const atKill = new Set(
            (await ledger.bodyStarts(url))
              .filter((start) => killedPids.has(start.pid))
              .map((start) => invariants.pairKey(start.body, start.key)),
          );

          for (const required of [
            invariants.pairKey("schema", "t1:db"),
            invariants.pairKey("schema", "t1:cache"),
            invariants.pairKey("seed", "t1:db"),
            invariants.pairKey("seed", "t1:cache"),
          ]) {
            // guarantee: W11
            assert.ok(atKill.has(required), `the killed worker did not run ${required}: ${JSON.stringify([...atKill])}`);
          }

          const second = workers.start(`onboarding:${mode}`, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, SERVICE_GATE);
          await ledger.openGate(url, MIGRATE_GATE);
          const end = await invariants.waitWorkflow(app, root, END_BOUND);

          // guarantee: D02p
          assert.deepEqual(end, EXPECTED_ROOT);

          // outcome_everywhere: every run of the tree reads its end through its own wait and state, and the parent's
          // step.
          const migrates = new Map<string, GraphRunRef<any, any>>();

          for (const [name, run] of services) {
            const migrate = await helpers.childRun(app, run, 4, prog.migrate, {
              what: `the run of the migrate graph of ${name}`,
            });

            migrates.set(name, migrate);
          }

          await invariants.checkWorkflowEnd(app, root, "COMPLETED", EXPECTED_ROOT);
          await invariants.checkWorkflowEnd(app, provision, "COMPLETED", EXPECTED_PROVISION);
          const rootNode = await app.step(root, 3, prog.provision);

          // guarantee: D57p
          assert.equal(rootNode.kind, "FOUND", JSON.stringify(rootNode));

          if (rootNode.kind === "FOUND") {
            // guarantee: T08p
            assert.deepEqual(rootNode.value.outcome, EXPECTED_PROVISION);
          }

          for (const name of TENANT.services) {
            const service = services.get(name);
            const migrate = migrates.get(name);

            // guarantee: W8
            assert.ok(service !== undefined && migrate !== undefined, `missing runs of ${name}`);
            await invariants.checkWorkflowEnd(app, service, "COMPLETED", expectedService(name));
            await invariants.checkWorkflowEnd(app, migrate, "COMPLETED", expectedMigrate(name));
            const node = await app.step(provision, `svc_${name}`, prog.configureService);

            // guarantee: D15p
            assert.equal(node.kind, "FOUND", JSON.stringify(node));

            if (node.kind === "FOUND") {
              // guarantee: D21p
              assert.deepEqual(node.value.outcome, expectedService(name));
            }

            const step = await app.step(service, 4, prog.migrate);

            // guarantee: D28p
            assert.equal(step.kind, "FOUND", JSON.stringify(step));

            if (step.kind === "FOUND") {
              assert.deepEqual(step.value.outcome, expectedMigrate(name));
            }
          }

          await helpers.checkFreshAppReads(prog.definitions, url, [
            [root, EXPECTED_ROOT],
            [provision, EXPECTED_PROVISION],
            ...[...services.entries()].map(([name, run]): [invariants.AnyWorkflowRunRef, unknown] => [run, expectedService(name)]),
            ...[...migrates.entries()].map(([name, run]): [invariants.AnyWorkflowRunRef, unknown] => [run, expectedMigrate(name)]),
          ]);

          // The published phase and the tenant row (the database step wrote it in its step transaction, once).
          const phase = await app.published(root, PHASE);

          assert.equal(phase.kind, "PUBLISHED", JSON.stringify(phase));

          if (phase.kind === "PUBLISHED") {
            assert.equal(phase.value, PHASE_PROVISIONED);
          }

          assert.deepEqual(await tenantRows(url), ["t1"]);

          // effects_once, bodies_bounded, no_overlap.
          await invariants.checkEffectsOnce(url, expectedEffects());
          await invariants.checkBodyStarts(url, expectedBodyStarts());

          // history_matches_effects: every task run of the tree has as many attempts as its body starts, and each
          // completed attempt is its applied effect. The four steps that stood at the gate lost one attempt on the
          // killed worker and completed on the retry; no other attempt is a loss.
          const K = invariants.pairKey;
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
          const taskOutcomes = new Map<string, unknown>();
          const taskOrigins = new Map<string, Origin>();

          const addTask = (
            body: string,
            key: string,
            run: invariants.AnyTaskRunRef,
            outcome: unknown,
            origin: Origin,
          ): void => {
            const label = K(body, key);

            taskRuns.set(label, run);
            taskOutcomes.set(label, outcome);
            taskOrigins.set(label, origin);
          };

          for (const step of await invariants.steps(app, root)) {
            if (step.state === "ENDED" && (step.kind === "INLINE_TASK" || step.kind === "TASK")) {
              const isInline = step.kind === "INLINE_TASK";
              const definition = isInline ? prog.validateTenant : prog.notifyOwner;

              const found = await app.step(root, step.number, definition);

              assert.equal(found.kind, "FOUND", JSON.stringify(found));
              const made = await invariants.stepRunId(app, root, step.number, definition);

              assert.ok(made !== undefined, JSON.stringify(step));

              if (made === undefined) {
                throw new Error(JSON.stringify(step));
              }

              if (isInline) {
                addTask(
                  "validate",
                  TENANT.tenantId,
                  prog.validateTenant.ref(made as TaskRunId),
                  { kind: "COMPLETED", value: { tenantId: TENANT.tenantId } },
                  { kind: "SENT_BY_RUN", runId: root.id, step: step.number },
                );
              } else {
                addTask(
                  "notify",
                  TENANT.tenantId,
                  prog.notifyOwner.ref(made as TaskRunId),
                  { kind: "COMPLETED", value: { tenantId: TENANT.tenantId } },
                  { kind: "SENT_BY_RUN", runId: root.id, step: step.number },
                );
              }
            }
          }

          const dnsStep = await app.step(provision, "dns", prog.allocateDns);

          assert.equal(dnsStep.kind, "FOUND", JSON.stringify(dnsStep));

          if (dnsStep.kind !== "FOUND") {
            throw new Error(JSON.stringify(dnsStep));
          }

          const dnsId = await invariants.stepRunId(app, provision, "dns", prog.allocateDns);

          assert.ok(dnsId !== undefined, JSON.stringify(dnsStep));

          if (dnsId === undefined) {
            throw new Error(JSON.stringify(dnsStep));
          }

          addTask(
            "dns",
            TENANT.tenantId,
            prog.allocateDns.ref(dnsId as TaskRunId),
            { kind: "COMPLETED", value: { tenantId: TENANT.tenantId, host: hostOf(TENANT.tenantId) } },
            { kind: "SENT_BY_RUN", runId: provision.id, step: dnsStep.value.facts.number },
          );
          const smokeStep = await app.step(provision, "smoke", prog.smokeTest);

          assert.equal(smokeStep.kind, "FOUND", JSON.stringify(smokeStep));

          if (smokeStep.kind !== "FOUND") {
            throw new Error(JSON.stringify(smokeStep));
          }

          const smokeId = await invariants.stepRunId(app, provision, "smoke", prog.smokeTest);

          assert.ok(smokeId !== undefined, JSON.stringify(smokeStep));

          if (smokeId === undefined) {
            throw new Error(JSON.stringify(smokeStep));
          }

          addTask(
            "smoke",
            TENANT.tenantId,
            prog.smokeTest.ref(smokeId as TaskRunId),
            EXPECTED_PROVISION,
            { kind: "SENT_BY_RUN", runId: provision.id, step: smokeStep.value.facts.number },
          );

          for (const [name, run] of services) {
            const serviceLabel = `${TENANT.tenantId}:${name}`;

            const serviceSteps = [
              {
                number: 1,
                body: "schema",
                task: prog.createSchema,
                outcome: { kind: "COMPLETED", value: { tenantId: TENANT.tenantId, name } },
              },
              {
                number: 2,
                body: "seed",
                task: prog.seedData,
                outcome: { kind: "COMPLETED", value: { tenantId: TENANT.tenantId, name } },
              },
            ];

            for (const spec of serviceSteps) {
              const taskRun = await helpers.childRun(app, run, spec.number, spec.task, {
                what: `the run of step ${String(spec.number)} of ${name}`,
              });

              addTask(
                spec.body,
                serviceLabel,
                taskRun,
                spec.outcome,
                { kind: "SENT_BY_RUN", runId: run.id, step: spec.number },
              );
              const facts = await invariants.attempts(app, taskRun);

              const lost = invariants.checkLostThenRetried(facts, {
                worker: killedWorker,
                subject: `${name} step ${String(spec.number)}`,
              });

              assert.equal(lost, 1, `${name} step ${String(spec.number)}: ${String(lost)} lost attempts`);
              assert.equal(facts.length, 2);
            }

            const migrate = migrates.get(name);

            assert.ok(migrate !== undefined, `missing migrate run of ${name}`);

            if (migrate === undefined) {
              throw new Error(`missing migrate run of ${name}`);
            }

            for (const spec of [
              { nodeId: "migrate_up", task: prog.migrateUp },
              { nodeId: "verify", task: prog.verify },
            ]) {
              const node: { readonly kind: string; readonly value?: StepState<unknown, unknown> } =
                await app.step(migrate, spec.nodeId, spec.task);

              assert.equal(node.kind, "FOUND", JSON.stringify(node));
              assert.ok(node.value !== undefined, JSON.stringify(node));

              if (node.kind !== "FOUND" || node.value === undefined) {
                throw new Error(JSON.stringify(node));
              }

              const made = await invariants.stepRunId(app, migrate, spec.nodeId, spec.task);

              assert.ok(made !== undefined, JSON.stringify(node));

              if (made === undefined) {
                throw new Error(JSON.stringify(node));
              }

              addTask(
                spec.nodeId,
                serviceLabel,
                spec.task.ref(made as TaskRunId),
                { kind: "COMPLETED", value: { tenantId: TENANT.tenantId, name } },
                { kind: "SENT_BY_RUN", runId: migrate.id, step: node.value.facts.number },
              );
            }
          }

          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);
          const schemaAttempts: Record<string, readonly AttemptFacts[]> = {};
          const seedAttempts: Record<string, readonly AttemptFacts[]> = {};

          for (const name of TENANT.services) {
            const serviceLabel = `${TENANT.tenantId}:${name}`;
            const schemaRun = taskRuns.get(K("schema", serviceLabel));
            const seedRun = taskRuns.get(K("seed", serviceLabel));

            assert.ok(schemaRun !== undefined, `missing schema task run of ${serviceLabel}`);
            assert.ok(seedRun !== undefined, `missing seed task run of ${serviceLabel}`);

            if (schemaRun === undefined || seedRun === undefined) {
              throw new Error(`missing schema or seed task run of ${serviceLabel}`);
            }

            schemaAttempts[serviceLabel] = await invariants.attempts(app, schemaRun);
            seedAttempts[serviceLabel] = await invariants.attempts(app, seedRun);
          }

          await invariants.checkTokensGrow(url, "schema", { attemptsByKey: schemaAttempts });
          await invariants.checkTokensGrow(url, "seed", { attemptsByKey: seedAttempts });
          const taskReads: [invariants.AnyTaskRunRef, unknown][] = [];

          for (const [label, taskRun] of taskRuns) {
            const [body, key] = invariants.decodePairKey(label);
            const expected = taskOutcomes.get(label);
            const waited = await invariants.waitWorkflow(app, taskRun, Duration.microseconds(0));

            assert.deepEqual(
              waited,
              expected,
              `${body} ${key}: task wait ${JSON.stringify(waited)}, expected ${JSON.stringify(expected)}`,
            );
            const state = await app.state(taskRun);

            assert.equal(state.kind, "FOUND", `${body} ${key}: ${JSON.stringify(state)}`);
            assert.ok(
              state.kind === "FOUND" && state.value.state.kind === "ENDED" && state.value.state.end === "COMPLETED",
              `${body} ${key}: ${JSON.stringify(state)}`,
            );
            taskReads.push([taskRun, expected]);
          }

          await helpers.checkFreshAppReads(prog.definitions, url, taskReads);

          for (const run of [root, provision, ...services.values(), ...migrates.values()]) {
            await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });
          }

          // lineage: each level names the step or node that made it.
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });
          await invariants.checkOrigin(app, provision, { kind: "SENT_BY_RUN", runId: root.id, step: 3 });

          for (const [name, run] of services) {
            const node = await app.step(provision, `svc_${name}`, prog.configureService);

            assert.equal(node.kind, "FOUND", JSON.stringify(node));

            const serviceFacts = (node as { readonly value?: { readonly facts: { readonly number: number } } }).value?.facts;

            assert.notEqual(serviceFacts, undefined, `${name}: a FOUND node read has no facts`);
            await invariants.checkOrigin(app, run, {
              kind: "SENT_BY_RUN",
              runId: provision.id,
              step: (serviceFacts as { readonly number: number }).number,
            });

            const migrate = migrates.get(name);

            assert.ok(migrate !== undefined, `missing migrate run of ${name}`);
            await invariants.checkOrigin(app, migrate, { kind: "SENT_BY_RUN", runId: run.id, step: 4 });
            const created = await helpers.childRun(app, run, 1, prog.createSchema, { what: "create_schema run" });

            await invariants.checkOrigin(app, created, { kind: "SENT_BY_RUN", runId: run.id, step: 1 });

            const firstNode = await helpers.childRun(app, migrate, "migrate_up", prog.migrateUp, {
              what: "migrate_up run",
            });

            await invariants.checkOrigin(app, firstNode, { kind: "SENT_BY_RUN", runId: migrate.id, step: 1 });
          }

          for (const [label, taskRun] of taskRuns) {
            const origin = taskOrigins.get(label);

            assert.ok(origin !== undefined, `missing origin of ${label}`);

            if (origin === undefined) {
              throw new Error(`missing origin of ${label}`);
            }

            await invariants.checkOrigin(app, taskRun, origin);
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});

async function waitWorkflowStatus(
  app: import("../../../perennial/src/index.ts").Perennial,
  run: invariants.AnyWorkflowRunRef,
  wanted: (status: import("../../../perennial/src/index.ts").WorkflowRunState) => boolean,
  what: string,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const found = await app.state(run);

      return found.kind === "FOUND" && wanted(found.value.state) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

async function waitEffects(url: string, effect: string, keys: ReadonlySet<string>, what: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const applied = new Set((await ledger.effects(url)).filter((item) => item.effect === effect).map((item) => item.key));

      return [...keys].every((key) => applied.has(key)) ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

describe("CMP-02 pause and cancel at depth three", () => {
  for (const mode of MODES) {
    test(`cmp_02_a_pause_at_depth_three_parks_the_tree_and_its_running_steps_finish_while_paused [${mode}]`, async () => {
      await harness.withScenario("cmp02_pause_depth3", async ({ url, workers }) => {
        const prog = program(mode);
        const tenant: Tenant = { tenantId: "t2", services: ["db", "cache"] };
        const keys = new Set(["t2:db", "t2:cache"]);

        await installTenantRows(url);
        const worker = workers.start(`onboarding:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.onboardTenant, tenant));

          assert.equal(started.kind, "STARTED");

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;

          await helpers.waitBodyKeys(url, "schema", keys);
          await helpers.waitBodyKeys(url, "seed", keys);

          const provision = await helpers.childRun(app, root, 3, prog.provision, {
            what: "the run of the child graph provision",
          });

          const services = new Map<string, DurableRunRef<any, any, any>>();

          for (const name of tenant.services) {
            services.set(name, await helpers.childRun(app, provision, `svc_${name}`, prog.configureService, {
              what: `the run of svc_${name}`,
            }));
          }

          await ledger.openGate(url, SERVICE_GATE);
          await helpers.waitBodyKeys(url, "migrate_up", keys);
          const migrates = new Map<string, GraphRunRef<any, any>>();

          for (const [name, run] of services) {
            migrates.set(name, await helpers.childRun(app, run, 4, prog.migrate, {
              what: `the run of the migrate graph of ${name}`,
            }));
          }

          const paused = await app.pause(root, { reason: "pause at depth 3" });

          // guarantee: W4
          assert.equal(paused.kind, "APPLIED");
          await waitWorkflowStatus(
            app, root,
            (status) => status.kind === "PAUSED" && status.pauseReason === "OPERATOR",
            "root paused",
          );

          for (const [label, run] of [["provision", provision], ...services, ...migrates] as const) {
            await waitWorkflowStatus(
              app, run,
              (status) => status.kind === "PAUSED" && status.pauseReason === "PARENT",
              `${label} paused by its parent`,
            );
          }

          await ledger.openGate(url, MIGRATE_GATE);
          await waitEffects(url, "migrate_up", keys, "migrate_up effects applied while paused");

          for (const [name, run] of migrates) {
            await harness.waitUntil(
              async () => {
                const found = await app.step(run, "migrate_up", prog.migrateUp);

                return found.kind === "FOUND" && found.value.facts.state === "ENDED" ? true : undefined;
              },
              { bound: harness.STEP_BOUND, what: `the migrate_up node of ${name} ended while paused` },
            );
          }

          // guarantee: G20
          assert.ok(
            !(await ledger.bodyStarts(url)).some((start) => start.body === "verify"),
            "verify started while the tree was paused",
          );
          const state = await app.state(root);

          assert.ok(
            state.kind === "FOUND" && state.value.state.kind === "PAUSED" && state.value.state.pauseReason === "OPERATOR",
            JSON.stringify(state),
          );
          const resumed = await app.resume(root, { reason: "resume at depth 3" });

          assert.equal(resumed.kind, "APPLIED");
          const rootEnd = await helpers.waitForEnd(app, root, { bound: END_BOUND });

          assert.deepEqual(
            rootEnd,
            { kind: "COMPLETED", value: { tenantId: "t2", services: ["db", "cache"] } },
            JSON.stringify(rootEnd),
          );
          const provisionEnd = await helpers.waitForEnd(app, provision, { bound: END_BOUND });

          assert.deepEqual(
            provisionEnd,
            { kind: "COMPLETED", value: { tenantId: "t2", services: ["db", "cache"] } },
            JSON.stringify(provisionEnd),
          );
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", rootEnd);
          await invariants.checkWorkflowEnd(app, provision, "COMPLETED", provisionEnd);

          for (const name of tenant.services) {
            const serviceEnd = await helpers.waitForEnd(app, helpersH.must(services.get(name), name), { bound: END_BOUND });

            assert.deepEqual(
              serviceEnd,
              { kind: "COMPLETED", value: { tenantId: "t2", name, host: hostOf("t2") } },
              JSON.stringify(serviceEnd),
            );
            const migrateEnd = await helpers.waitForEnd(app, helpersH.must(migrates.get(name), name), { bound: END_BOUND });

            assert.deepEqual(migrateEnd, { kind: "COMPLETED", value: { tenantId: "t2", name } }, JSON.stringify(migrateEnd));
          }

          await invariants.checkEffectsOnce(url, {
            validate: new Set(["t2"]), dns: new Set(["t2"]), schema: keys, seed: keys, migrate_up: keys,
            verify: keys, smoke: new Set(["t2"]), notify: new Set(["t2"]),
          });

          const starts: Record<string, number> = {
            [invariants.pairKey("validate", "t2")]: 1, [invariants.pairKey("dns", "t2")]: 1,
            [invariants.pairKey("smoke", "t2")]: 1, [invariants.pairKey("notify", "t2")]: 1,
          };

          for (const key of keys) {
            for (const body of ["schema", "seed", "migrate_up", "verify"]) {
              starts[invariants.pairKey(body, key)] = 1;
            }
          }

          await invariants.checkBodyStarts(url, starts);
          await helpers.checkFreshAppReads(prog.definitions, url, [[root, rootEnd]]);
          await invariants.checkNoStuckRun(app);
          void worker;
        });
      });
    }, 300_000);

    test(`cmp_02_root_cancel_at_depth_three_during_the_drain_survives_a_kill_during_unwind [${mode}]`, async () => {
      await harness.withScenario("cmp02_cancel_depth3", async ({ url, workers }) => {
        const prog = program(mode);
        const tenant: Tenant = { tenantId: "t3", services: ["db", "cache"] };
        const keys = new Set(["t3:db", "t3:cache"]);

        await installTenantRows(url);
        const first = workers.start(`onboarding:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.onboardTenant, tenant));

          assert.equal(started.kind, "STARTED");

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;

          await helpers.waitBodyKeys(url, "schema", keys);
          await helpers.waitBodyKeys(url, "seed", keys);

          const provision = await helpers.childRun(app, root, 3, prog.provision, {
            what: "the run of the child graph provision",
          });

          const services = new Map<string, DurableRunRef<any, any, any>>();

          for (const name of tenant.services) {
            services.set(name, await helpers.childRun(app, provision, `svc_${name}`, prog.configureService, {
              what: `the run of svc_${name}`,
            }));
          }

          await ledger.openGate(url, SERVICE_GATE);
          await helpers.waitBodyKeys(url, "migrate_up", keys);
          const migrates = new Map<string, GraphRunRef<any, any>>();

          for (const [name, run] of services) {
            migrates.set(name, await helpers.childRun(app, run, 4, prog.migrate, {
              what: `the run of the migrate graph of ${name}`,
            }));
          }

          const cancelled = await app.cancel(root, {
            runningSteps: "LET_RUNNING_STEPS_FINISH",
            reason: "cancel at depth 3",
          });

          assert.equal(cancelled.kind, "APPLIED");

          const ending = (status: import("../../../perennial/src/index.ts").WorkflowRunState): boolean =>
            status.kind === "OPEN" && status.code === "ENDING";

          await waitWorkflowStatus(app, root, ending, "root ENDING while the depth-3 work runs");

          for (const [label, run] of [["provision", provision], ...services, ...migrates] as const) {
            await waitWorkflowStatus(app, run, ending, `${label} ENDING by parent cancel before the kill`);
          }

          await first.killTree();
          const second = workers.start(`onboarding:${mode}`, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, MIGRATE_GATE);
          const rootEnd = await helpers.waitForEnd(app, root, { bound: END_BOUND });

          assert.equal(rootEnd.kind, "NOT_COMPLETED", JSON.stringify(rootEnd));
          await invariants.checkWorkflowNotCompleted(app, root, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");

          for (const [name, run] of [["provision", provision], ...services, ...migrates] as const) {
            const childEnd = await helpers.waitForEnd(app, run, { bound: END_BOUND });

            // guarantee: W3
            assert.equal(childEnd.kind, "NOT_COMPLETED", `${name}: ${JSON.stringify(childEnd)}`);
            await invariants.checkWorkflowNotCompleted(app, run, "CANCELLED", "CANCELLED", "CANCELLED_BY_PARENT");
          }

          // guarantee: G9
          assert.ok(
            !(await ledger.bodyStarts(url)).some((start) => start.body === "verify"),
            "verify started after the root cancel",
          );
          await invariants.checkEffectsOnce(url, {
            validate: new Set(["t3"]), dns: new Set(["t3"]), schema: keys, seed: keys,
          });

          const starts: Record<string, number> = {
            [invariants.pairKey("validate", "t3")]: 1, [invariants.pairKey("dns", "t3")]: 1,
          };

          for (const key of keys) {
            for (const body of ["schema", "seed", "migrate_up"]) {
              starts[invariants.pairKey(body, key)] = 1;
            }
          }

          await invariants.checkBodyStarts(url, starts);

          for (const run of [root, provision, ...services.values(), ...migrates.values()]) {
            await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });
          }

          let lostSteps = 0;

          for (const [name, run] of migrates) {
            const made = await invariants.stepRunId(app, run, "migrate_up", prog.migrateUp);

            assert.notEqual(made, undefined, `the migrate_up node of ${name} made no run`);
            const facts = await invariants.attempts(app, prog.migrateUp.ref(made as TaskRunId));

            assert.equal(facts.length, 1, `${name}: ${JSON.stringify(facts)}`);
            const ended = facts[0];

            assert.ok(ended !== undefined && ended.kind === "ENDED", `${name}: ${JSON.stringify(facts)}`);

            if (ended.kind === "ENDED" && ended.end.kind === "ATTEMPT_ENDED_BY_ENGINE" && ended.end.code === "ATTEMPT_LOST_WITH_WORKER") {
              assert.ok(invariants.isSameId(ended.worker, killedWorker), `${name}: ${JSON.stringify(ended)}`);
              assert.equal(ended.end.endedBy, "RECOVERY", `${name}: ${JSON.stringify(ended)}`);
              lostSteps += 1;
            }
          }

          // guarantee: RR4
          assert.equal(lostSteps, migrates.size, `the killed migrate_up attempts read ${String(lostSteps)} losses`);

          for (const run of [root, provision, ...services.values(), ...migrates.values()]) {
            const events = await invariants.history(app, run);

            assert.ok(
              !events.some((entry) => entry.event.kind === "WORKFLOW_RUN_QUARANTINED_EVENT"),
              `${run.id.toText()}: a run of the cancelled tree was quarantined`,
            );
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});

// The values that shape the child graph are written after the parent graph was built and while its nodes run: the child
// graph has one node for each site of the north, and its report the sites of the south. The survey was started by a task
// run: the child graph, its durable child and the step of that child all read that start as their root.
test("cmp_02_a_child_graph_has_the_nodes_that_its_parents_values_name_and_every_level_reads_the_root", async () => {
  await harness.withScenario("cmp02_survey", async ({ url, workers }) => {
    const prog = surveyProgram.program();

    await surveyProgram.installSites(url);
    const worker = workers.start("survey:shared_async", { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const opener = ofKind(
        await harness.whenRangeOpen(() => app.send(prog.openSurvey, { surveyId: "s1" })), "SENT", "the opener",
      );

      const opened = ofKind(await app.wait(opener.run, { maxWait: harness.STEP_BOUND }), "COMPLETED", "the opener");
      const surveyId = ofKind(WorkflowRunId.parse(opened.value.surveyRun), "OK", "the id of the survey run");
      const root = prog.survey.ref(surveyId.value);

      // The parent graph is built and its two tasks run; nobody has written a site, and the child graph has no run.
      await helpers.waitBodyKeys(url, "list_sites", ["s1:north", "s1:south"]);
      assert.deepEqual((await invariants.steps(app, root)).map((step) => step.node), ["north", "south", "visits"]);
      assert.equal(await invariants.stepRunId(app, root, "visits", prog.visitSites), undefined);
      await surveyProgram.writeSites(url, "north", ["quay", "mill", "weir"]);
      await surveyProgram.writeSites(url, "south", ["ford", "lock"]);
      await ledger.openGate(url, surveyProgram.SITES_GATE);

      const end = await app.wait(root, { maxWait: END_BOUND });
      const visits = await helpers.childRun(app, root, "visits", prog.visitSites, { what: "the run of the child graph visits" });
      const visitSteps = await invariants.steps(app, visits);

      // guarantee: W1
      assert.deepEqual(
        visitSteps.map((step) => step.node),
        ["visit_quay", "visit_mill", "visit_weir", "report"],
        `the nodes of the child graph: ${JSON.stringify(visitSteps)}`,
      );
      const survey = ofKind(end, "COMPLETED", "the survey");

      // guarantee: W1
      assert.deepEqual(survey.value.sites, ["ford", "lock"], JSON.stringify(survey));
      const sites = ["s1:quay", "s1:mill", "s1:weir"];

      await invariants.checkEffectsOnce(url, { visit_site: new Set(sites), file_report: new Set(["s1"]) });
      await invariants.checkBodyStarts(url, [
        { body: "list_sites", key: "s1:north", count: 1 },
        { body: "list_sites", key: "s1:south", count: 1 },
        { body: "file_report", key: "s1", count: 1 },
        ...sites.map((key) => ({ body: "visit_site", key, count: 1 })),
      ]);

      // The lineage that each level read: its parent is the level above it, its root the start of the survey.
      const report = await helpers.childRun(app, visits, "report", prog.reportSites, { what: "the run of the child function report" });
      const position = new Map([...await invariants.steps(app, root), ...visitSteps].map((step) => [step.node, step.number]));

      const parents: readonly Origin[] = [
        { kind: "SENT_BY_RUN", runId: root.id, step: helpersH.must(position.get("visits"), "no node visits") },
        { kind: "SENT_BY_RUN", runId: visits.id, step: helpersH.must(position.get("report"), "no node report") },
        { kind: "SENT_BY_RUN", runId: report.id, step: 1 },
      ];

      const startedBy: Origin = { kind: "SENT_BY_RUN", runId: opener.run.id };

      await invariants.checkOrigin(app, root, startedBy);
      assert.deepEqual(survey.value.readBy.map((read) => read.origin), parents.map(originText), JSON.stringify(survey.value.readBy));
      // guarantee: W11
      assert.deepEqual(
        survey.value.readBy.map((read) => read.rootOrigin),
        parents.map(() => originText(startedBy)),
        `the root origins that the child graph, its child function and the step of that read: ${JSON.stringify(survey.value.readBy)}`,
      );
      await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 300_000);

/** A run of `gather_crews` and its child runs, by crew. */
interface CrewRuns {
  readonly parent: DurableRunRef<nestedWaits.Crews, nestedWaits.CrewsDone, never>;
  readonly members: ReadonlyMap<string, invariants.AnyWorkflowRunRef>;
}

/** Start `gather_crews`; give its runs once each body stands at the gate of its crew and all the waits are open. */
async function startCrews(
  app: Perennial,
  url: string,
  prog: nestedWaits.Program,
  names: readonly [string, string],
): Promise<CrewRuns> {
  const parent = await helpersH.startWorkflow(app, prog.gatherCrews, { names });
  const numbers = Array.from({ length: nestedWaits.WORKERS_PER_CREW }, (_, number) => number);

  await helpers.waitBodyKeys(url, "work", names.flatMap((name) => numbers.map((number) => nestedWaits.shiftKey(name, number))));
  const members = new Map<string, invariants.AnyWorkflowRunRef>();

  for (const [index, name] of names.entries()) {
    members.set(name, await helpers.childRun(app, parent, index + 1, prog.gatherCrew, { what: `the run of crew ${name}` }));
  }

  for (const run of [parent, ...members.values()]) {
    await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_ALL", { what: `the waits of ${names.join(" and ")} open` });
  }

  return { parent, members };
}

/** The record of a run, in the order in which it was written. */
async function recordOf(app: Perennial, run: invariants.AnyWorkflowRunRef): Promise<WorkflowRunEvent[]> {
  return (await invariants.history(app, run)).map((entry) => entry.event);
}

/** The positions in the record of a run at which a step of `kind` succeeded. */
function succeeded(record: readonly WorkflowRunEvent[], kind: StepKind): number[] {
  return record.flatMap((event, position) =>
    event.kind === "STEP_RECORDED_EVENT" && event.stepKind === kind && event.state === "SUCCEEDED" ? [position] : []
  );
}

/** The one position in `positions`; another count fails with `what`. */
function only(positions: readonly number[], what: string): number {
  assert.equal(positions.length, 1, `${what}: ${JSON.stringify(positions)}`);

  return helpersH.must(positions[0], what);
}

/** In the record of each member run, its wait resolved before the run ended; in the record of the parent, the steps of all
 * member runs ended before its wait resolved. */
async function checkWaitsResolvedFromBelow(app: Perennial, runs: CrewRuns): Promise<void> {
  for (const [name, member] of runs.members) {
    const record = await recordOf(app, member);
    const ends = record.flatMap((event, position) => event.kind === "WORKFLOW_RUN_ENDED_EVENT" ? [position] : []);

    // guarantee: D15p
    assert.ok(
      only(succeeded(record, "WAIT_FOR_ALL"), `${name}: the end of its wait`) < only(ends, `${name}: its end`),
      `${name}: its run ended before its wait resolved: ${JSON.stringify(record)}`,
    );
  }

  const record = await recordOf(app, runs.parent);
  const endedMembers = succeeded(record, "CHILD");
  const resolved = only(succeeded(record, "WAIT_FOR_ALL"), "the end of the wait of the parent");

  // guarantee: D15p
  assert.ok(
    endedMembers.length === runs.members.size && endedMembers.every((position) => position < resolved),
    `the wait of the parent resolved before its member runs ended: ${JSON.stringify(record)}`,
  );

  // The recorded times agree with that order.
  const wait = (await invariants.steps(app, runs.parent)).find((step) => step.kind === "WAIT_FOR_ALL");

  assert.ok(wait?.state === "ENDED", JSON.stringify(wait));

  for (const [name, member] of runs.members) {
    const ended = (await invariants.history(app, member)).find((entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT");
    const endedAt = helpersH.must(ended, `${name}: its end`).at;

    // guarantee: D15p
    assert.ok(
      wait.endedAt.toDate().getTime() >= endedAt.toDate().getTime(),
      `${name}: its run ended at ${endedAt.toDate().toISOString()}, after the recorded end of the wait of its parent, `
        + wait.endedAt.toDate().toISOString(),
    );
  }
}

/** What `gather_crews` answers for `names`. */
function crewsDone(names: readonly string[]): unknown {
  const workers = Array.from({ length: nestedWaits.WORKERS_PER_CREW }, (_, number) => number);

  return { kind: "COMPLETED", value: { crews: names.map((name) => ({ name, workers })) } };
}

// Two child runs are the members of the wait of their parent, and each waits for its own steps. While the wait of one
// child is open, the end of the other child does not resolve the wait of the parent. When the members of both inner waits
// end together, each inner wait still resolves before the outer one.
test("cmp_02_a_wait_resolves_only_after_the_waits_of_its_member_runs", async () => {
  await harness.withScenario("cmp02_nested_waits", async ({ url, workers }) => {
    const prog = nestedWaits.program();
    const worker = workers.start("nested_waits:shared_async", { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // The crew `early` ends while the wait of the crew `late` is open.
      const apart = await startCrews(app, url, prog, ["early", "late"]);

      await ledger.openGate(url, nestedWaits.crewGate("early"));

      const steps = await harness.waitUntil(
        async () => {
          const read = await invariants.steps(app, apart.parent);

          return read[0]?.state === "ENDED" ? read : undefined;
        },
        { bound: harness.STEP_BOUND, what: "the parent took the end of the crew early" },
      );

      const late = helpersH.must(apart.members.get("late"), "no run of the crew late");
      const inner = (await invariants.steps(app, late)).filter((step) => step.kind === "WAIT_FOR_ALL");

      assert.deepEqual(inner.map((step) => step.state), ["STARTED"], JSON.stringify(inner));
      // guarantee: D15p
      assert.deepEqual(
        steps.filter((step) => step.kind === "WAIT_FOR_ALL").map((step) => step.state),
        ["STARTED"],
        `the wait of the parent while the wait of its member run is open: ${JSON.stringify(steps)}`,
      );
      await ledger.openGate(url, nestedWaits.crewGate("late"));
      assert.deepEqual(await helpers.waitForEnd(app, apart.parent, { bound: END_BOUND }), crewsDone(["early", "late"]));
      await checkWaitsResolvedFromBelow(app, apart);

      // Every member of both inner waits ends in one window.
      const together = await startCrews(app, url, prog, ["left", "right"]);

      await Promise.all(["left", "right"].map((name) => ledger.openGate(url, nestedWaits.crewGate(name))));
      assert.deepEqual(await helpers.waitForEnd(app, together.parent, { bound: END_BOUND }), crewsDone(["left", "right"]));
      await checkWaitsResolvedFromBelow(app, together);

      const shifts = ["early", "late", "left", "right"].flatMap((name) =>
        Array.from({ length: nestedWaits.WORKERS_PER_CREW }, (_, number) => nestedWaits.shiftKey(name, number))
      );

      await invariants.checkEffectsOnce(url, { work: new Set(shifts) });
      await invariants.checkNoStuckRun(app);
    });
  });
}, 300_000);
