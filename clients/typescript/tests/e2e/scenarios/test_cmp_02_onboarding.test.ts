// Scenario CMP-02 (composition): tenant onboarding three levels deep, through a worker kill.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Duration, type DurableRunRef, type GraphRunRef } from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  PHASE,
  PHASE_PROVISIONED,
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

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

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
            assert.ok(atKill.has(required), `the killed worker did not run ${required}: ${JSON.stringify([...atKill])}`);
          }

          const second = workers.start(`onboarding:${mode}`, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, SERVICE_GATE);
          const end = await invariants.waitWorkflow(app, root, END_BOUND);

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

          assert.equal(rootNode.kind, "FOUND", JSON.stringify(rootNode));

          if (rootNode.kind === "FOUND") {
            assert.deepEqual(rootNode.value.outcome, EXPECTED_PROVISION);
          }

          for (const name of TENANT.services) {
            const service = services.get(name);
            const migrate = migrates.get(name);

            assert.ok(service !== undefined && migrate !== undefined, `missing runs of ${name}`);
            await invariants.checkWorkflowEnd(app, service, "COMPLETED", expectedService(name));
            await invariants.checkWorkflowEnd(app, migrate, "COMPLETED", expectedMigrate(name));
            const node = await app.step(provision, `svc_${name}`, prog.configureService);

            assert.equal(node.kind, "FOUND", JSON.stringify(node));

            if (node.kind === "FOUND") {
              assert.deepEqual(node.value.outcome, expectedService(name));
            }

            const step = await app.step(service, 4, prog.migrate);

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

          for (const body of ["schema", "seed"]) {
            await invariants.checkTokensGrow(url, body);
          }

          // history_matches_effects and crash_traceable: each step that stood at the gate lost one attempt on the
          // killed worker and completed on the retry; no other attempt is a loss.
          for (const [name, run] of services) {
            for (const [number, task] of [[1, prog.createSchema], [2, prog.seedData]] as const) {
              const taskRun = await helpers.childRun(app, run, number, task, {
                what: `the run of step ${String(number)} of ${name}`,
              });

              const facts = await invariants.attempts(app, taskRun);

              const lost = invariants.checkLostThenRetried(facts, {
                worker: killedWorker,
                subject: `${name} step ${String(number)}`,
              });

              assert.equal(lost, 1, `${name} step ${String(number)}: ${String(lost)} lost attempts`);
              assert.equal(facts.length, 2);
            }
          }

          for (const run of [root, provision, ...services.values(), ...migrates.values()]) {
            await invariants.checkLostWakeUps(app, run, killedWorker);
          }

          // lineage: each level names the step or node that made it.
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });
          await invariants.checkOrigin(app, provision, { kind: "SENT_BY_RUN", run: root.id, step: 3 });

          for (const [name, run] of services) {
            const node = await app.step(provision, `svc_${name}`, prog.configureService);

            assert.equal(node.kind, "FOUND", JSON.stringify(node));

            const serviceFacts = (node as { readonly value?: { readonly facts: { readonly number: number } } }).value?.facts;

            assert.notEqual(serviceFacts, undefined, `${name}: a FOUND node read has no facts`);
            await invariants.checkOrigin(app, run, {
              kind: "SENT_BY_RUN",
              run: provision.id,
              step: (serviceFacts as { readonly number: number }).number,
            });

            const migrate = migrates.get(name);

            assert.ok(migrate !== undefined, `missing migrate run of ${name}`);
            await invariants.checkOrigin(app, migrate, { kind: "SENT_BY_RUN", run: run.id, step: 4 });
            const created = await helpers.childRun(app, run, 1, prog.createSchema, { what: "create_schema run" });

            await invariants.checkOrigin(app, created, { kind: "SENT_BY_RUN", run: run.id, step: 1 });

            const firstNode = await helpers.childRun(app, migrate, "migrate_up", prog.migrateUp, {
              what: "migrate_up run",
            });

            await invariants.checkOrigin(app, firstNode, { kind: "SENT_BY_RUN", run: migrate.id, step: 1 });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
