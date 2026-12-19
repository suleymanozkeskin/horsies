// Scenario SIG-05: graceful shutdown of import jobs. End requests to durable parents with every kind of open child:
// the window passes or the code accepts the request; a second request keeps the first window.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import {
  CHILD_STEP_NUMBER,
  ROLES,
  childLabel,
  program,
  type ChildForm,
  type ImportIn,
  type Program,
} from "./programs/imports.ts";

const WINDOW = H.Duration.seconds(3);

const JOBS: Record<string, ImportIn> = {
  JD: { label: "JD", childForm: "durable", accepting: false },
  JG: { label: "JG", childForm: "graph", accepting: false },
  JA: { label: "JA", childForm: "durable", accepting: true },
};

// The specification: how each job ends, and the state change that began its ending.
const END_OF: Record<string, readonly [H.CancelCause, H.StateChangeCause]> = {
  JD: ["END_WINDOW_PASSED", "ENDING_BY_END_WINDOW"],
  JG: ["END_WINDOW_PASSED", "ENDING_BY_END_WINDOW"],
  JA: ["END_REQUEST_ACCEPTED_BY_CODE", "ENDING_BY_CODE_AFTER_END_REQUEST"],
};

async function startWorkflow<T>(
  app: H.Horsies,
  workflow: H.DurableFunctionDefinition<any, any, any>,
  input: unknown,
): Promise<any> {
  const started = await harness.whenRangeOpen(() => (app.start as any).call(app, workflow, input) as Promise<any>);

  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  return started.run;
}

async function childrenOf(
  app: H.Horsies,
  prog: Program,
  job: string,
  root: invariants.AnyWorkflowRunRef,
): Promise<Record<string, any>> {
  const definition = prog.childDefinition(JOBS[job]?.childForm as ChildForm);
  const found: Record<string, any> = {};

  for (const role of ROLES) {
    const number = CHILD_STEP_NUMBER[role];

    assert.ok(number !== undefined, `no step number of ${role}`);
    found[role] = await helpers.childRun(app, root, number, definition as { ref(id: never): any }, {
      what: `the run of ${job}:${role}`,
    });
  }

  return found;
}

async function checkCancelledByReads(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  cause: H.CancelCause,
): Promise<void> {
  const waited = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));
  const value = waited as { readonly kind: string; readonly reason?: { readonly kind: string; readonly code?: string } };

  assert.equal(value.kind, "NOT_COMPLETED", JSON.stringify(waited));
  assert.equal(value.reason?.kind, "CANCELLED", JSON.stringify(waited));
  assert.equal(value.reason?.code, cause, JSON.stringify(waited));
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.ok(
      state.value.state.kind === "ENDED" && state.value.state.end === "CANCELLED",
      JSON.stringify(state.value.state),
    );
  }
}

describe("SIG-05 end requests reach durable parents with every kind of open child", () => {
  for (const mode of MODES) {
    test(`sig_05_end_requests_reach_durable_parents_with_every_kind_of_open_child [${mode}]`, async () => {
      await harness.withScenario("sig05_imports", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`imports:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const roots = new Map<string, invariants.AnyDurableRunRef>();

          for (const [job, value] of Object.entries(JOBS)) {
            roots.set(job, await startWorkflow(app, prog.importJob, value));
          }

          for (const job of Object.keys(JOBS)) {
            await helpers.waitBodyKeys(url, "child", new Set(ROLES.map((role) => childLabel(job, role))));
          }

          const kids = new Map<string, Record<string, any>>();

          for (const [job, root] of roots) {
            kids.set(job, await childrenOf(app, prog, job, root));
          }

          // The end request: recorded once per run; a second request keeps the first window.
          const windows = new Map<string, Date>();

          for (const [job, root] of roots) {
            const requested = await app.requestEnd(root, { window: WINDOW, reason: `${job}: shut down` });

            assert.equal(requested.kind, "END_REQUEST_RECORDED", JSON.stringify(requested));

            if (requested.kind === "END_REQUEST_RECORDED") {
              windows.set(job, requested.windowEndsAt);
            }
          }

          const jdRoot = roots.get("JD");

          assert.ok(jdRoot !== undefined, "no JD root");

          const again = await app.requestEnd(jdRoot, {
            window: H.Duration.minutes(5),
            reason: "JD: a later request",
          });

          const firstWindow = windows.get("JD");

          assert.equal(again.kind, "EARLIER_END_REQUEST_KEPT", JSON.stringify(again));

          if (again.kind === "EARLIER_END_REQUEST_KEPT") {
            assert.ok(
              firstWindow !== undefined && again.windowEndsAt.getTime() === firstWindow.getTime(),
              JSON.stringify(again),
            );
          }

          for (const [job, root] of roots) {
            await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

            for (const role of ["cancel", "waited"] as const) {
              const child = kids.get(job)?.[role];

              assert.ok(child !== undefined, `no ${job}/${role}`);
              await helpers.waitForEnd(app, child, { bound: harness.STEP_BOUND });
            }
          }

          for (const job of Object.keys(JOBS)) {
            for (const role of ROLES) {
              await ledger.openGate(url, gateName("child", childLabel(job, role)));
            }
          }

          for (const job of Object.keys(JOBS)) {
            const keep = kids.get(job)?.["keep"];

            assert.ok(keep !== undefined, `no ${job}/keep`);
            await helpers.waitForEnd(app, keep, { bound: harness.STEP_BOUND });
          }

          for (const [job, root] of roots) {
            const spec = END_OF[job];

            assert.ok(spec !== undefined, `no spec of ${job}`);
            const [cancelCode, cause] = spec;

            await checkCancelledByReads(app, root, cancelCode);

            if (job === "JA") {
              await invariants.checkWorkflowNotCompleted(app, root, "CANCELLED", "CANCELLED", cancelCode);
              const events = await invariants.history(app, root);

              assert.equal(invariants.eventsOf(events, "END_REQUESTED_EVENT").length, 1, `${job}: end requests recorded`);
              assert.equal(
                (await invariants.stateCauses(app, root)).filter((item) => item === cause).length,
                1,
                job,
              );

              const flushSteps = (await invariants.steps(app, root)).filter(
                (step): step is H.StepEnded => step.state === "ENDED" && step.kind === "TASK",
              );

              assert.equal(flushSteps.length, 1, `${job}: flush steps ${JSON.stringify(flushSteps)}`);
              const onlyFlush = flushSteps[0];

              assert.ok(onlyFlush !== undefined, "no flush step");
              const flushStep = await app.step(root, onlyFlush.number, prog.flush);

              assert.equal(flushStep.kind, "FOUND", JSON.stringify(flushStep));

              if (flushStep.kind === "FOUND") {
                assert.equal(flushStep.value.outcome?.kind, "COMPLETED", JSON.stringify(flushStep.value.outcome));
              }

              const endedAt = events.find(
                (entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT",
              )?.at;

              assert.ok(endedAt !== undefined, "no end event");
              assert.ok(onlyFlush.recordedAt.getTime() <= endedAt.getTime(), `${onlyFlush.recordedAt.toISOString()} after ${endedAt.toISOString()}`);
            }

            for (const role of ["cancel", "waited"] as const) {
              const child = kids.get(job)?.[role];

              assert.ok(child !== undefined, `no ${job}/${role}`);
              await invariants.checkWorkflowNotCompleted(app, child, "CANCELLED", "CANCELLED", "CANCELLED_BY_PARENT");
            }

            const keep = kids.get(job)?.["keep"];

            assert.ok(keep !== undefined, `no ${job}/keep`);
            const done = await invariants.waitWorkflow(app, keep, H.Duration.microseconds(0));

            assert.deepEqual(done, {
              kind: "COMPLETED",
              value: { stage: "child", label: childLabel(job, "keep") },
            });
            await invariants.checkWorkflowEnd(app, keep, "COMPLETED", done);
            const keepNumber = CHILD_STEP_NUMBER["keep"];

            assert.ok(keepNumber !== undefined, "no keep step number");
            const definition = prog.childDefinition(JOBS[job]?.childForm as ChildForm);
            const step = await (app.step as any).call(app, root, keepNumber, definition);

            assert.equal(step.kind, "FOUND", JSON.stringify(step));

            if (step.kind === "FOUND") {
              assert.equal(step.value.facts.state, "RELEASED", JSON.stringify(step.value.facts));
              assert.ok(invariants.isSameId(step.value.facts.child, keep.id), `${job}: released ${JSON.stringify(step.value.facts.child)}`);
            }

            for (const role of ROLES) {
              const child = kids.get(job)?.[role];

              assert.ok(child !== undefined, `no ${job}/${role}`);
              const number = CHILD_STEP_NUMBER[role];

              assert.ok(number !== undefined, `no step number of ${role}`);
              await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", run: root.id, step: number });
            }

            await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });
          }

          // The accepting job ran its flush step once, before it ended; the others ran none.
          await invariants.checkEffectsOnce(url, {
            child: new Set(Object.keys(JOBS).map((job) => childLabel(job, "keep"))),
            flush: new Set(["JA"]),
          });

          const expectedStarts: Record<string, number> = {};

          for (const job of Object.keys(JOBS)) {
            for (const role of ROLES) {
              expectedStarts[invariants.pairKey("child", childLabel(job, role))] = 1;
            }
          }

          expectedStarts[invariants.pairKey("flush", "JA")] = 1;
          await invariants.checkBodyStarts(url, expectedStarts);

          const fresh: [invariants.AnyWorkflowRunRef, unknown][] = [];

          for (const job of Object.keys(JOBS)) {
            const keep = kids.get(job)?.["keep"];

            assert.ok(keep !== undefined, `no ${job}/keep`);
            fresh.push([keep, { kind: "COMPLETED", value: { stage: "child", label: childLabel(job, "keep") } }]);
          }

          await helpers.checkFreshAppReads(prog.definitions, url, fresh);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }

  test("sig_05_bug_the_history_of_a_run_that_received_an_end_request_is_readable", async () => {
    await harness.withScenario("sig05_history", async ({ url, workers }) => {
      const prog = program("shared_async");

      workers.start("imports:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const jd = JOBS["JD"];

        assert.ok(jd !== undefined, "no JD input");
        const root = await startWorkflow(app, prog.importJob, jd);

        await helpers.waitBodyKeys(url, "child", new Set(ROLES.map((role) => childLabel("JD", role))));
        const requested = await app.requestEnd(root, { window: WINDOW, reason: "JD: shut down" });

        assert.equal(requested.kind, "END_REQUEST_RECORDED", JSON.stringify(requested));
        await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        for (const role of ROLES) {
          await ledger.openGate(url, gateName("child", childLabel("JD", role)));
        }

        const events = await invariants.history(app, root);

        assert.equal(invariants.eventsOf(events, "END_REQUESTED_EVENT").length, 1);
        const causes = await invariants.stateCauses(app, root);
        const cause = END_OF["JD"]?.[1];

        assert.ok(cause !== undefined, "no JD cause");
        assert.equal(causes.filter((item) => item === cause).length, 1, JSON.stringify(causes));
      });
    });
  }, 120_000);
});
