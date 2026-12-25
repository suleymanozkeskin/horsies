// Scenario CMP-06 (composition): a durable parent returns with open children. Children that it started to cancel at its
// end stop; children that it started to keep running are released, finish, and their step end hooks read the release.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import { feedSince, watchFeed } from "./helpers_feed.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  CAMPAIGN_ID,
  WAVE_LABELS,
  hookKey,
  program,
} from "./programs/campaign.ts";
import { gateName, type Done, type Label } from "./programs/gated.ts";

const KEPT = ["send", "report"] as const;
const CANCELLED = ["audit", "audit_report"] as const;
const STEP_OF: Record<string, number> = { send: 1, report: 2, audit: 3, audit_report: 4 };

/** The step number of each child in the parent: the four children start in this order. */
const SIDE_STEP = 5;
const ANNOUNCE_STEP = 6;
/** The parent starts `side` after its four children and does not wait for it, then runs `announce`. */

/** The step `number` of `run` is open at the return: it ends CANCELLED and its one attempt saw the stop. */
async function checkStoppedStep(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  number: number,
  task: H.TaskDefinition<Label, Done, never>,
): Promise<void> {
  const read = (await readStep(app, run, number, task)) as {
    readonly kind: string;
    readonly value?: { readonly facts?: H.StepFacts };
  };

  const facts = read.value?.facts;

  // guarantee: D16p
  assert.ok(facts !== undefined && facts.state === "ENDED", `step stopped by the returned parent: ${JSON.stringify(read)}`);

  if (facts === undefined || facts.state !== "ENDED" || facts.run.kind !== "RUN") {
    throw new Error(JSON.stringify(read));
  }

  // guarantee: D16p
  assert.equal(facts.end, "CANCELLED", `step stopped by the returned parent: ${JSON.stringify(facts)}`);
  const attempts = await invariants.attempts(app, task.ref(facts.run.run as H.TaskRunId));
  const attempt = attempts[0];

  // guarantee: D16p
  assert.ok(attempts.length === 1 && attempt?.kind === "ENDED", `step stopped by the returned parent: ${JSON.stringify(attempts)}`);
  // guarantee: D16p
  assert.ok(attempt?.kind === "ENDED" && attempt.end.kind === "ATTEMPT_CANCELLED", `step stopped by the returned parent: ${JSON.stringify(attempts)}`);
}

function childOf(
  children: ReadonlyMap<string, invariants.AnyWorkflowRunRef>,
  label: string,
): invariants.AnyWorkflowRunRef {
  const child = children.get(label);

  // guarantee: D16p
  assert.ok(child !== undefined, `missing child ${label}`);

  return child;
}

async function readStep(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  node: string | number,
  definition: unknown,
): Promise<unknown> {
  const step = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    node: string | number,
    definition: unknown,
  ) => Promise<unknown>;

  return await step.call(app, run, node, definition);
}

function endedTaskRun(
  read: unknown,
  task: { ref(id: never): invariants.AnyTaskRunRef },
  subject: string,
): { readonly run: invariants.AnyTaskRunRef; readonly number: number } {
  const value = read as {
    readonly kind: string;
    readonly value?: { readonly facts?: H.StepFacts };
  };

  // guarantee: D18p
  assert.equal(value.kind, "FOUND", `${subject}: ${JSON.stringify(read)}`);

  if (value.kind !== "FOUND" || value.value?.facts === undefined) {
    throw new Error(`${subject}: ${JSON.stringify(read)}`);
  }

  const facts = value.value.facts;

  // guarantee: R32p
  assert.equal(facts.state, "ENDED", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.state !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  // guarantee: R18p
  assert.equal(facts.run.kind, "RUN", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.run.kind !== "RUN") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  return { run: task.ref(facts.run.run as never), number: facts.number };
}

describe("CMP-06 a returning parent cancels its cancel children and releases its keep children", () => {
  for (const mode of MODES) {
    test(`cmp_06_a_returning_parent_cancels_its_cancel_children_and_releases_its_keep_children [${mode}]`, async () => {
      await harness.withScenario("cmp06_campaign", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`campaign:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const feedStart = await watchFeed(app, "cmp06");

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.launchCampaign, { campaignId: CAMPAIGN_ID })
          );

          // guarantee: R28p
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;
          const children = new Map<string, invariants.AnyWorkflowRunRef>();

          children.set("send", await helpers.childRun(app, root, STEP_OF["send"] ?? 0, prog.sendWave, { what: "the run of child send" }));
          children.set("report", await helpers.childRun(app, root, STEP_OF["report"] ?? 0, prog.waveReport, { what: "the run of child report" }));
          children.set("audit", await helpers.childRun(app, root, STEP_OF["audit"] ?? 0, prog.auditWave, { what: "the run of child audit" }));
          children.set("audit_report", await helpers.childRun(app, root, STEP_OF["audit_report"] ?? 0, prog.auditReport, { what: "the run of child audit_report" }));

          // All four children stand at their gate, side stands at its gate, and announce at its own, before the return.
          await helpers.waitBodyKeys(url, "wave", new Set(WAVE_LABELS));
          await helpers.waitBodyKeys(url, "side", new Set([CAMPAIGN_ID]));
          await helpers.waitBodyKeys(url, "announce", new Set([CAMPAIGN_ID]));

          for (const label of KEPT) {
            const waited = await invariants.waitWorkflow(app, childOf(children, label), H.Duration.microseconds(0));

            // guarantee: X05p
            assert.equal(waited.kind, "STILL_OPEN", `${label}: ${JSON.stringify(waited)}`);
          }

          await ledger.openGate(url, gateName("announce", CAMPAIGN_ID));
          const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { campaignId: CAMPAIGN_ID } });
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          // The cancel children end CANCELLED_BY_PARENT; the keep children are open, and the parent's steps read
          // KEPT_RUNNING with the child id; the parent's history records the release twice.
          const cancelledOutcomes = new Map<string, unknown>();

          for (const label of CANCELLED) {
            const child = childOf(children, label);

            const waited = await harness.waitUntil(
              async () => {
                const outcome = await invariants.waitWorkflow(app, child, H.Duration.microseconds(0));

                return outcome.kind === "STILL_OPEN" ? undefined : outcome;
              },
              { bound: harness.STEP_BOUND, what: `${label} cancelled by its parent` },
            );

            const cancelled = waited as {
              readonly kind: string;
              readonly reason?: { readonly kind: string; readonly code?: string };
            };

            assert.equal(cancelled.kind, "NOT_COMPLETED", JSON.stringify(waited));
            assert.equal(cancelled.reason?.kind, "CANCELLED", JSON.stringify(waited));
            assert.equal(cancelled.reason?.code, "CANCELLED_BY_PARENT", JSON.stringify(waited));
            cancelledOutcomes.set(label, waited);
            await invariants.checkEndReads(
              app,
              child,
              "CANCELLED",
              (outcome) => {
                const value = outcome as { readonly kind: string; readonly reason?: { readonly kind: string } };

                return value.kind === "NOT_COMPLETED" && value.reason?.kind === "CANCELLED";
              },
              { subject: label },
            );

            const step = label === "audit"
              ? await app.step(root, STEP_OF[label] ?? 0, prog.auditWave)
              : await app.step(root, STEP_OF[label] ?? 0, prog.auditReport);

            assert.equal(step.kind, "FOUND", JSON.stringify(step));

            if (step.kind === "FOUND") {
              assert.ok(
                step.value.facts.state === "ENDED" && step.value.facts.end === "CANCELLED",
                `${label}: ${JSON.stringify(step.value.facts)}`,
              );
            }
          }

          for (const label of KEPT) {
            const child = childOf(children, label);
            const state = await app.state(child);

            assert.equal(state.kind, "FOUND", JSON.stringify(state));

            if (state.kind === "FOUND") {
              assert.equal(state.value.state.kind, "OPEN", `${label}: ${JSON.stringify(state.value.state)}`);
            }

            const waited = await invariants.waitWorkflow(app, child, H.Duration.microseconds(0));

            assert.equal(waited.kind, "STILL_OPEN", `${label}: ${JSON.stringify(waited)}`);

            const released = label === "send"
              ? await app.step(root, STEP_OF[label] ?? 0, prog.sendWave)
              : await app.step(root, STEP_OF[label] ?? 0, prog.waveReport);

            assert.equal(released.kind, "FOUND", JSON.stringify(released));

            if (released.kind !== "FOUND") {
              continue;
            }

            assert.equal(released.value.facts.state, "KEPT_RUNNING", `${label}: ${JSON.stringify(released.value.facts)}`);
            assert.ok(invariants.isSameId(released.value.facts.child, child.id), `${label}: child id`);

            const outcome = released.value.outcome;

            assert.equal(outcome?.kind, "NOT_COMPLETED", `${label}: ${JSON.stringify(outcome)}`);

            if (outcome?.kind === "NOT_COMPLETED") {
              const reason = outcome.reason as { readonly kind: string; readonly child?: { toText(): string } };

              assert.equal(reason.kind, "CHILD_STEP_KEPT_RUNNING", `${label}: ${JSON.stringify(outcome)}`);
              assert.notEqual(reason.child, undefined, `${label}: CHILD_STEP_KEPT_RUNNING has no child id: ${JSON.stringify(outcome)}`);
              assert.ok(
                reason.child !== undefined && invariants.isSameId(reason.child, child.id),
                `${label}: release child id`,
              );
            }
          }

          const released = (await feedSince(app, "cmp06", feedStart)).flatMap((event) =>
            event.kind === "CHILD_STEP_KEPT_RUNNING_EVENT" ? [event] : []
          );

          // The parent left its two keep children running, and no other run has such a step.
          // guarantee: E11p
          assert.deepEqual(
            released.map((event) => `${String(event.step)} ${event.child.toText()}`).sort(),
            KEPT.map((label) => `${String(STEP_OF[label])} ${childOf(children, label).id.toText()}`).sort(),
            `feed released child steps: ${JSON.stringify(released)}`,
          );
          assert.deepEqual(new Set(released.map((event) => event.run.toText())), new Set([root.id.toText()]), JSON.stringify(released));
          const releaseEvents = invariants.eventsOf(await invariants.history(app, root), "CHILD_STEP_KEPT_RUNNING_EVENT");

          const orderedReleases = [...releaseEvents].sort((left, right) => left.step - right.step);
          const orderedKept = [...KEPT].sort((left, right) => (STEP_OF[left] ?? 0) - (STEP_OF[right] ?? 0));

          assert.equal(orderedReleases.length, orderedKept.length, JSON.stringify(releaseEvents));
          orderedKept.forEach((label, index) => {
            const event = orderedReleases[index];
            const child = childOf(children, label);

            assert.equal(event?.step, STEP_OF[label], JSON.stringify(releaseEvents));
            assert.ok(event !== undefined && invariants.isSameId(event.child, child.id), JSON.stringify(releaseEvents));
          });

          // Released children finish when their gate opens; the step end hooks of the two released steps ran once each,
          // with the release as their input.
          const hookKeys = new Set(
            KEPT.map((label) => hookKey(STEP_OF[label] ?? 0, childOf(children, label).id.toText())),
          );

          await helpers.waitEffectKeys(url, "hook_record", hookKeys);

          for (const label of KEPT) {
            await ledger.openGate(url, gateName("wave", label));
          }

          const finished: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
            [root, end],
            ...[...cancelledOutcomes.entries()].map(
              ([label, outcome]): [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown] => [
                childOf(children, label),
                outcome,
              ],
            ),
          ];

          for (const label of KEPT) {
            const child = childOf(children, label);
            const done = await helpers.waitForEnd(app, child, { bound: harness.STEP_BOUND });

            assert.deepEqual(done, { kind: "COMPLETED", value: { stage: "wave", label } }, `${label}: ${JSON.stringify(done)}`);
            await invariants.checkWorkflowEnd(app, child, "COMPLETED", done);
            finished.push([child, done]);
            const stepNumber = STEP_OF[label] ?? 0;
            const foundHooks = await app.endHooks(root, { step: stepNumber });

            assert.equal(foundHooks.kind, "FOUND", `${label}: ${JSON.stringify(foundHooks)}`);

            if (foundHooks.kind !== "FOUND") {
              throw new Error(`${label}: ${JSON.stringify(foundHooks)}`);
            }

            assert.equal(foundHooks.value.runs.length, 1, `${label}: ${JSON.stringify(foundHooks)}`);
            const hookRunId = foundHooks.value.runs[0];

            assert.ok(hookRunId !== undefined, `${label}: ${JSON.stringify(foundHooks)}`);

            if (hookRunId === undefined) {
              throw new Error(`${label}: ${JSON.stringify(foundHooks)}`);
            }

            const hookRef = prog.recordChildEnd.ref(hookRunId as H.TaskRunId);
            const hookEnd = await invariants.waitWorkflow(app, hookRef, harness.STEP_BOUND);

            assert.deepEqual(
              hookEnd,
              { kind: "COMPLETED", value: { hook: hookKey(stepNumber, child.id.toText()) } },
              `${label}: ${JSON.stringify(hookEnd)}`,
            );
            await invariants.checkOrigin(app, hookRef, { kind: "END_HOOK_OF", run: root.id, step: stepNumber });
            finished.push([hookRef, hookEnd]);
          }

          await helpers.checkFreshAppReads(prog.definitions, url, finished);

          // history_matches_effects: every wave task run and the announce step made one ended attempt and its origin.
          for (const [label, child] of children) {
            const useWaveNode = label === "report" || label === "audit_report";
            const taskDef = useWaveNode ? prog.waveNode : prog.waveStep;

            const read = await readStep(
              app,
              child,
              useWaveNode ? "wave" : 1,
              taskDef,
            );

            const made = endedTaskRun(read, taskDef, `${label} wave`);
            const attempts = await invariants.attempts(app, made.run);

            assert.ok(
              attempts.length === 1 && attempts[0]?.kind === "ENDED",
              `${label}: ${JSON.stringify(attempts)}`,
            );
            await invariants.checkOrigin(app, made.run, {
              kind: "SENT_BY_RUN",
              run: child.id,
              step: made.number,
            });
          }

          await checkStoppedStep(app, root, SIDE_STEP, prog.sideStep);
          await ledger.openGate(url, gateName("side", CAMPAIGN_ID));

          const announceStepInfo = { number: ANNOUNCE_STEP };

          const announceStepRead = await app.step(root, announceStepInfo.number, prog.announceStep);
          const announceMade = endedTaskRun(announceStepRead, prog.announceStep, "announce step");
          const announceAttempts = await invariants.attempts(app, announceMade.run);

          assert.equal(announceAttempts.length, 1, JSON.stringify(announceAttempts));
          const announceAttempt = announceAttempts[0];

          assert.ok(
            announceAttempt !== undefined && announceAttempt.kind === "ENDED",
            JSON.stringify(announceAttempts),
          );

          if (announceAttempt === undefined || announceAttempt.kind !== "ENDED") {
            throw new Error(JSON.stringify(announceAttempts));
          }

          assert.equal(
            announceAttempt.end.kind,
            "ATTEMPT_COMPLETED",
            JSON.stringify(announceAttempt),
          );
          await invariants.checkOrigin(app, announceMade.run, {
            kind: "SENT_BY_RUN",
            run: root.id,
            step: announceStepInfo.number,
          });

          // The released steps of the parent stay KEPT_RUNNING after their children complete.
          for (const label of KEPT) {
            const child = childOf(children, label);
            const definition = label === "send" ? prog.sendWave : prog.waveReport;

            const releasedAfter = await readStep(app, root, STEP_OF[label] ?? 0, definition) as {
              readonly kind: string;
              readonly value?: { readonly facts?: H.StepFacts; readonly outcome?: unknown };
            };

            assert.equal(releasedAfter.kind, "FOUND", JSON.stringify(releasedAfter));

            if (releasedAfter.kind !== "FOUND" || releasedAfter.value?.facts === undefined) {
              throw new Error(JSON.stringify(releasedAfter));
            }

            const facts = releasedAfter.value.facts;

            assert.equal(facts.state, "KEPT_RUNNING", `${label}: ${JSON.stringify(facts)}`);

            if (facts.state !== "KEPT_RUNNING") {
              throw new Error(`${label}: ${JSON.stringify(facts)}`);
            }

            assert.ok(invariants.isSameId(facts.child, child.id), `${label}: release child id`);

            const outcome = releasedAfter.value.outcome as {
              readonly kind?: string;
              readonly reason?: { readonly kind?: string; readonly child?: { toText(): string } };
            } | undefined;

            assert.equal(outcome?.kind, "NOT_COMPLETED", `${label}: ${JSON.stringify(outcome)}`);
            assert.equal(outcome?.reason?.kind, "CHILD_STEP_KEPT_RUNNING", `${label}: ${JSON.stringify(outcome)}`);
            assert.ok(
              outcome?.reason?.child !== undefined && invariants.isSameId(outcome.reason.child, child.id),
              `${label}: release outcome child id`,
            );
          }

          // effects_once and bodies_bounded: announce once, the two kept waves, one hook record per released step; the
          // cancelled children applied nothing past their gate.
          await invariants.checkEffectsOnce(url, {
            announce: new Set([CAMPAIGN_ID]),
            wave: new Set(KEPT),
            hook_record: hookKeys,
          });

          const expectedStarts: Record<string, number> = {};

          for (const label of WAVE_LABELS) {
            expectedStarts[invariants.pairKey("wave", label)] = 1;
          }

          expectedStarts[invariants.pairKey("announce", CAMPAIGN_ID)] = 1;
          expectedStarts[invariants.pairKey("side", CAMPAIGN_ID)] = 1;

          for (const key of hookKeys) {
            expectedStarts[invariants.pairKey("hook_record", key)] = 1;
          }

          await invariants.checkBodyStarts(url, expectedStarts);

          // lineage and no_stuck_run.
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

          for (const label of WAVE_LABELS) {
            await invariants.checkOrigin(app, childOf(children, label), {
              kind: "SENT_BY_RUN",
              run: root.id,
              step: STEP_OF[label] ?? 0,
            });
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 360_000);
  }
});

describe("CMP-06 a member that lost wait_first is stopped when the parent returns", () => {
  for (const mode of MODES) {
    test(`cmp_06_a_member_that_lost_wait_first_is_stopped_when_the_parent_returns [${mode}]`, async () => {
      await harness.withScenario("cmp06_race_return", async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`campaign:${mode}`, { name: "w1" });
        const label = "race1";

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.raceReturn, { campaignId: label }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;

          await helpers.waitBodyKeys(url, "race_a", new Set([label]));
          await helpers.waitBodyKeys(url, "race_b", new Set([label]));
          await ledger.openGate(url, gateName("race_a", label));
          const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { campaignId: label } });
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
          await ledger.openGate(url, gateName("race_b", label));
          await checkStoppedStep(app, root, 2, prog.raceB);
          const lost = (await ledger.effects(url)).filter((effect) => effect.effect === "race_b");

          // guarantee: D16p
          assert.deepEqual(lost, [], `step stopped by the returned parent: ${JSON.stringify(lost)}`);
          await invariants.checkEffectsOnce(url, { race_a: new Set([label]) });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("race_a", label)]: 1,
            [invariants.pairKey("race_b", label)]: 1,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});
