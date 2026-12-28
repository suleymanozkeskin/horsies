// Scenario VER-03: a pricing engine upgrade. Version routing between workers of two builds, a version move after a
// verified replay, a move that the replay of the target refuses, a child on the newest version, and a rolling deploy
// that refuses new runs.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { comparable, feedSince, watchFeed } from "./helpers_feed.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  ALL_VERSIONS,
  Begin,
  Go,
  VERSIONS_VARIABLE,
  program,
} from "./programs/pricing.ts";

const END_BOUND = H.Duration.seconds(60);
const MODE = "shared_async" as const;

describe("VER-03 workers serve the versions they register, a move replays first and a child takes the newest version", () => {
  test("ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version", async () => {
    await harness.withScenario("ver03_pricing", async ({ url, workers: manager }) => {
      const everything = program(MODE, ALL_VERSIONS);
      const locator = `pricing:${MODE}`;

      const worker = (name: string, versions: readonly number[]): harness.WorkerProcess =>
        manager.start(locator, { name, env: { [VERSIONS_VARIABLE]: versions.join(",") } });

      await harness.openApp(everything.definitions, url, async (app) => {
        // Version 2 is registered by a worker of the new build, which then stops: the registry keeps the version. Worker A
        // registers version 1 only. A run of version 2 is started first and a run of version 1 after it: A claims the
        // run of version 1 and never the run of version 2.
        const registrar = worker("registrar", [1, 2]);

        await helpersH.liveWorkerId(app, registrar.pid);
        const feedStart = await watchFeed(app, "ver03");
        await registrar.terminate();
        const workerA = worker("worker-a", [1]);
        const aId = await helpersH.liveWorkerId(app, workerA.pid);
        const price2 = helpersH.must(everything.priceRuns.get(2), "missing version 2 definition");
        const price1 = helpersH.must(everything.priceRuns.get(1), "missing version 1 definition");
        const v2Run = await helpersH.startWorkflow(app, price2, { label: "V2" });
        const pRun = await helpersH.startWorkflow(app, price1, { label: "P" });

        await helpersH.waitSuspendedIn(app, pRun, "WAIT_FOR_FIRST", { what: "P waiting for Go on worker A" });

        const v2Kinds = (await invariants.history(app, v2Run)).map((entry) => entry.event.kind);

        // guarantee: P8-10
        assert.deepEqual(v2Kinds, ["WORKFLOW_RUN_STARTED_EVENT"], "worker A claimed the run of version 2");

        const quoteStarts = await ledger.bodyStarts(url, "quote");

        // guarantee: D40p
        assert.ok(
          quoteStarts.every((start) => start.key === "P"),
          `a quote body started for another run: ${JSON.stringify(quoteStarts)}`,
        );

        const workerB = worker("worker-b", [1, 2]);
        const bId = await helpersH.liveWorkerId(app, workerB.pid);

        await helpersH.waitSuspendedIn(app, v2Run, "WAIT_FOR_FIRST", { what: "V2 waiting for Go on worker B" });

        const v2Workers = invariants.eventsOf(await invariants.history(app, v2Run), "WAKE_UP_ENDED_EVENT")
          .map((event) => event.worker);

        // guarantee: D41p
        assert.ok(v2Workers.length > 0, "V2 had no wake-up");
        // guarantee: D42p
        assert.ok(
          v2Workers.every((workerId) => invariants.isSameId(workerId, bId)),
          `V2 workers: ${JSON.stringify(v2Workers.map((workerId) => workerId.toText()))}`,
        );

        const pWorkers = invariants.eventsOf(await invariants.history(app, pRun), "WAKE_UP_ENDED_EVENT")
          .map((event) => event.worker);

        const pFirst = helpersH.must(pWorkers[0], "P had no wake-up");

        // guarantee: R50p
        assert.ok(invariants.isSameId(pFirst, aId), "P first wake-up is not on worker A");
        // guarantee: E08p
        assert.ok(
          pWorkers.every((workerId) => invariants.isSameId(workerId, aId) || invariants.isSameId(workerId, bId)),
          `P workers: ${JSON.stringify(pWorkers.map((workerId) => workerId.toText()))}`,
        );

        // move: recorded now, and it wakes the run: the version changes when that wake-up replays on version 2, which can be
        // before the next read.
        const moved = await app.moveToVersion(pRun, { version: 2, reason: "P moves to version 2" });

        assert.equal(moved.kind, "VERSION_MOVE_RECORDED", JSON.stringify(moved));

        if (moved.kind === "VERSION_MOVE_RECORDED") {
          assert.equal(moved.version, 2, JSON.stringify(moved));
        }

        const pState = await app.state(pRun);

        assert.equal(pState.kind, "FOUND", JSON.stringify(pState));

        if (pState.kind === "FOUND") {
          const { workflowVersion, pendingVersionMove } = pState.value;
          const recorded = workflowVersion === 1 && pendingVersionMove === 2;
          const replayed = workflowVersion === 2 && pendingVersionMove === undefined;

          assert.ok(recorded || replayed, JSON.stringify(pState.value));
        }

        const qRun = await helpersH.startWorkflow(app, price1, { label: "Q" });

        await helpersH.waitSuspendedIn(app, qRun, "WAIT_FOR_FIRST", { what: "Q waiting for Go" });

        const unregistered = await app.moveToVersion(qRun, { version: 3, reason: "Q to a version nobody registered" });

        assert.equal(unregistered.kind, "NOT_APPLIED", JSON.stringify(unregistered));

        if (unregistered.kind === "NOT_APPLIED") {
          const reason = unregistered.reason as { readonly kind: string; readonly code?: string };

          assert.equal(reason.kind, "DEPLOY_ERROR", JSON.stringify(unregistered));
          assert.equal(reason.code, "WORKFLOW_VERSION_NOT_REGISTERED", JSON.stringify(unregistered));
        }

        for (const [label, run] of [["P", pRun], ["V2", v2Run]] as const) {
          const sent = await app.signal(run, Go, { by: "ops" }, { matchKey: label });

          assert.equal(sent.kind, "SIGNALED", `${label}: ${JSON.stringify(sent)}`);
        }

        const pEnd = await helpersH.waitForEnd(app, pRun, { bound: END_BOUND });
        const v2End = await helpersH.waitForEnd(app, v2Run, { bound: END_BOUND });

        assert.deepEqual(pEnd, { kind: "COMPLETED", value: { label: "P", codeVersion: 2 } }, JSON.stringify(pEnd));
        assert.deepEqual(v2End, { kind: "COMPLETED", value: { label: "V2", codeVersion: 2 } }, JSON.stringify(v2End));

        const pStateAfter = await app.state(pRun);

        assert.equal(pStateAfter.kind, "FOUND", JSON.stringify(pStateAfter));

        if (pStateAfter.kind === "FOUND") {
          assert.equal(pStateAfter.value.workflowVersion, 2, JSON.stringify(pStateAfter.value));
          assert.equal(pStateAfter.value.pendingVersionMove, undefined, JSON.stringify(pStateAfter.value));
        }

        const moves = (await feedSince(app, "ver03", feedStart)).filter((event) => event.kind === "VERSION_MOVED_EVENT");

        // guarantee: E11p
        assert.deepEqual(comparable(moves), [{ kind: "VERSION_MOVED_EVENT", runId: pRun.id.toText(), version: 2 }], `feed version moves: ${JSON.stringify(moves)}`);
        const pEvents = await invariants.history(app, pRun);
        const movedEvents = invariants.eventsOf(pEvents, "VERSION_MOVED_EVENT");

        assert.equal(movedEvents.length, 1, JSON.stringify(pEvents));
        const movedEvent = helpersH.must(movedEvents[0], "missing version moved event");

        assert.ok(invariants.isSameId(movedEvent.runId, pRun.id), JSON.stringify(movedEvent));
        assert.equal(movedEvent.version, 2, JSON.stringify(movedEvent));
        const moveIndex = pEvents.findIndex((entry) => entry.event.kind === "VERSION_MOVED_EVENT");
        const afterMove = pEvents.slice(moveIndex);
        const afterMoveWorkers = invariants.eventsOf(afterMove, "WAKE_UP_ENDED_EVENT").map((event) => event.worker);

        assert.ok(afterMoveWorkers.length > 0, "no wake-up after the move");
        assert.ok(
          afterMoveWorkers.every((workerId) => invariants.isSameId(workerId, bId)),
          `wake-ups after the move: ${JSON.stringify(afterMoveWorkers.map((workerId) => workerId.toText()))}`,
        );

        // The family runs its child on the newest registered version once every worker registers version 2: worker A
        // restarts on version 2. The parent stays on version 1.
        await workerA.terminate();
        const workerA2 = worker("worker-a2", [1, 2]);
        const a2Id = await helpersH.liveWorkerId(app, workerA2.pid);
        const fRun = await helpersH.startWorkflow(app, everything.priceFamily, { label: "F" });

        await helpersH.waitSuspendedIn(app, fRun, "WAIT_FOR_FIRST", { what: "F waiting for Begin" });

        const sentBegin = await app.signal(fRun, Begin, { by: "ops" }, { matchKey: "F" });

        assert.equal(sentBegin.kind, "SIGNALED", JSON.stringify(sentBegin));
        const childNumber = (await waitForChildStep(app, fRun)).number;
        const childRef = await helpersH.childRun(app, fRun, childNumber, price2, { what: "the child of F" });

        await helpersH.waitSuspendedIn(app, childRef, "WAIT_FOR_FIRST", { what: "the child of F waiting for Go" });

        const childWakeWorkers = invariants
          .eventsOf(await invariants.history(app, childRef), "WAKE_UP_ENDED_EVENT")
          .map((event) => event.worker);

        assert.ok(
          childWakeWorkers.length > 0 &&
            childWakeWorkers.every(
              (workerId) => invariants.isSameId(workerId, bId) || invariants.isSameId(workerId, a2Id),
            ),
          `the v2 child wake-ups ran on ${JSON.stringify(childWakeWorkers.map((workerId) => workerId.toText()))}, expected workers serving v2: B ${bId.toText()} or A2 ${a2Id.toText()}`,
        );
        const childState = await app.state(childRef);
        const fState = await app.state(fRun);

        assert.equal(childState.kind, "FOUND", JSON.stringify(childState));
        assert.equal(fState.kind, "FOUND", JSON.stringify(fState));

        if (childState.kind === "FOUND" && fState.kind === "FOUND") {
          assert.equal(childState.value.workflowVersion, 2, JSON.stringify(childState.value));
          assert.equal(fState.value.workflowVersion, 1, JSON.stringify(fState.value));
        }

        const sentChild = await app.signal(childRef, Go, { by: "ops" }, { matchKey: "F-child" });

        assert.equal(sentChild.kind, "SIGNALED", JSON.stringify(sentChild));
        const fEnd = await helpersH.waitForEnd(app, fRun, { bound: END_BOUND });

        assert.deepEqual(
          fEnd,
          { kind: "COMPLETED", value: { label: "F-child", codeVersion: 2 } },
          JSON.stringify(fEnd),
        );

        // Version 3 is registered by worker B's replacement: the move of Q is recorded, and the replay on version 3
        // (another first step) refuses it; Q goes on and ends on version 1. Worker A2 is stopped first: it also serves
        // version 1 and could claim Q's continuation, while the assertion expects worker B2 only.
        await workerA2.terminate();
        await workerB.terminate();
        const workerB2 = worker("worker-b2", [1, 2, 3]);
        const b2Id = await helpersH.liveWorkerId(app, workerB2.pid);
        const movedQ = await app.moveToVersion(qRun, { version: 3, reason: "Q to version 3" });

        assert.equal(movedQ.kind, "VERSION_MOVE_RECORDED", JSON.stringify(movedQ));

        if (movedQ.kind === "VERSION_MOVE_RECORDED") {
          assert.equal(movedQ.version, 3, JSON.stringify(movedQ));
        }

        const sentQ = await app.signal(qRun, Go, { by: "ops" }, { matchKey: "Q" });

        assert.equal(sentQ.kind, "SIGNALED", JSON.stringify(sentQ));
        const qEnd = await helpersH.waitForEnd(app, qRun, { bound: END_BOUND });

        assert.deepEqual(qEnd, { kind: "COMPLETED", value: { label: "Q", codeVersion: 1 } }, JSON.stringify(qEnd));

        const qEvents = await invariants.history(app, qRun);
        const refused = invariants.eventsOf(qEvents, "VERSION_MOVE_REFUSED_EVENT");

        assert.equal(refused.length, 1, JSON.stringify(qEvents));
        const refusedEvent = helpersH.must(refused[0], "missing version move refused event");

        assert.ok(invariants.isSameId(refusedEvent.runId, qRun.id), JSON.stringify(refusedEvent));
        assert.equal(refusedEvent.version, 3, JSON.stringify(refusedEvent));
        assert.deepEqual(invariants.eventsOf(qEvents, "VERSION_MOVED_EVENT"), []);

        const qState = await app.state(qRun);

        assert.equal(qState.kind, "FOUND", JSON.stringify(qState));

        if (qState.kind === "FOUND") {
          assert.equal(qState.value.workflowVersion, 1, JSON.stringify(qState.value));
          assert.equal(qState.value.pendingVersionMove, undefined, JSON.stringify(qState.value));
        }

        assert.ok(refusedEvent.detail.includes("step 1"), refusedEvent.detail);
        const refusedAt = qEvents.findIndex((entry) => entry.event.kind === "VERSION_MOVE_REFUSED_EVENT");

        const afterRefused = invariants.eventsOf(qEvents.slice(refusedAt), "WAKE_UP_ENDED_EVENT")
          .map((event) => event.worker);

        assert.ok(
          afterRefused.some((workerId) => invariants.isSameId(workerId, b2Id)) &&
            afterRefused.every(
              (workerId) =>
                invariants.isSameId(workerId, a2Id) || invariants.isSameId(workerId, b2Id),
            ),
          `wake-ups after the refused move: ${JSON.stringify(afterRefused.map((workerId) => workerId.toText()))}`,
        );

        // A rolling deploy: an app made with refuseSendsAndStarts refuses runs and writes nothing; the workers keep
        // serving the run that is open.
        const rRun = await helpersH.startWorkflow(app, price1, { label: "R" });

        await helpersH.waitSuspendedIn(app, rRun, "WAIT_FOR_FIRST", { what: "R waiting for Go" });

        const quoteStartsBefore = (await ledger.bodyStarts(url, "quote")).length;

        const refusing = H.Perennial.create(everything.definitions, {
          database: { url },
          refuseSendsAndStarts: true,
        });

        assert.equal(refusing.kind, "OK", JSON.stringify(refusing));

        if (refusing.kind !== "OK") {
          throw new Error(`refusing app was refused: ${JSON.stringify(refusing)}`);
        }

        const quoteTask = helpersH.must(everything.tasks.get("quote"), "missing quote task");

        try {
          const notStarted = await refusing.value.start(price1, { label: "X" });
          const notSent = await refusing.value.send(quoteTask, { label: "S" });

          for (const refusal of [notStarted, notSent]) {
            assert.ok(
              refusal.kind === "NOT_STARTED" || refusal.kind === "NOT_SENT",
              JSON.stringify(refusal),
            );
            const reason = (refusal as { readonly reason: { readonly kind: string; readonly code?: string } }).reason;

            assert.equal(reason.kind, "DEPLOY_ERROR", JSON.stringify(refusal));
            assert.equal(reason.code, "SENDS_AND_STARTS_TURNED_OFF", JSON.stringify(refusal));
          }
        } finally {
          await refusing.value.close();
        }

        const openRuns = await app.ops.listRuns(H.RunFilter.openWorkflowRuns({ states: ["ACTIVE"] }), {
          pageSize: invariants.PAGE_SIZE,
        });

        assert.equal(openRuns.kind, "FOUND", JSON.stringify(openRuns));

        if (openRuns.kind === "FOUND") {
          assert.equal(openRuns.value.items.length, 1, JSON.stringify(openRuns.value.items));
          const row = helpersH.must(openRuns.value.items[0], "missing active run row");

          assert.equal(row.kind, "WORKFLOW", JSON.stringify(row));

          if (row.kind === "WORKFLOW") {
            assert.ok(invariants.isSameId(row.runId, rRun.id), JSON.stringify(row));
          }
        }

        const sentR = await app.signal(rRun, Go, { by: "ops" }, { matchKey: "R" });

        assert.equal(sentR.kind, "SIGNALED", JSON.stringify(sentR));
        const rEnd = await helpersH.waitForEnd(app, rRun, { bound: END_BOUND });

        assert.deepEqual(rEnd, { kind: "COMPLETED", value: { label: "R", codeVersion: 1 } }, JSON.stringify(rEnd));
        assert.equal(
          (await ledger.bodyStarts(url, "quote")).length,
          quoteStartsBefore,
          "a refused send or start ran a body",
        );

        // outcome_everywhere: every run read through wait, state, the end event and a fresh app.
        const childEnd = { kind: "COMPLETED", value: { label: "F-child", codeVersion: 2 } };

        const ends: [invariants.AnyWorkflowRunRef, unknown][] = [
          [pRun, pEnd],
          [v2Run, v2End],
          [qRun, qEnd],
          [fRun, fEnd],
          [rRun, rEnd],
          [childRef, childEnd],
        ];

        for (const [run, end] of ends) {
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        }

        await helpers.checkFreshAppReads(everything.definitions, url, ends);

        // signals_once and lineage.
        for (const run of [pRun, v2Run, qRun, rRun, childRef, fRun]) {
          await invariants.checkSignalsOnce(app, run, [["DELIVERED", invariants.SignalResolution.CONSUMED]]);
        }

        for (const run of [pRun, v2Run, qRun, rRun, fRun]) {
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
        }

        await invariants.checkOrigin(app, childRef, { kind: "SENT_BY_RUN", runId: fRun.id, step: childNumber });

        // effects_once and bodies_bounded: the steps of each run ran once, whatever the version moves did.
        const everyone = new Set(["P", "V2", "Q", "F-child", "R"]);
        const audited = new Set(["P", "V2", "F-child"]);

        await invariants.checkEffectsOnce(url, {
          quote: everyone,
          finalize: everyone,
          audit: audited,
        });
        const starts: helpersH.ExpectedBodyStart[] = [];

        for (const label of everyone) {
          starts.push({ body: "quote", key: label, count: 1 });
          starts.push({ body: "finalize", key: label, count: 1 });
        }

        for (const label of audited) {
          starts.push({ body: "audit", key: label, count: 1 });
        }

        await helpersH.checkBodyStarts(url, starts);

        // history_matches_effects: one completed attempt for each body start.
        const attempts: helpersH.ExpectedAttemptRun[] = [];
        const quoteDef = helpersH.must(everything.tasks.get("quote"), "missing quote task");
        const finalizeDef = helpersH.must(everything.tasks.get("finalize"), "missing finalize task");
        const auditDef = helpersH.must(everything.tasks.get("audit"), "missing audit task");

        for (const [label, run] of [
          ["P", pRun],
          ["V2", v2Run],
          ["Q", qRun],
          ["R", rRun],
          ["F-child", childRef],
        ] as const) {
          const quoteRun = await helpersH.taskRunRefs(app, run, quoteDef, [1]);
          const finalizeRun = await helpersH.taskRunRefs(app, run, finalizeDef, [3]);

          attempts.push({ body: "quote", key: label, run: helpersH.must(quoteRun[0], `missing quote run of ${label}`) });
          attempts.push({ body: "finalize", key: label, run: helpersH.must(finalizeRun[0], `missing finalize run of ${label}`) });

          if (audited.has(label)) {
            const auditRun = await helpersH.taskRunRefs(app, run, auditDef, [4]);

            attempts.push({ body: "audit", key: label, run: helpersH.must(auditRun[0], `missing audit run of ${label}`) });
          }
        }

        await helpersH.checkAttemptsMatchLedger(app, url, attempts);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 360_000);
});

async function waitForChildStep(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<H.StepFacts> {
  return await helpersH.waitUntil(
    async () => (await invariants.steps(app, run)).find((step) => step.kind === "CHILD"),
    { bound: H.Duration.seconds(60), what: "the child step of the family" },
  );
}
