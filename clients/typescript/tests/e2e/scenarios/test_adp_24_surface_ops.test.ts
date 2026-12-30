// Scenario ADP-24: the feature surface on live workers. Keyed batches and reruns, caller change and published
// waits, durable-context calls and the commands of a task body's no-wait app.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";
import type * as perennialSets from "../../../perennial/src/sets.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { ofKind } from "./helpers_o.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as faultOnSignal from "./programs/fault_on_signal.ts";
import {
  PUB,
  Go,
  program,
  pubGate,
  type AdminInput,
  type AdminOut,
  type CommandIn,
  type CommandReport,
  type FlowInput,
  type FlowOut,
  type OriginOut,
  type Versioned,
} from "./programs/surface_ops.ts";

const BOUND = H.Duration.seconds(90);
/** How long a live step, wait or run end may take on a loaded machine. */

const APPEARS = H.Duration.milliseconds(250);

/** The short maxWait of a wait that must answer that no change came yet. */
const LOCATOR = "surface_ops:shared_async";

interface ReasonRead {
  readonly kind: string;
  readonly code?: string;
}

function reasonOf(waited: invariants.WaitLike): ReasonRead {
  const reason: unknown = waited.reason;

  assert.ok(typeof reason === "object" && reason !== null && "kind" in reason && typeof reason.kind === "string", JSON.stringify(waited));

  const kind = reason.kind;
  const code = "code" in reason && typeof reason.code === "string" ? reason.code : undefined;

  return { kind, ...(code === undefined ? {} : { code }) };
}

async function waitDone(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef,
): Promise<invariants.WaitLike> {
  return await helpers.waitForEnd(app, run, { bound: BOUND });
}

function completedFlow(waited: invariants.WaitLike): FlowOut {
  assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));

  return waited.value as FlowOut;
}

function completedAdmin(waited: invariants.WaitLike): AdminOut {
  assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));

  return waited.value as AdminOut;
}

function completedReport(waited: invariants.WaitLike): CommandReport {
  assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));

  return waited.value as CommandReport;
}

function completedOrigin(waited: invariants.WaitLike): OriginOut {
  assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));

  return waited.value as OriginOut;
}

function completedVersioned(waited: invariants.WaitLike): Versioned {
  assert.equal(waited.kind, "COMPLETED", JSON.stringify(waited));

  return waited.value as Versioned;
}

describe("ADP-24 the feature surface", () => {
  test(
    "adp_24_batches_keyed_reruns_feed_position_and_registered_workflow",
    async () => {
      await harness.withScenario("adp24_surface_batches", async ({ url, workers }) => {
        const prog = program();
        const worker = workers.start(LOCATOR, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);

          const keyedItems = [
            { input: { label: "batch-a" }, key: H.Once.forever("surface-batch-key-a") },
            { input: { label: "batch-b" }, key: H.Once.forever("surface-batch-key-b") },
          ];

          const batch = await harness.whenRangeOpen(() => app.sendBatchKeyed(prog.surfaceEcho, keyedItems));

          // guarantee: S1
          assert.equal(batch.kind, "KEYED_BATCH_SENT", JSON.stringify(batch));

          if (batch.kind !== "KEYED_BATCH_SENT") {
            throw new Error(JSON.stringify(batch));
          }

          // guarantee: S4
          assert.ok(
            batch.answers.length === 2 && batch.answers.every((a) => a.kind === "SENT"),
            JSON.stringify(batch),
          );
          const batchRuns = batch.answers.map((answer) => answer.run);

          assert.notEqual(batchRuns[0]?.id.toText(), batchRuns[1]?.id.toText());
          const replay = await app.sendBatchKeyed(prog.surfaceEcho, keyedItems);

          assert.equal(replay.kind, "KEYED_BATCH_SENT", JSON.stringify(replay));

          if (replay.kind !== "KEYED_BATCH_SENT") {
            throw new Error(JSON.stringify(replay));
          }

          // guarantee: S4
          assert.ok(replay.answers.every((a) => a.kind === "ALREADY_SENT"), JSON.stringify(replay));
          assert.deepEqual(
            replay.answers.map((answer) => answer.run.id.toText()),
            batchRuns.map((run) => run.id.toText()),
            JSON.stringify(replay),
          );
          const listed = await app.ops.listRuns(H.RunFilter.openTaskRuns(), { pageSize: 100 });

          assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

          if (listed.kind !== "FOUND") {
            throw new Error(JSON.stringify(listed));
          }

          assert.ok(
            invariants.sameIdSet(
              listed.value.items.map((row) => row.runId),
              batchRuns.map((run) => run.id),
            ),
            JSON.stringify(listed.value.items),
          );
          await ledger.openGate(url, "surface_echo:batch-a");
          await ledger.openGate(url, "surface_echo:batch-b");

          for (const [position, expected] of ["batch-a", "batch-b"].entries()) {
            const run = batchRuns[position];

            assert.ok(run !== undefined);
            assert.deepEqual(await waitDone(app, run), { kind: "COMPLETED", value: { label: expected } });
          }

          const starts = await harness.whenRangeOpen(() =>
            app.startBatch(prog.surfaceQuick, [{ input: { label: "start-d1" } }, { input: { label: "start-d2" } }])
          );

          assert.equal(starts.kind, "BATCH_STARTED", JSON.stringify(starts));

          if (starts.kind !== "BATCH_STARTED") {
            throw new Error(JSON.stringify(starts));
          }

          assert.ok(
            starts.answers.length === 2 && starts.answers.every((a) => a.kind === "STARTED"),
            JSON.stringify(starts),
          );

          const startsGraph = await harness.whenRangeOpen(() =>

            app.startBatch(prog.surfaceGraph, [{ input: { label: "start-g1" } }])
          );

          assert.equal(startsGraph.kind, "BATCH_STARTED", JSON.stringify(startsGraph));

          if (startsGraph.kind !== "BATCH_STARTED") {
            throw new Error(JSON.stringify(startsGraph));
          }

          assert.equal(startsGraph.answers.length, 1, JSON.stringify(startsGraph));
          const quickFirst = starts.answers[0]?.run;
          const quickSecond = starts.answers[1]?.run;
          const graphFirst = startsGraph.answers[0]?.run;

          assert.ok(quickFirst !== undefined && quickSecond !== undefined && graphFirst !== undefined);
          assert.deepEqual(await waitDone(app, quickFirst), { kind: "COMPLETED", value: { label: "start-d1" } });
          assert.deepEqual(await waitDone(app, quickSecond), { kind: "COMPLETED", value: { label: "start-d2" } });
          const graphEnd = await waitDone(app, graphFirst);

          assert.equal(graphEnd.kind, "COMPLETED", JSON.stringify(graphEnd));
          assert.equal(completedOrigin(graphEnd).label, "start-g1", JSON.stringify(graphEnd));

          const keyedStarts = [
            { input: { label: "start-k1" }, key: H.Once.forever("surface-start-key-1") },
            { input: { label: "start-k2" }, key: H.Once.forever("surface-start-key-2") },
          ];

          const startKeyed = await harness.whenRangeOpen(() => app.startBatchKeyed(prog.surfaceQuick, keyedStarts));

          assert.equal(startKeyed.kind, "KEYED_BATCH_STARTED", JSON.stringify(startKeyed));

          if (startKeyed.kind !== "KEYED_BATCH_STARTED") {
            throw new Error(JSON.stringify(startKeyed));
          }

          assert.ok(
            startKeyed.answers.length === 2 && startKeyed.answers.every((a) => a.kind === "STARTED"),
            JSON.stringify(startKeyed),
          );
          const keyedRuns = startKeyed.answers.map((answer) => answer.run);
          const startReplay = await app.startBatchKeyed(prog.surfaceQuick, keyedStarts);

          assert.equal(startReplay.kind, "KEYED_BATCH_STARTED", JSON.stringify(startReplay));

          if (startReplay.kind !== "KEYED_BATCH_STARTED") {
            throw new Error(JSON.stringify(startReplay));
          }

          assert.ok(startReplay.answers.every((a) => a.kind === "ALREADY_STARTED"), JSON.stringify(startReplay));
          assert.deepEqual(
            startReplay.answers.map((answer) => answer.run.id.toText()),
            keyedRuns.map((run) => run.id.toText()),
            JSON.stringify(startReplay),
          );
          const keyedFirst = keyedRuns[0];
          const keyedSecond = keyedRuns[1];

          assert.ok(keyedFirst !== undefined && keyedSecond !== undefined);
          assert.deepEqual(await waitDone(app, keyedFirst), { kind: "COMPLETED", value: { label: "start-k1" } });
          assert.deepEqual(await waitDone(app, keyedSecond), { kind: "COMPLETED", value: { label: "start-k2" } });

          const sent = await harness.whenRangeOpen(() => app.send(prog.surfaceDecline, { label: "decline" }));

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind !== "SENT") {
            throw new Error(JSON.stringify(sent));
          }

          const declineEnd = await waitDone(app, sent.run);

          assert.deepEqual(declineEnd, { kind: "SURFACE_DECLINED", label: "decline" });
          const rerunKey = H.Once.forever("surface-rerun-key");
          const rerun = await app.rerunKeyed(sent.run, { reason: "surface: rerun", key: rerunKey });

          // guarantee: E11
          assert.equal(rerun.kind, "RERUN", JSON.stringify(rerun));

          if (rerun.kind !== "RERUN") {
            throw new Error(JSON.stringify(rerun));
          }

          assert.notEqual(rerun.run.id.toText(), sent.run.id.toText(), JSON.stringify(rerun));
          const again = await app.rerunKeyed(sent.run, { reason: "surface: rerun", key: rerunKey });

          assert.equal(again.kind, "ALREADY_RERUN", JSON.stringify(again));

          if (again.kind !== "ALREADY_RERUN") {
            throw new Error(JSON.stringify(again));
          }

          assert.ok(again.run.id.toText() === rerun.run.id.toText(), JSON.stringify(again));

          const other = await app.rerunKeyed(sent.run, {

            reason: "surface: rerun again",
            key: H.Once.forever("surface-rerun-key-2"),
          });

          assert.equal(other.kind, "RERUN", JSON.stringify(other));

          if (other.kind !== "RERUN") {
            throw new Error(JSON.stringify(other));
          }

          assert.ok(
            other.run.id.toText() !== rerun.run.id.toText(),
            JSON.stringify(other),
          );
          const rerunState = await app.state(rerun.run);

          assert.equal(rerunState.kind, "FOUND", JSON.stringify(rerunState));

          if (rerunState.kind !== "FOUND") {
            throw new Error(JSON.stringify(rerunState));
          }

          // guarantee: E11
          assert.ok(
            rerunState.value.origin.kind === "RERUN_OF"
              && invariants.isSameId(rerunState.value.origin.source, sent.run.id),
            JSON.stringify(rerunState.value.origin),
          );
          assert.deepEqual(await waitDone(app, rerun.run), { kind: "SURFACE_DECLINED", label: "decline" });
          assert.deepEqual(await waitDone(app, other.run), { kind: "SURFACE_DECLINED", label: "decline" });

          const before = await app.feed.currentPosition();

          assert.equal(before.kind, "FOUND", JSON.stringify(before));

          if (before.kind !== "FOUND") {
            throw new Error(JSON.stringify(before));
          }

          const parsedBefore = H.FeedPosition.parse(before.value.toText());

          assert.equal(parsedBefore.kind, "OK", JSON.stringify(parsedBefore));

          if (parsedBefore.kind !== "OK") {
            throw new Error(JSON.stringify(parsedBefore));
          }

          assert.equal(parsedBefore.value.toText(), before.value.toText());
          const afterSend = await harness.whenRangeOpen(() => app.send(prog.surfaceEcho, { label: "feed-marker" }));

          assert.equal(afterSend.kind, "SENT", JSON.stringify(afterSend));

          if (afterSend.kind !== "SENT") {
            throw new Error(JSON.stringify(afterSend));
          }

          assert.deepEqual(await waitDone(app, afterSend.run), { kind: "COMPLETED", value: { label: "feed-marker" } });

          const after = await harness.waitUntil(

            async () => {
              const position = await app.feed.currentPosition();

              if (position.kind === "FOUND" && position.value.toText() !== before.value.toText()) {
                return position.value;
              }

              return undefined;
            },
            { bound: H.Duration.seconds(15), what: "the feed position moves after new events" },
          );

          assert.notEqual(after.toText(), before.value.toText());
          const quick = await app.ops.registeredWorkflow("surface_quick");

          assert.equal(quick.kind, "FOUND", JSON.stringify(quick));

          if (quick.kind !== "FOUND") {
            throw new Error(JSON.stringify(quick));
          }

          assert.equal(quick.value.name, "surface_quick");
          assert.deepEqual(quick.value.versions.map((version) => version.version), [1], JSON.stringify(quick.value));
          const versioned = await app.ops.registeredWorkflow("surface_versioned");

          assert.equal(versioned.kind, "FOUND", JSON.stringify(versioned));

          if (versioned.kind !== "FOUND") {
            throw new Error(JSON.stringify(versioned));
          }

          assert.deepEqual(
            versioned.value.versions.map((version) => version.version).sort((a, b) => a - b),
            [1, 2],
            JSON.stringify(versioned.value),
          );
          const versionedTwo = await app.ops.registeredWorkflow("surface_versioned", { version: 2 });

          assert.equal(versionedTwo.kind, "FOUND", JSON.stringify(versionedTwo));

          if (versionedTwo.kind !== "FOUND") {
            throw new Error(JSON.stringify(versionedTwo));
          }

          assert.deepEqual(
            versionedTwo.value.versions.map((version) => version.version),
            [2],
            JSON.stringify(versionedTwo.value),
          );
        });
      });
    },
    120_000,
  );

  test(
    "adp_24_a_key_conflict_in_a_keyed_batch_answers_batch_item_key_conflict",
    async () => {
      await harness.withScenario("adp24_surface_key_conflict", async ({ url, workers }) => {
        const prog = program();
        const worker = workers.start(LOCATOR, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const key = H.Once.forever("surface-conflict-key");

          const first = await harness.whenRangeOpen(() =>

            app.sendBatchKeyed(prog.surfaceEcho, [{ input: { label: "first" }, key }])
          );

          assert.equal(first.kind, "KEYED_BATCH_SENT", JSON.stringify(first));

          if (first.kind !== "KEYED_BATCH_SENT") {
            throw new Error(JSON.stringify(first));
          }

          const conflict = await app.sendBatchKeyed(prog.surfaceEcho, [{ input: { label: "second" }, key }]);

          // guarantee: S1
          assert.equal(conflict.kind, "NOT_SENT", JSON.stringify(conflict));

          if (conflict.kind !== "NOT_SENT") {
            throw new Error(JSON.stringify(conflict));
          }

          assert.equal(conflict.reason.kind, "BATCH_ITEM_KEY_CONFLICT", JSON.stringify(conflict.reason));

          if (conflict.reason.kind !== "BATCH_ITEM_KEY_CONFLICT") {
            throw new Error(JSON.stringify(conflict.reason));
          }

          assert.equal(conflict.reason.item, 0, JSON.stringify(conflict.reason));
          // guarantee: S5
          assert.ok(
            conflict.reason.existing.toText() === first.answers[0]?.run.id.toText(),
            JSON.stringify(conflict.reason),
          );

          const startKey = H.Once.forever("surface-conflict-start-key");

          const firstStart = await harness.whenRangeOpen(() =>

            app.startBatchKeyed(prog.surfaceQuick, [{ input: { label: "first" }, key: startKey }])
          );

          assert.equal(firstStart.kind, "KEYED_BATCH_STARTED", JSON.stringify(firstStart));

          if (firstStart.kind !== "KEYED_BATCH_STARTED") {
            throw new Error(JSON.stringify(firstStart));
          }

          const startConflict = await app.startBatchKeyed(prog.surfaceQuick, [
            { input: { label: "second" }, key: startKey },
          ]);

          // guarantee: S1
          assert.equal(startConflict.kind, "NOT_STARTED", JSON.stringify(startConflict));

          if (startConflict.kind !== "NOT_STARTED") {
            throw new Error(JSON.stringify(startConflict));
          }

          assert.equal(startConflict.reason.kind, "BATCH_ITEM_KEY_CONFLICT", JSON.stringify(startConflict.reason));

          if (startConflict.reason.kind !== "BATCH_ITEM_KEY_CONFLICT") {
            throw new Error(JSON.stringify(startConflict.reason));
          }

          assert.equal(startConflict.reason.item, 0, JSON.stringify(startConflict.reason));
          // guarantee: S5
          assert.ok(
            startConflict.reason.existing.toText() === firstStart.answers[0]?.run.id.toText(),
            JSON.stringify(startConflict.reason),
          );
        });
      });
    },
    120_000,
  );

  test(
    "adp_24_caller_change_and_published_waits",
    async () => {
      await harness.withScenario("adp24_surface_waits", async ({ url, workers }) => {
        const prog = program();
        const worker = workers.start(LOCATOR, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);

          const publisher = await harness.whenRangeOpen(() =>
            app.start(prog.surfacePublisher, { label: "watch" })
          );

          assert.equal(publisher.kind, "STARTED", JSON.stringify(publisher));

          if (publisher.kind !== "STARTED") {
            throw new Error(JSON.stringify(publisher));
          }

          const watched = publisher.run;
          const first = await app.waitChange(watched, { maxWait: BOUND });

          assert.equal(first.kind, "SEEN", JSON.stringify(first));

          if (first.kind !== "SEEN") {
            throw new Error(JSON.stringify(first));
          }

          assert.equal(first.value.state.kind, "OPEN", JSON.stringify(first.value));
          let token = first.token;
          const quiet = await app.waitChange(watched, { after: token, maxWait: APPEARS });

          assert.equal(quiet.kind, "NO_CHANGE_YET", JSON.stringify(quiet));
          const paused = await app.pause(watched, { reason: "surface: pause the watch" });

          assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
          const seenPaused = await app.waitChange(watched, { after: token, maxWait: BOUND });

          // guarantee: P8-5
          assert.equal(seenPaused.kind, "SEEN", JSON.stringify(seenPaused));

          if (seenPaused.kind !== "SEEN") {
            throw new Error(JSON.stringify(seenPaused));
          }

          assert.equal(seenPaused.value.state.kind, "PAUSED", JSON.stringify(seenPaused.value));
          token = seenPaused.token;
          const resumed = await app.resume(watched, { reason: "surface: resume the watch" });

          assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
          const seenOpen = await app.waitChange(watched, { after: token, maxWait: BOUND });

          assert.equal(seenOpen.kind, "SEEN", JSON.stringify(seenOpen));

          if (seenOpen.kind !== "SEEN") {
            throw new Error(JSON.stringify(seenOpen));
          }

          assert.equal(seenOpen.value.state.kind, "OPEN", JSON.stringify(seenOpen.value));
          token = seenOpen.token;

          const quarantined = await harness.whenRangeOpen(() =>
            app.start(prog.surfaceQuarantine, { label: "bad" })
          );

          assert.equal(quarantined.kind, "STARTED", JSON.stringify(quarantined));

          if (quarantined.kind !== "STARTED") {
            throw new Error(JSON.stringify(quarantined));
          }

          const bad = quarantined.run;

          let change: H.Seen<H.WorkflowRunFacts> | H.NoChangeYet | H.NotRead<perennialSets.TokenChangeWaitReason> =

            await app.waitChange(bad, { maxWait: BOUND });

          for (let attempt = 0; attempt < 3; attempt += 1) {
            assert.equal(change.kind, "SEEN", JSON.stringify(change));

            if (change.kind !== "SEEN") {
              throw new Error(JSON.stringify(change));
            }

            if (change.value.state.kind === "QUARANTINED") {
              break;
            }

            change = await app.waitChange(bad, { after: change.token, maxWait: BOUND });
          }

          // guarantee: R47p
          assert.ok(
            change.kind === "SEEN" && change.value.state.kind === "QUARANTINED",
            JSON.stringify(change),
          );
          const waiting = await app.wait(bad, { maxWait: H.Duration.milliseconds(300) });

          // guarantee: R47p
          assert.equal(waiting.kind, "STILL_OPEN", JSON.stringify(waiting));
          const crossed = await app.waitChange(bad, { after: token, maxWait: BOUND });

          assert.ok(
            crossed.kind === "NOT_READ" && crossed.reason.kind === "TOKEN_OF_ANOTHER_RUN",
            JSON.stringify(crossed),
          );

          const publishedOne = await app.waitPublished(watched, PUB, { maxWait: BOUND });

          // guarantee: R17p
          assert.ok(
            publishedOne.kind === "SEEN" && publishedOne.value === "one",
            JSON.stringify(publishedOne),
          );
          const tokenPub = publishedOne.kind === "SEEN" ? publishedOne.token : token;
          const noneYet = await app.waitPublished(watched, PUB, { after: tokenPub, maxWait: APPEARS });

          assert.equal(noneYet.kind, "NO_NEW_VALUE_YET", JSON.stringify(noneYet));
          const signal = await app.signal(watched, Go, { note: "publish two" }, { matchKey: "watch" });

          assert.equal(signal.kind, "SIGNALED", JSON.stringify(signal));
          const publishedTwo = await app.waitPublished(watched, PUB, { after: tokenPub, maxWait: BOUND });

          // guarantee: R17p
          assert.ok(
            publishedTwo.kind === "SEEN" && publishedTwo.value === "two",
            JSON.stringify(publishedTwo),
          );
          assert.deepEqual(await waitDone(app, watched), { kind: "COMPLETED", value: { label: "watch" } });

          const watchedEnded = await app.waitPublished(watched, PUB, {
            after: publishedTwo.kind === "SEEN" ? publishedTwo.token : tokenPub,
            maxWait: BOUND,
          });

          assert.ok(
            watchedEnded.kind === "NO_MORE_VALUES" && watchedEnded.end === "COMPLETED",
            JSON.stringify(watchedEnded),
          );

          const sent = await harness.whenRangeOpen(() => app.send(prog.surfacePubTask, { label: "pub-task" }));

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind !== "SENT") {
            throw new Error(JSON.stringify(sent));
          }

          const taskRun = sent.run;
          const taskNone = await app.waitPublished(taskRun, PUB, { maxWait: APPEARS });

          assert.equal(taskNone.kind, "NO_NEW_VALUE_YET", JSON.stringify(taskNone));
          await ledger.openGate(url, pubGate("pub-task"));
          const taskSeen = await app.waitPublished(taskRun, PUB, { maxWait: BOUND });

          // guarantee: R17p
          assert.ok(
            taskSeen.kind === "SEEN" && taskSeen.value === "pub-task",
            JSON.stringify(taskSeen),
          );

          const taskAfter = await app.waitPublished(taskRun, PUB, {

            after: taskSeen.kind === "SEEN" ? taskSeen.token : token,
            maxWait: BOUND,
          });

          // The body ends after its publish, and the end answers the wait.
          assert.ok(taskAfter.kind === "NO_MORE_VALUES" && taskAfter.end === "COMPLETED", JSON.stringify(taskAfter));

          const crossPublished = await app.waitPublished(taskRun, PUB, {

            after: publishedTwo.kind === "SEEN" ? publishedTwo.token : tokenPub,
            maxWait: BOUND,
          });

          assert.equal(crossPublished.kind, "NOT_READ", JSON.stringify(crossPublished));

          if (crossPublished.kind !== "NOT_READ") {
            throw new Error(JSON.stringify(crossPublished));
          }

          assert.equal(crossPublished.reason.kind, "TOKEN_OF_ANOTHER_RUN", JSON.stringify(crossPublished));
          assert.deepEqual(await waitDone(app, taskRun), { kind: "COMPLETED", value: { label: "pub-task" } });

          const cancelBad = await app.cancel(bad, {
            runningSteps: "LET_RUNNING_STEPS_FINISH",
            reason: "surface: end",
          });

          assert.equal(cancelBad.kind, "APPLIED", JSON.stringify(cancelBad));
        });
      });
    },
    120_000,
  );

  test(
    "adp_24_durable_context_calls_and_task_body_commands",
    async () => {
      await harness.withScenario("adp24_surface_commands", async ({ url, workers }) => {
        const prog = program();
        const worker = workers.start(LOCATOR, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);

          const graphStart = await harness.whenRangeOpen(() =>

            app.start(prog.surfaceGraph, { label: "graph-origin" })
          );

          assert.equal(graphStart.kind, "STARTED", JSON.stringify(graphStart));

          if (graphStart.kind !== "STARTED") {
            throw new Error(JSON.stringify(graphStart));
          }

          const graphEnd = completedOrigin(await waitDone(app, graphStart.run));

          // guarantee: T08p
          assert.equal(graphEnd.origin, "SentByCaller()", JSON.stringify(graphEnd));
          // guarantee: T08p
          assert.equal(graphEnd.root_origin, "SentByCaller()", JSON.stringify(graphEnd));

          const flowGraph = await harness.whenRangeOpen(() => app.start(prog.surfaceGraph, { label: "flow:graph" }));

          assert.equal(flowGraph.kind, "STARTED", JSON.stringify(flowGraph));

          if (flowGraph.kind !== "STARTED") {
            throw new Error(JSON.stringify(flowGraph));
          }

          const graphTargetEnd = completedOrigin(await waitDone(app, flowGraph.run));

          assert.equal(graphTargetEnd.label, "flow:graph");

          const failTarget = await harness.whenRangeOpen(() =>

            app.start(prog.surfaceVersioned1, { label: "flow:fail" })
          );

          assert.equal(failTarget.kind, "STARTED", JSON.stringify(failTarget));

          if (failTarget.kind !== "STARTED") {
            throw new Error(JSON.stringify(failTarget));
          }

          const failRef = failTarget.run;

          await helpersH.waitSuspendedIn(app, failRef, "WAIT_FOR_FIRST", {
            what: "the fail target waiting for Go",
          });

          const flowInput: FlowInput = {

            label: "flow",
            fail_run_id: failRef.id.toText(),
            graph_run_id: flowGraph.run.id.toText(),
          };

          const flowStart = await harness.whenRangeOpen(() => app.start(prog.surfaceFlow, flowInput));

          assert.equal(flowStart.kind, "STARTED", JSON.stringify(flowStart));

          if (flowStart.kind !== "STARTED") {
            throw new Error(JSON.stringify(flowStart));
          }

          const flow = completedFlow(await waitDone(app, flowStart.run));

          // guarantee: T08p
          assert.equal(flow.origin, "SentByCaller()", JSON.stringify(flow));
          // guarantee: T08p
          assert.equal(flow.root_origin, "SentByCaller()", JSON.stringify(flow));
          // guarantee: S4
          assert.ok(
            flow.first_send === `Sent:${flow.first_run_id}` && flow.second_send === `Sent:${flow.second_run_id}`,
            JSON.stringify(flow),
          );
          // guarantee: S4
          assert.equal(flow.first_run_id, flow.second_run_id, JSON.stringify(flow));
          // guarantee: S5
          assert.equal(flow.conflict_send, `KeyConflict:${flow.conflict_run_id}`, JSON.stringify(flow));
          // guarantee: S5
          assert.equal(flow.conflict_run_id, flow.first_run_id, JSON.stringify(flow));
          assert.ok(flow.task_state.startsWith("surface_echo:"), JSON.stringify(flow));
          assert.equal(flow.task_end, "Completed:flow:a", JSON.stringify(flow));
          assert.equal(flow.graph_end, "Completed:flow:graph", JSON.stringify(flow));
          // guarantee: C15
          assert.equal(flow.cancel_result, "Applied", JSON.stringify(flow));
          // guarantee: C15
          assert.equal(flow.cancelled_end, "Cancelled:CANCELLED_BY_RUN", JSON.stringify(flow));
          // guarantee: X01p
          assert.equal(flow.fail_result, "Applied", JSON.stringify(flow));
          assert.equal(flow.fail_run_id, failRef.id.toText(), JSON.stringify(flow));
          const failedEnd = await waitDone(app, failRef);

          // guarantee: R42p
          assert.equal(failedEnd.kind, "NOT_COMPLETED", JSON.stringify(failedEnd));
          // guarantee: R42p
          assert.equal(reasonOf(failedEnd).kind, "BUILT_IN_FAILURE", JSON.stringify(failedEnd));
          // guarantee: R42p
          assert.equal(reasonOf(failedEnd).code, "FAILED_BY_RUN", JSON.stringify(failedEnd));

          const adminQuarantineStart = await harness.whenRangeOpen(() =>
            app.start(prog.surfaceQuarantine, { label: "admin:q" })
          );

          assert.equal(adminQuarantineStart.kind, "STARTED", JSON.stringify(adminQuarantineStart));

          if (adminQuarantineStart.kind !== "STARTED") {
            throw new Error(JSON.stringify(adminQuarantineStart));
          }

          const adminQuarantineRun = adminQuarantineStart.run;

          const adminQuarantine = await harness.waitUntil(

            async () => {
              const state = await app.state(adminQuarantineRun);

              if (state.kind === "FOUND" && state.value.state.kind === "QUARANTINED") {
                return state.value.state.quarantine;
              }

              return undefined;
            },
            { bound: BOUND, what: "the admin quarantine target quarantined" },
          );

          const adminMoveStart = await harness.whenRangeOpen(() =>

            app.start(prog.surfaceVersioned1, { label: "admin:move" })
          );

          assert.equal(adminMoveStart.kind, "STARTED", JSON.stringify(adminMoveStart));

          if (adminMoveStart.kind !== "STARTED") {
            throw new Error(JSON.stringify(adminMoveStart));
          }

          const adminMoveRef = adminMoveStart.run;

          await helpersH.waitSuspendedIn(app, adminMoveRef, "WAIT_FOR_FIRST", {
            what: "the move target waiting for Go",
          });

          const adminInput: AdminInput = {

            label: "admin",
            quarantine_run_id: adminQuarantineRun.id.toText(),
            quarantine_id: adminQuarantine.id.toText(),
            move_run_id: adminMoveRef.id.toText(),
          };

          const adminStart = await harness.whenRangeOpen(() => app.start(prog.surfaceAdminFlow, adminInput));

          assert.equal(adminStart.kind, "STARTED", JSON.stringify(adminStart));

          if (adminStart.kind !== "STARTED") {
            throw new Error(JSON.stringify(adminStart));
          }

          const admin = completedAdmin(await waitDone(app, adminStart.run));

          // guarantee: R41p
          assert.equal(admin.unblock_result, "Applied", JSON.stringify(admin));
          assert.ok(
            admin.cancel_after_unblock === "Applied" || admin.cancel_after_unblock === "AlreadyInTargetState",
            JSON.stringify(admin),
          );
          const adminChildRef = prog.surfaceQuarantine.ref(adminQuarantineRun.id);
          const adminChildEnd = await waitDone(app, adminChildRef);

          assert.equal(adminChildEnd.kind, "NOT_COMPLETED", JSON.stringify(adminChildEnd));
          assert.equal(reasonOf(adminChildEnd).kind, "CANCELLED", JSON.stringify(adminChildEnd));
          // guarantee: P8-10
          assert.equal(admin.move_result, "VersionMoveRecorded", JSON.stringify(admin));
          assert.equal(admin.move_run_id, adminMoveRef.id.toText(), JSON.stringify(admin));
          const adminSignal = await app.signal(adminMoveRef, Go, { note: "moved" }, { matchKey: "admin:move" });

          assert.equal(adminSignal.kind, "SIGNALED", JSON.stringify(adminSignal));
          const adminMoved = completedVersioned(await waitDone(app, adminMoveRef));

          // guarantee: P8-10
          assert.deepEqual(adminMoved, { label: "admin:move", version: 2 });

          const quarantineStart = await harness.whenRangeOpen(() =>
            app.start(prog.surfaceQuarantine, { label: "command-quarantine" })
          );

          assert.equal(quarantineStart.kind, "STARTED", JSON.stringify(quarantineStart));

          if (quarantineStart.kind !== "STARTED") {
            throw new Error(JSON.stringify(quarantineStart));
          }

          const quarantineRun = quarantineStart.run;

          const quarantine = await harness.waitUntil(

            async () => {
              const state = await app.state(quarantineRun);

              if (state.kind === "FOUND" && state.value.state.kind === "QUARANTINED") {
                return state.value.state.quarantine;
              }

              return undefined;
            },
            { bound: BOUND, what: "the command target quarantined" },
          );

          const commandIn: CommandIn = {

            quarantine_run_id: quarantineRun.id.toText(),
            quarantine_id: quarantine.id.toText(),
          };

          const commandSent = await harness.whenRangeOpen(() => app.send(prog.surfaceCommands, commandIn));

          assert.equal(commandSent.kind, "SENT", JSON.stringify(commandSent));

          if (commandSent.kind !== "SENT") {
            throw new Error(JSON.stringify(commandSent));
          }

          const report = completedReport(await waitDone(app, commandSent.run));

          // guarantee: C16
          assert.ok(report.cancel_task === "Applied" && report.cancel_workflow === "Applied", JSON.stringify(report));
          // guarantee: G7
          assert.ok(report.pause === "Applied" && report.resume === "Applied", JSON.stringify(report));
          // guarantee: R41p
          assert.equal(report.unblock, "Applied", JSON.stringify(report));
          // guarantee: X01p
          assert.equal(report.fail, "Applied", JSON.stringify(report));
          assert.equal(report.request_end, "EndRequestRecorded", JSON.stringify(report));
          // guarantee: P8-10
          assert.equal(report.move_to_version, "VersionMoveRecorded", JSON.stringify(report));
          const movedParsed = H.WorkflowRunId.parse(report.moved_run_id);

          assert.equal(movedParsed.kind, "OK", JSON.stringify(movedParsed));

          if (movedParsed.kind !== "OK") {
            throw new Error(JSON.stringify(movedParsed));
          }

          const movedRef = prog.surfaceVersioned1.ref(movedParsed.value);
          const movedLabel = `${commandIn.quarantine_run_id}:move`;

          await helpersH.waitSuspendedIn(app, movedRef, "WAIT_FOR_FIRST", {
            what: "the moved run waiting for Go",
          });
          const movedSignal = await app.signal(movedRef, Go, { note: "moved" }, { matchKey: movedLabel });

          assert.equal(movedSignal.kind, "SIGNALED", JSON.stringify(movedSignal));
          const movedEnd = completedVersioned(await waitDone(app, movedRef));

          // guarantee: P8-10
          assert.deepEqual(movedEnd, { label: movedLabel, version: 2 });

          // The task body unblocked this run and its body faults again: the fail goes in only when the run reads
          // a second quarantine.
          await harness.waitUntil(
            async () => {
              const state = await app.state(quarantineRun);

              return state.kind === "FOUND"
                && state.value.state.kind === "QUARANTINED"
                && state.value.state.quarantine.id.toText() !== quarantine.id.toText()
                ? true
                : undefined;
            },
            { bound: BOUND, what: "the unblocked command target quarantined again" },
          );

          const failedQuarantined = await app.fail(quarantineRun, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "surface: fail quarantined",
          });

          // guarantee: R42p
          assert.equal(failedQuarantined.kind, "APPLIED", JSON.stringify(failedQuarantined));
          await waitDone(app, quarantineRun);
          await invariants.checkWorkflowNotCompleted(
            app,
            quarantineRun,
            "FAILED",
            "BUILT_IN_FAILURE",
            "FAILED_BY_OPERATOR",
          );
        });
      });
    },
    120_000,
  );
});

const REPOLL_SLICE_MS = 1_000;
/** The time between two reads of a `waitChange` that hears no notice (`DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE` of
 * core/store/src/broker/workflow_waits.rs). It reads the run when it begins, and then at each notice or slice. */

const WAIT_BEGINS_MS = 100;
/** Engine tuning: the pause between the call of `waitChange` and the signal, so that the wait has read the run at its
 * begin. A shorter pause makes more rounds in which that read finds the quarantine: such a round shows nothing and passes.
 * It never makes a round of a product with the notice fail. */

const NOTICE_ROOM_MS = REPOLL_SLICE_MS / 2;
/** The least time that the notice of a quarantine has before the next read of a wait that hears nothing. A round whose
 * quarantine came later (a loaded machine) does not show which of the two ended the wait. Measured with the Python client,
 * three test processes at once on 16 cores at a load of 40, five rounds: the quarantine came 136 to 149 ms after the call
 * (100 ms of it is `WAIT_BEGINS_MS`), and the wait returned 8 to 14 ms after the quarantine. */

const QUARANTINE_ROUNDS = 5;
/** Engine tuning: one round that shows the return is enough; more rounds make a run with none of them less likely. */

/** The database times of one round: before the call of `waitChange`, of the quarantine, and after its return. */
interface QuarantineRound {
  readonly calledAt: H.Instant;
  readonly quarantinedAt: H.Instant;
  readonly returnedAt: H.Instant;
}

/** Wait for the next change of an open run, then let its code fail: the wait returns the quarantined state. */
async function quarantineRound(app: H.Perennial, prog: faultOnSignal.Program, label: string): Promise<QuarantineRound> {
  const databaseTime = async (): Promise<H.Instant> => ofKind(await app.ops.databaseTime(), "FOUND", "the database time").value;
  const run = await helpersH.startWorkflow(app, prog.faultOnSignal, { label });

  await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: `${label} waits for its signal` });
  const seen = ofKind(await app.waitChange(run, { maxWait: BOUND }), "SEEN", label);

  assert.equal(seen.value.state.kind, "OPEN", JSON.stringify(seen));
  const calledAt = await databaseTime();
  let returned = false;

  const waiting = app.waitChange(run, { after: seen.token, maxWait: BOUND }).finally(() => {
    returned = true;
  });

  await harness.sleepMs(WAIT_BEGINS_MS);
  assert.equal(returned, false, `${label}: waitChange returned before any change`);
  H.ignore(ofKind(await app.signal(run, faultOnSignal.Fail, { note: "fail" }), "SIGNALED", label));
  const change = await waiting;
  const returnedAt = await databaseTime();

  // guarantee: R47p
  assert.ok(change.kind === "SEEN" && change.value.state.kind === "QUARANTINED", JSON.stringify(change));
  const quarantined = (await invariants.history(app, run)).find((entry) => entry.event.kind === "WORKFLOW_RUN_QUARANTINED_EVENT");

  assert.equal((await app.wait(run, { maxWait: APPEARS })).kind, "STILL_OPEN");
  H.ignore(ofKind(await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason: "surface: end" }), "APPLIED", label));

  return { calledAt, quarantinedAt: helpersH.must(quarantined, `${label}: no quarantine event`).at, returnedAt };
}

// A caller waits for the next change of a run that has not failed yet; the run is then quarantined by a fault in its code.
// The wait returns the quarantined state at the notice of the change, before a wait that heard nothing would read the run
// again, and `wait` on the same run goes on.
test("adp_24_wait_change_returns_at_once_when_the_run_is_quarantined", async () => {
  await harness.withScenario("surface_change_at_once", async ({ url, workers }) => {
    const prog = faultOnSignal.program();
    const worker = workers.start("fault_on_signal:shared_async", { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const rounds: QuarantineRound[] = [];

      for (let number = 0; number < QUARANTINE_ROUNDS; number += 1) {
        rounds.push(await quarantineRound(app, prog, `round-${String(number)}`));
      }

      const shown = rounds.filter((done) => done.quarantinedAt.toDate().getTime() - done.calledAt.toDate().getTime() < NOTICE_ROOM_MS);

      assert.ok(
        shown.length > 0,
        `no round quarantined its run within ${String(NOTICE_ROOM_MS)} ms of the call of waitChange: ${JSON.stringify(rounds)}`,
      );
      // guarantee: R47p
      assert.ok(
        shown.every((done) => done.returnedAt.toDate().getTime() - done.calledAt.toDate().getTime() < REPOLL_SLICE_MS),
        `wait_change returned at the next read of a wait that hears no notice: ${JSON.stringify(shown)}`,
      );
    });
  });
}, 180_000);
