// Scenario FLT-09: the attempt of a killed worker ends within the death span and a few beat intervals.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as mix from "./mix.ts";
import { BOUND_STAGE, program } from "./programs/recovery_bound.ts";

const LABEL = "T";
const MACHINE_SLACK_MS = 3000;
const END_AFTER_KILL_BOUND_MS = helpersI.DEATH_WATCH_BOUND_MS + MACHINE_SLACK_MS;

async function beatOf(app: H.Perennial, worker: H.WorkerId): Promise<H.Instant> {
  const health = await app.ops.health();

  // guarantee: B23
  // guarantee: L17
  assert.equal(health.kind, "FOUND", JSON.stringify(health));

  if (health.kind !== "FOUND") {
    throw new Error(JSON.stringify(health));
  }

  for (const facts of harness.liveWorkerFacts(health.value)) {
    if (invariants.isSameId(facts.id, worker)) {
      return facts.lastBeatAt;
    }
  }

  // guarantee: L2
  assert.fail(`worker ${worker.toText()} is not in the health read`);
}

describe("FLT-09 recovery bound", () => {
  test("flt_09_the_attempt_of_a_killed_worker_ends_within_the_death_span_and_a_few_beats", { timeout: 180_000 }, async () => {
    await harness.withScenario("flt09", async ({ url, workers }) => {
      const prog = program();
      const locator = "recovery_bound:isolated";
      const first = workers.start(locator, { name: "w1" });
      const second = workers.start(locator, { name: "w2" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const firstId = await helpersH.liveWorkerId(app, first.pid);
        const secondId = await helpersH.liveWorkerId(app, second.pid);

        const ids = new Map<number, H.WorkerId>([
          [first.pid, firstId],
          [second.pid, secondId],
        ]);

        const run = await mix.sendTask(app, prog.hold, { label: LABEL });

        await mix.waitBodyStarts(url, BOUND_STAGE, LABEL, 1);
        const before = await invariants.attempts(app, run);

        assert.equal(before.length, 1, JSON.stringify(before));
        const open = helpersH.must(before[0], "missing attempt");

        assert.equal(open.kind, "OPEN", JSON.stringify(before));
        const ownerId = open.worker;

        const owner = [first, second].find((worker) => {
          const id = ids.get(worker.pid);

          return id !== undefined && invariants.isSameId(id, ownerId);
        });

        assert.ok(owner !== undefined, `no worker process owns ${ownerId.toText()}`);
        const survivor = owner === first ? second : first;

        if (owner === undefined) {
          throw new Error(`no worker process owns ${ownerId.toText()}`);
        }

        // The kill: the last beat that the owner made before it is read just before; the time of the kill is taken
        // before the signal, so the measured time is not shorter than the real one.
        const lastBeat = await beatOf(app, ownerId);
        const killedAt = new Date();

        await owner.killTree();

        const end = await helpersH.waitForEnd(app, run, {
          bound: H.Duration.milliseconds(END_AFTER_KILL_BOUND_MS + helpersI.STEP_BOUND_MS),
        });

        assert.ok(helpersI.isLostWithWorker(end), JSON.stringify(end));
        const facts = await invariants.attempts(app, run);

        assert.equal(facts.length, 1, JSON.stringify(facts));
        const ended = helpersH.must(facts[0], "missing ended attempt");

        assert.equal(ended.kind, "ENDED", JSON.stringify(facts));
        const endedAt = ended.end.endedAt;
        const afterLastBeat = endedAt.toDate().getTime() - lastBeat.toDate().getTime();
        const afterKill = endedAt.toDate().getTime() - killedAt.getTime();

        console.log(
          `FLT-09: ended ${String(afterLastBeat)} ms after the last beat, ${String(afterKill)} ms after the kill`,
        );
        // No earlier than the death span and the settle span after the last beat; within both, a few beat intervals and the
        // slack.
        assert.ok(
          afterLastBeat >= helpersI.RECOVERY_SPAN_OF_PROFILE_MS,
          `the attempt ended ${String(afterLastBeat)} ms after the last beat, before the death and settle spans ${String(helpersI.RECOVERY_SPAN_OF_PROFILE_MS)} ms`,
        );
        assert.ok(
          afterKill <= END_AFTER_KILL_BOUND_MS,
          `the attempt ended ${String(afterKill)} ms after the kill, above the bound ${String(END_AFTER_KILL_BOUND_MS)} ms`,
        );

        // crash_traceable: the end names the killed worker and the recovery.
        assert.equal(ended.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(ended));

        if (ended.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
          assert.equal(ended.end.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(ended));
          assert.equal(ended.end.endedBy, "RECOVERY", JSON.stringify(ended));
        }

        assert.ok(invariants.isSameId(ended.worker, ownerId), JSON.stringify(ended));
        assert.ok(survivor.alive());
        await invariants.checkEffectsOnce(url, {});
        await helpersH.checkBodyStarts(url, [{ body: BOUND_STAGE, key: LABEL, count: 1 }]);
        await invariants.checkNoStuckRun(app);
        await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
      });
    });
  });
});
