// Scenario CMP-07: an org-chart walk that reaches the tree depth limit and unwinds typed, a walk within the limit that
// completes, and a chain of end hooks that stops at the same limit.
// TypeScript finding: the walk at the depth limit returns the NOT_COMPLETED outcome of its child step from the durable
// body; the TypeScript client encodes that as RAISED (HorsiesFailedOutcome), so the engine quarantines the run with
// WORKFLOW_CODE_RAISED instead of ending FAILED with FAILED_OUTCOME_RETURNED. Its parent then waits for a child that
// cannot end. The same product finding has the smallest reproduction test_ts_bug_returned_failed_outcome.test.ts. The
// scenario test stays faithful (test.failing) until the client fixes it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import {
  LAST_LEVEL,
  SHALLOW_START_LEVEL,
  TREE_DEPTH_LIMIT,
  program,
} from "./programs/org_chart.ts";

const MODE = "shared_async" as const;
const END_BOUND = H.Duration.seconds(120);

describe("CMP-07 a recursive family unwinds typed at the depth limit and an end hook chain stops there", () => {
  test.failing("cmp_07_a_recursive_family_unwinds_typed_at_the_depth_limit_and_an_end_hook_chain_stops_there", async () => {
    await harness.withScenario("cmp07_org_chart", async ({ url, workers }) => {
      const prog = program(MODE);
      const worker = workers.start(`org_chart:${MODE}`, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const deep = await helpersH.startWorkflow(app, prog.walk, { label: "deep", level: 0 });

        await waitEnded(app, deep);

        // The walk from level 0: the run at depth 32 (level 32) cannot start the child of level 33. Follow the child of
        // step 2 of each run down the tree.
        const walkRuns: H.DurableRunRef<{ readonly label: string; readonly level: number }, { readonly level: number; readonly deepest: number }, never>[] = [deep];

        for (let level = 0; level < TREE_DEPTH_LIMIT; level += 1) {
          const parent = helpersH.must(walkRuns[walkRuns.length - 1], `missing walk run at level ${String(level)}`);
          const child = await invariants.stepRunId(app, parent, 2, prog.walk);

          assert.ok(child !== undefined, `level ${String(level)} made no child`);

          if (child === undefined) {
            throw new Error(`level ${String(level)} made no child`);
          }

          assert.equal(child.kind, "WORKFLOW_RUN_ID", `level ${String(level)} child is not a workflow run`);
          walkRuns.push(prog.walk.ref(child as H.WorkflowRunId));
        }

        const lastWalk = helpersH.must(walkRuns[walkRuns.length - 1], "missing depth-limit run");

        assert.equal(walkRuns.length, TREE_DEPTH_LIMIT + 1);
        assert.equal(await invariants.stepRunId(app, lastWalk, 2, prog.walk), undefined, "the run at the depth limit made a child");

        const refused = await app.step(lastWalk, 2, prog.walk);

        assert.equal(refused.kind, "FOUND", JSON.stringify(refused));

        if (refused.kind !== "FOUND") {
          throw new Error(JSON.stringify(refused));
        }

        const refusedOutcome = refused.value.outcome as {
          readonly kind?: string;
          readonly reason?: { readonly kind?: string; readonly code?: string };
        } | undefined;

        assert.ok(refusedOutcome !== undefined, "refused step has no outcome");
        assert.equal(refusedOutcome.kind, "NOT_COMPLETED", JSON.stringify(refusedOutcome));
        assert.equal(refusedOutcome.reason?.kind, "SYSTEM_FAILURE", JSON.stringify(refusedOutcome));
        assert.equal(refusedOutcome.reason?.code, "CHILD_DEPTH_LIMIT_REACHED", JSON.stringify(refusedOutcome));

        // Every run of the tree ended FAILED: the run at the limit, with the cause of its step; every level above, with the
        // failed outcome that it returned (FAILED_OUTCOME_RETURNED), and the root says the same.
        for (const [level, run] of walkRuns.entries()) {
          const waited = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));
          const reason = (waited as { readonly reason?: { readonly kind?: string; readonly code?: string; readonly detail?: string } }).reason;

          assert.equal(waited.kind, "NOT_COMPLETED", `${String(level)}: ${JSON.stringify(waited)}`);
          assert.equal(reason?.kind, "SYSTEM_FAILURE", `${String(level)}: ${JSON.stringify(waited)}`);
          assert.equal(reason?.code, "FAILED_OUTCOME_RETURNED", `${String(level)}: ${JSON.stringify(waited)}`);
          await invariants.checkWorkflowEnd(app, run, "FAILED", waited);

          if (level === TREE_DEPTH_LIMIT) {
            assert.ok(reason?.detail?.includes("CHILD_DEPTH_LIMIT_REACHED") === true, JSON.stringify(reason));
          }

          if (level > 0) {
            const parent = helpersH.must(walkRuns[level - 1], `missing parent of level ${String(level)}`);

            await invariants.checkOrigin(app, run, { kind: "SENT_BY_RUN", run: parent.id, step: 2 });
          }

          if (level > 0 && level < TREE_DEPTH_LIMIT) {
            assert.ok(reason?.detail?.includes("FAILED_OUTCOME_RETURNED") === true, JSON.stringify(reason));
          }
        }

        // A walk that starts at level 30 stays within the limit (ten levels below it) and completes at level 40.
        const shallow = await helpersH.startWorkflow(app, prog.walk, { label: "shallow", level: SHALLOW_START_LEVEL });
        const shallowEnd = await waitEnded(app, shallow);

        assert.deepEqual(
          shallowEnd,
          { kind: "COMPLETED", value: { level: SHALLOW_START_LEVEL, deepest: LAST_LEVEL } },
          JSON.stringify(shallowEnd),
        );
        await invariants.checkWorkflowEnd(app, shallow, "COMPLETED", shallowEnd);

        // The chain of end hooks: chain_<k> runs at depth k, its hook chain_<k + 1> at depth k + 1. The run at depth 32
        // ends, and its hook (depth 33) is not started.
        const firstChain = helpersH.must(prog.chains[0], "missing chain_0 definition");
        const chainStart = await helpersH.startWorkflow(app, firstChain, { level: 0 });
        const chainRuns: H.DurableRunRef<unknown, { readonly level: number }, never>[] = [chainStart];

        for (let level = 1; level <= TREE_DEPTH_LIMIT; level += 1) {
          const parent = helpersH.must(chainRuns[level - 1], `missing chain run at level ${String(level - 1)}`);
          const hooked = await waitHookRuns(app, parent, {
            count: 1,
            what: `the hook run of chain_${String(level - 1)}`,
          });
          const hookId = helpersH.must(hooked[0], `missing hook run of chain_${String(level - 1)}`);

          assert.equal(hookId.kind, "WORKFLOW_RUN_ID", `hook of chain_${String(level - 1)} is not a workflow run`);
          const definition = helpersH.must(prog.chains[level], `missing chain_${String(level)} definition`);

          chainRuns.push(definition.ref(hookId as H.WorkflowRunId));
        }

        await helpersH.waitUntil(() => noOpenWorkflowRun(app), { bound: END_BOUND, what: "no open workflow run" });

        const lastChain = helpersH.must(chainRuns[chainRuns.length - 1], "missing last chain run");
        const lastHooks = await app.endHooks(lastChain);

        assert.equal(lastHooks.kind, "FOUND", JSON.stringify(lastHooks));

        if (lastHooks.kind === "FOUND") {
          assert.deepEqual(lastHooks.value.runs, [], "the run at the depth limit started a hook run");
        }

        const notStarted = invariants.eventsOf(await invariants.history(app, lastChain), "END_HOOK_NOT_STARTED_EVENT");

        assert.equal(notStarted.length, 1, JSON.stringify(notStarted));
        const notStartedEvent = helpersH.must(notStarted[0], "missing end hook not started event");

        assert.ok(invariants.isSameId(notStartedEvent.run, lastChain.id), JSON.stringify(notStartedEvent));
        assert.equal(notStartedEvent.step, undefined, JSON.stringify(notStartedEvent));
        assert.equal(notStartedEvent.code, "DEPTH_LIMIT_REACHED", JSON.stringify(notStartedEvent));

        for (const [level, run] of chainRuns.entries()) {
          const end = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

          assert.deepEqual(end, { kind: "COMPLETED", value: { level } }, `${String(level)}: ${JSON.stringify(end)}`);
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);

          if (level < TREE_DEPTH_LIMIT) {
            assert.deepEqual(invariants.eventsOf(await invariants.history(app, run), "END_HOOK_NOT_STARTED_EVENT"), [], String(level));
          }

          if (level > 0) {
            const parent = helpersH.must(chainRuns[level - 1], `missing chain parent at level ${String(level - 1)}`);

            await invariants.checkOrigin(app, run, { kind: "END_HOOK_OF", run: parent.id });
          }
        }

        await invariants.checkOrigin(app, chainStart, { kind: "SENT_BY_CALLER" });

        // effects_once and bodies_bounded: every walk level and every chain level stamped once.
        const visits = new Set<string>();

        for (let number = 0; number <= TREE_DEPTH_LIMIT; number += 1) {
          visits.add(`deep:${String(number)}`);
        }

        for (let number = SHALLOW_START_LEVEL; number <= LAST_LEVEL; number += 1) {
          visits.add(`shallow:${String(number)}`);
        }

        const stamps = new Set(Array.from({ length: TREE_DEPTH_LIMIT + 1 }, (_, number) => String(number)));

        await invariants.checkEffectsOnce(url, { visit: visits, stamp: stamps });
        const starts: helpersH.ExpectedBodyStart[] = [];

        for (const key of visits) {
          starts.push({ body: "visit", key, count: 1 });
        }

        for (const key of stamps) {
          starts.push({ body: "stamp", key, count: 1 });
        }

        await helpersH.checkBodyStarts(url, starts);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 360_000);
});

async function waitEnded(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<invariants.WaitLike> {
  return await helpersH.waitForEnd(app, run, { bound: END_BOUND });
}

async function waitHookRuns(
  app: H.Horsies,
  run: H.DurableRunRef<unknown, { readonly level: number }, never>,
  options: { readonly count: number; readonly what: string },
): Promise<readonly (H.TaskRunId | H.WorkflowRunId)[]> {
  return await helpersH.waitUntil(
    async () => {
      const found = await app.endHooks(run);

      if (found.kind !== "FOUND") {
        return undefined;
      }

      return found.value.runs.length === options.count ? found.value.runs : undefined;
    },
    { bound: END_BOUND, what: options.what },
  );
}

async function noOpenWorkflowRun(app: H.Horsies): Promise<true | undefined> {
  for (const code of ["ACTIVE", "ENDING"] as const) {
    const found = await app.ops.listRuns(H.RunFilter.workflowRuns({ state: code }), {
      pageSize: invariants.PAGE_SIZE,
    });

    assert.equal(found.kind, "FOUND", JSON.stringify(found));

    if (found.kind !== "FOUND") {
      throw new Error(JSON.stringify(found));
    }

    if (found.value.items.length > 0) {
      return undefined;
    }
  }

  return true;
}
