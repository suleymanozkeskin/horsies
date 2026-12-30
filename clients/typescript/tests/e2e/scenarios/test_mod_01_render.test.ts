// Scenario MOD-01: a page body kills its own child process, inside a durable function and beside the nodes of a graph.
// The scenario runs on isolated and shared_async; shared_thread is listed, not ported: it needs SHARED_THREAD workflow
// wake-ups, which the TypeScript client refuses.

import assert from "node:assert/strict";
import { mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { describe, test } from "node:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES, type Mode } from "./programs/common.ts";
import {
  HELPER_FOLDER_VARIABLE,
  HELPER_LIFETIME_MS,
  KILL_GATE,
  KILLING_PAGE,
  NODES_PER_SHEET,
  PAGES_PER_JOB,
  RELEASE_GATE,
  nodeKey,
  pageKey,
  program,
  type NodeDone,
  type Program,
  type RenderIn,
  type Rendered,
  type SheetIn,
} from "./programs/render_jobs.ts";

const JOB = "job-7";

/** The job (and the sheet) of the scenario; the key of a body is derived from it. */
const SIGKILL_NUMBER = 9;

function expectedRendered(): Rendered {
  return { job: JOB, pages: Array.from({ length: PAGES_PER_JOB }, (_, index) => index + 1) };
}

function expectedSheet(): NodeDone {
  return { job: JOB, node: NODES_PER_SHEET };
}

function keyLabel(body: string, key: string): string {
  return `${body}\u0000${key}`;
}

function allKeys(): [string, string][] {
  const pages: [string, string][] = [];

  for (let page = 1; page <= PAGES_PER_JOB; page += 1) {
    pages.push(["page", pageKey(JOB, page)]);
  }

  const nodes: [string, string][] = [];

  for (let node = 1; node <= NODES_PER_SHEET; node += 1) {
    nodes.push(["node", nodeKey(JOB, node)]);
  }

  return [...pages, ...nodes];
}

function lostWithTheChild(mode: Mode): ReadonlySet<string> {
  if (mode === "isolated") {
    return new Set([keyLabel("page", pageKey(JOB, KILLING_PAGE))]);
  }

  return new Set(allKeys().map(([body, key]) => keyLabel(body, key)));
}

interface BodyRun {
  readonly body: string;
  readonly key: string;
  readonly run: invariants.AnyTaskRunRef;
}

/**
 * The most from the kill of a child to the end of its attempts. The worker sees the exit at once, then reads the channel
 * of the dead child to its end for at most 5 s (`DRAIN_DEADLINE` of core/worker/src/worker/executor/supervisor/channel.rs); the
 * helper holds that channel open. 3 s more cover the write of the end on a loaded host.
 */
const DEAD_CHILD_END_BOUND_MS = 8_000;

async function bodyRuns(
  app: H.Perennial,
  prog: Program,
  job: H.DurableRunRef<RenderIn, Rendered, never>,
  sheet: H.GraphRunRef<SheetIn, NodeDone>,
): Promise<Map<string, BodyRun>> {
  const runs = new Map<string, BodyRun>();

  for (let page = 1; page <= PAGES_PER_JOB; page += 1) {
    const key = pageKey(JOB, page);
    const run = await mix.taskStepRun(app, job, page, prog.renderPage);

    runs.set(keyLabel("page", key), { body: "page", key, run });
  }

  for (let node = 1; node <= NODES_PER_SHEET; node += 1) {
    const made = await harness.waitUntil(
      async () => await invariants.stepRunId(app, sheet, `node_${String(node)}`, prog.renderNode),
      { bound: harness.STEP_BOUND, what: `node_${String(node)} of the sheet` },
    );

    const key = nodeKey(JOB, node);
    const run = prog.renderNode.ref(made as H.TaskRunId);

    runs.set(keyLabel("node", key), { body: "node", key, run });
  }

  return runs;
}

function checkFirstAttemptEnd(
  mode: Mode,
  key: string,
  attempt: H.AttemptEnded,
  worker: H.WorkerId,
): void {
  // guarantee: R14
  assert.ok(invariants.isSameId(attempt.worker, worker), `${key}: ended on ${attempt.worker.toText()}, the worker is ${worker.toText()}`);
  // guarantee: R10
  assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${key}: ${JSON.stringify(attempt)}`);

  if (attempt.end.kind !== "ATTEMPT_ENDED_BY_ENGINE") {
    throw new Error(`${key}: ${JSON.stringify(attempt)}`);
  }

  const code = mode === "isolated"
    ? "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
    : "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS";

  // guarantee: X1
  assert.equal(attempt.end.code, code, `${key}: ended ${attempt.end.code}, expected ${code}`);
  // guarantee: X2
  assert.equal(attempt.exitKind, "OS_SIGNAL", `${key}: exit kind ${String(attempt.exitKind)}`);
  // guarantee: R15
  assert.equal(attempt.exitValue, SIGKILL_NUMBER, `${key}: exit value ${String(attempt.exitValue)}`);
}

describe("MOD-01 render jobs", () => {
  for (const mode of MODES) {
    test(`mod_01_a_page_that_kills_its_child_process_costs_its_neighbours_only_on_a_shared_seat [${mode}]`, { timeout: 180_000 }, async () => {
      await harness.withScenario(`mod01_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const helpersFolder = path.join(workers.logFolder, "helpers");

        mkdirSync(helpersFolder);

        const worker = workers.start(`render_jobs:${mode}`, {
          name: "w1",
          env: { [HELPER_FOLDER_VARIABLE]: helpersFolder },
        });

        await harness.openApp(prog.definitions, url, async (app) => {
          const workerId = await helpersH.liveWorkerId(app, worker.pid);
          const job = await helpersH.startWorkflow(app, prog.renderJob, { job: JOB });
          const sheet = await helpersH.startWorkflow(app, prog.renderSheet, { job: JOB });
          const keys = allKeys();

          for (const [body, key] of keys) {
            await mix.waitBodyStarts(url, body, key, 1);
          }

          const runs = await bodyRuns(app, prog, job, sheet);
          const firstPids = new Map<string, number>();

          for (const [body, key] of keys) {
            const starts = await helpersJ.startsOf(url, body, key);

            firstPids.set(keyLabel(body, key), helpersH.must(starts[0], `${body} ${key}: no first start`).pid);
          }

          if (mode === "isolated") {
            assert.equal(
              new Set(firstPids.values()).size,
              firstPids.size,
              `isolated bodies share a process: ${JSON.stringify([...firstPids])}`,
            );
          } else {
            assert.equal(
              new Set(firstPids.values()).size,
              1,
              `shared bodies did not share one child: ${JSON.stringify([...firstPids])}`,
            );
          }

          await ledger.openGate(url, KILL_GATE);
          const lost = lostWithTheChild(mode);
          // With no watch of the exit, the death shows only when the helper ends: this wait is longer than its life.
          const firstEnds: [string, H.AttemptEnded][] = [];

          for (const label of lost) {
            const run = helpersH.must(runs.get(label), `${label}: missing run`).run;

            const ended = await harness.waitUntil(
              async () => {
                const [first] = await invariants.attempts(app, run);

                return first?.kind === "ENDED" ? first : undefined;
              },
              { bound: H.Duration.seconds(HELPER_LIFETIME_MS / 1_000 + 60), what: `the end of the first attempt of ${label}` },
            );

            firstEnds.push([label, ended]);
          }

          const markers = helpersJ.helperPids(helpersFolder);
          const markerName = String(helpersH.must(markers[0], "no helper marker"));
          const marker = readFileSync(path.join(helpersFolder, markerName), "utf8").split("\n");
          const killedAt = Number(helpersH.must(marker[1], "the marker holds no kill time"));

          for (const [label, ended] of firstEnds) {
            // The helper holds the channel of the dead child open, so only the exit of the child can end the attempt
            // before the helper ends.
            // guarantee: R14
            assert.ok(
              ended.end.endedAt.toDate().getTime() - killedAt < DEAD_CHILD_END_BOUND_MS,
              `exit of the child seen at once: ${label}: killed at ${String(killedAt)}, ${JSON.stringify(ended)}`,
            );
          }

          for (const [body, key] of keys) {
            await mix.waitBodyStarts(url, body, key, lost.has(keyLabel(body, key)) ? 2 : 1);
          }

          const helper = helpersJ.helperPids(helpersFolder);

          assert.equal(helper.length, 1, `one helper process was forked: ${JSON.stringify(helper)}`);
          const helperPid = helpersH.must(helper[0], "missing helper pid");
          // The helper lives for HELPER_LIFETIME and holds the descriptors of the dead child: the retry started within
          // DEATH_BOUND, so the death was found by the child's exit, not by the end of its pipes. The worker then ends
          // the whole session of the dead child, the helper with it.
          await helpersJ.waitProcessGone(helperPid, {
            what: "the helper process after the death of its child",
          });

          const retryPids = new Map<string, number>();

          for (const [body, key] of keys) {
            if (!lost.has(keyLabel(body, key))) {
              continue;
            }

            const starts = await helpersJ.startsOf(url, body, key);
            const lastStart = helpersH.must(starts[starts.length - 1], `${body} ${key}: no retry start`);

            retryPids.set(keyLabel(body, key), lastStart.pid);
          }

          assert.equal(
            new Set(retryPids.values()).size,
            retryPids.size,
            `retries share a process: ${JSON.stringify([...retryPids])}`,
          );

          for (const pid of retryPids.values()) {
            assert.ok(![...firstPids.values()].includes(pid), "a retry ran in the child that died");
          }

          await helpersJ.waitChildModes(app, worker.pid, new Set(retryPids.values()), "ISOLATED", {
            what: `${mode}: the retries run on isolated seats`,
          });

          await ledger.openGate(url, RELEASE_GATE);
          const rendered = await app.wait(job, { maxWait: helpersJ.DEATH_BOUND });
          const drawn = await app.wait(sheet, { maxWait: helpersJ.DEATH_BOUND });

          assert.deepEqual(rendered, { kind: "COMPLETED", value: expectedRendered() }, JSON.stringify(rendered));
          assert.deepEqual(drawn, { kind: "COMPLETED", value: expectedSheet() }, JSON.stringify(drawn));

          // outcome_everywhere
          await invariants.checkWorkflowEnd(app, job, "COMPLETED", rendered);
          await invariants.checkWorkflowEnd(app, sheet, "COMPLETED", drawn);
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [job, rendered],
            [sheet, drawn],
          ]);

          // effects_once, bodies_bounded
          const pageKeys = new Set(
            Array.from({ length: PAGES_PER_JOB }, (_, index) => pageKey(JOB, index + 1)),
          );

          const nodeKeys = new Set(
            Array.from({ length: NODES_PER_SHEET }, (_, index) => nodeKey(JOB, index + 1)),
          );

          await invariants.checkEffectsOnce(url, { page: pageKeys, node: nodeKeys });
          await invariants.checkBodyStarts(
            url,
            Object.fromEntries(
              keys.map(([body, key]) => [
                invariants.pairKey(body, key),
                lost.has(keyLabel(body, key)) ? 2 : 1,
              ]),
            ),
          );
          await invariants.checkTokensGrow(url, "page");
          await invariants.checkTokensGrow(url, "node");

          // history_matches_effects, crash_traceable
          await helpersH.checkAttemptsMatchLedger(
            app,
            url,
            keys.map(([body, key]) => ({
              body,
              key,
              run: helpersH.must(runs.get(keyLabel(body, key)), `${body} ${key}: missing run`).run,
            })),
          );

          for (const [body, key] of keys) {
            const run = helpersH.must(runs.get(keyLabel(body, key)), `${body} ${key}: missing run`);
            const attempts = await helpersJ.attemptsOfRun(app, run.run);

            if (lost.has(keyLabel(body, key))) {
              assert.equal(attempts.length, 2, `${key}: ${JSON.stringify(attempts)}`);
              const first = helpersH.must(attempts[0], `${key}: missing first attempt`);

              checkFirstAttemptEnd(mode, key, first, workerId);
            } else {
              assert.equal(attempts.length, 1, `${key}: a body that no death touched has ${JSON.stringify(attempts)}`);
            }

            const last = helpersH.must(attempts[attempts.length - 1], `${key}: no last attempt`);

            assert.equal(last.end.kind, "ATTEMPT_COMPLETED", `${key}: ${JSON.stringify(last)}`);
          }

          for (const run of [job, sheet]) {
            const codes = mix.lostWakeUpCodes(await invariants.history(app, run));

            if (mode === "isolated") {
              assert.deepEqual(codes, [], `${run.id.toText()}: an isolated wake-up was lost: ${JSON.stringify(codes)}`);
            } else {
              assert.ok(
                codes.every((code) => code === "LOST_WITH_SHARED_CHILD_PROCESS"),
                `${run.id.toText()}: ${JSON.stringify(codes)}`,
              );
            }
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    });
  }
});
