// Scenario VER-04: report graphs across deploys. A built graph does not change when a build with another builder
// deploys; a run that is not built yet waits while only a build without the report is up, and builds when a build with
// the report is back.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import {
  Approve,
  BAD_INPUT_BUILD,
  BUILD_VARIABLE,
  FOUR_SECTIONS_BUILD,
  NO_REPORT_BUILD,
  THREE_SECTIONS_BUILD,
  program,
} from "./programs/monthly_report.ts";

const MODES = ["isolated", "shared_async"] as const;
const END_BOUND = H.Duration.seconds(60);
const M1 = "2026-11";
const M2 = "2026-12";
const M3 = "2027-01";

async function nodesOf(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<(string | undefined)[]> {
  return (await invariants.steps(app, run)).map((step) => step.node);
}

async function builtNodes(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<(string | undefined)[] | undefined> {
  const nodes = await nodesOf(app, run);

  return nodes.length > 0 ? nodes : undefined;
}

describe("VER-04 a built graph keeps its nodes across a deploy and an unbuilt one waits for a build with the report", () => {
  for (const mode of MODES) {
    test(`ver_04_a_built_graph_keeps_its_nodes_across_a_deploy_and_an_unbuilt_one_waits_for_a_build_with_the_report [${mode}]`, async () => {
      await harness.withScenario("ver04_reports", async ({ url, workers: manager }) => {
        const builds = new Map<number, ReturnType<typeof program>>();

        for (const build of [THREE_SECTIONS_BUILD, FOUR_SECTIONS_BUILD, NO_REPORT_BUILD]) {
          builds.set(build, program(mode, build));
        }

        const report = helpersH.must(builds.get(THREE_SECTIONS_BUILD), "missing three-section build");
        const four = helpersH.must(builds.get(FOUR_SECTIONS_BUILD), "missing four-section build");
        const noReport = helpersH.must(builds.get(NO_REPORT_BUILD), "missing no-report build");
        const reportGraph = helpersH.must(report.monthlyReport, "three-section build has no report graph");
        const locator = `monthly_report:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(report.definitions, url, async (app) => {
          await harness.openApp(noReport.definitions, url, async (appNoReport) => {
            const w1 = worker("build1", THREE_SECTIONS_BUILD);
            const build1Id = await helpersH.liveWorkerId(app, w1.pid);
            const m1 = await helpersH.startWorkflow(app, reportGraph, { month: M1 });

            const firstNodes = await helpersH.waitUntil(
              async () => await builtNodes(app, m1),
              { bound: helpersH.STEP_BOUND, what: "M1 built by build 1" },
            );

            // guarantee: G16p
            assert.deepEqual(
              firstNodes,
              ["approval", "section_1", "section_2", "section_3", "assemble"],
              JSON.stringify(firstNodes),
            );

            // build 2 builds four sections from the same input. M1 was built by build 1: it keeps its three sections, and
            // it completes on build 2. A run started on build 2 is built with four sections (the control).
            await w1.terminate();
            const w2 = worker("build2", FOUR_SECTIONS_BUILD);
            const build2Id = await helpersH.liveWorkerId(app, w2.pid);
            const fourGraph = helpersH.must(four.monthlyReport, "four-section build has no report graph");
            const m3 = await helpersH.startWorkflow(app, fourGraph, { month: M3 });

            const m3Nodes = await helpersH.waitUntil(
              async () => await builtNodes(app, m3),
              { bound: helpersH.STEP_BOUND, what: "M3 built by build 2" },
            );

            // guarantee: G24
            assert.deepEqual(
              m3Nodes,
              ["approval", "section_1", "section_2", "section_3", "section_4", "assemble"],
              JSON.stringify(m3Nodes),
            );
            // guarantee: C22p
            assert.deepEqual(await nodesOf(app, m1), firstNodes);

            for (const [month, run] of [[M1, m1], [M3, m3]] as const) {
              const sent = await app.signal(run, Approve, { by: "controller" }, { matchKey: month });

              assert.equal(sent.kind, "SIGNALED", `${month}: ${JSON.stringify(sent)}`);
            }

            const m1End = await helpersH.waitForEnd(app, m1, { bound: END_BOUND });
            const m3End = await helpersH.waitForEnd(app, m3, { bound: END_BOUND });

            assert.deepEqual(m1End, { kind: "COMPLETED", value: { month: M1, sections: 3 } }, JSON.stringify(m1End));
            assert.deepEqual(m3End, { kind: "COMPLETED", value: { month: M3, sections: 4 } }, JSON.stringify(m3End));
            assert.deepEqual(await nodesOf(app, m1), firstNodes);

            // A run that nobody has built yet, and only a build without the report: the run waits unbuilt, and the build
            // that is up proves that it serves by running a task that was sent after the run.
            await w2.terminate();
            const m2 = await helpersH.startWorkflow(app, reportGraph, { month: M2 });
            const sentPing = await appNoReport.send(noReport.ping, { label: "alive" });

            assert.equal(sentPing.kind, "SENT", JSON.stringify(sentPing));

            if (sentPing.kind !== "SENT") {
              throw new Error(`ping was not sent: ${JSON.stringify(sentPing)}`);
            }

            const w3 = worker("build3", NO_REPORT_BUILD);

            await helpersH.liveWorkerId(app, w3.pid);
            const pong = await helpersH.waitForEnd(appNoReport, sentPing.run, { bound: END_BOUND });

            assert.deepEqual(pong, { kind: "COMPLETED", value: { label: "alive" } }, JSON.stringify(pong));
            assert.deepEqual(await nodesOf(app, m2), [], "a worker that has no report built it");

            const m2State = await app.state(m2);

            assert.equal(m2State.kind, "FOUND", JSON.stringify(m2State));

            if (m2State.kind === "FOUND") {
              assert.equal(m2State.value.state.kind, "OPEN", JSON.stringify(m2State.value.state));
            }

            const m2Kinds = (await invariants.history(app, m2)).map((entry) => entry.event.kind);

            assert.deepEqual(m2Kinds, ["WORKFLOW_RUN_STARTED_EVENT"], JSON.stringify(m2Kinds));

            // The live check of the build without the report names the run that waits to be built.
            const checked = await appNoReport.ops.checkLive();

            assert.equal(checked.kind, "LIVE_CHECK_REPORT", JSON.stringify(checked));

            if (checked.kind !== "LIVE_CHECK_REPORT") {
              throw new Error(`live check found no problem: ${JSON.stringify(checked)}`);
            }

            const unbuilt = [...checked.problems, ...checked.findings]
              .filter((problem) => problem.subject.text !== "server")
              .map((problem) => [problem.code, problem.severity, problem.subject.text, problem.detail] as const);

            const workflowVersion = "workflow ver04_monthly_report version 1";

            assert.ok(
              unbuilt.some((problem) =>
                problem[0] === "GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS" &&
                problem[1] === "PROBLEM" &&
                problem[2] === workflowVersion &&
                problem[3] === "1 runs wait to be built; this build has no builder"
              ),
              JSON.stringify(unbuilt),
            );
            assert.ok(
              unbuilt.some((problem) =>
                problem[0] === "VERSION_WITH_OPEN_RUNS_REMOVED" &&
                problem[1] === "PROBLEM" &&
                problem[2] === workflowVersion &&
                problem[3] === "1 open runs; this build does not declare the version"
              ),
              JSON.stringify(unbuilt),
            );

            // The build with the report is back: the run is built (three sections) and completes.
            await w3.terminate();
            const w4 = worker("build1-again", THREE_SECTIONS_BUILD);
            const build1AgainId = await helpersH.liveWorkerId(app, w4.pid);

            const m2Nodes = await helpersH.waitUntil(
              async () => await builtNodes(app, m2),
              { bound: helpersH.STEP_BOUND, what: "M2 built by build 1 again" },
            );

            assert.deepEqual(m2Nodes, firstNodes, JSON.stringify(m2Nodes));
            const sentM2 = await app.signal(m2, Approve, { by: "controller" }, { matchKey: M2 });

            assert.equal(sentM2.kind, "SIGNALED", JSON.stringify(sentM2));
            const m2End = await helpersH.waitForEnd(app, m2, { bound: END_BOUND });

            assert.deepEqual(m2End, { kind: "COMPLETED", value: { month: M2, sections: 3 } }, JSON.stringify(m2End));

            // outcome_everywhere.
            const ends: [invariants.AnyWorkflowRunRef, unknown][] = [
              [m1, m1End],
              [m3, m3End],
              [m2, m2End],
            ];

            for (const [run, end] of ends) {
              await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
            }

            await helpers.checkFreshAppReads(report.definitions, url, ends);

            // history: no run was quarantined; the first wake-up of M2 ran on the returning build; M1's first wake-ups ran
            // on build 1 and its last on build 2; M3 only on build 2.
            for (const run of [m1, m2, m3]) {
              const events = await invariants.history(app, run);

              assert.deepEqual(invariants.eventsOf(events, "WORKFLOW_RUN_QUARANTINED_EVENT"), []);
              await invariants.checkSignalsOnce(app, run, [["DELIVERED", invariants.SignalResolution.CONSUMED]]);
              await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
            }

            const m2Workers = invariants.eventsOf(await invariants.history(app, m2), "WAKE_UP_ENDED_EVENT")
              .map((event) => event.worker);

            assert.ok(m2Workers.length > 0, "M2 had no wake-up");
            assert.ok(
              m2Workers.every((workerId) => invariants.isSameId(workerId, build1AgainId)),
              `M2 workers: ${JSON.stringify(m2Workers.map((workerId) => workerId.toText()))}`,
            );

            const m1Workers = invariants.eventsOf(await invariants.history(app, m1), "WAKE_UP_ENDED_EVENT")
              .map((event) => event.worker);

            assert.ok(m1Workers.length > 0, "M1 had no wake-up");
            assert.ok(invariants.isSameId(helpersH.must(m1Workers[0], "missing M1 first wake-up"), build1Id), "M1 first wake-up is not build 1");
            assert.ok(
              invariants.isSameId(helpersH.must(m1Workers[m1Workers.length - 1], "missing M1 last wake-up"), build2Id),
              "M1 last wake-up is not build 2",
            );

            const m3Workers = invariants.eventsOf(await invariants.history(app, m3), "WAKE_UP_ENDED_EVENT")
              .map((event) => event.worker);

            assert.ok(m3Workers.length > 0, "M3 had no wake-up");
            assert.ok(
              m3Workers.every((workerId) => invariants.isSameId(workerId, build2Id)),
              `M3 workers: ${JSON.stringify(m3Workers.map((workerId) => workerId.toText()))}`,
            );

            // effects_once and bodies_bounded: six sections for the two three-section reports, four for the control, one
            // assembly each, one ping.
            const sections = new Set<string>([
              `${M1}:1`, `${M1}:2`, `${M1}:3`,
              `${M2}:1`, `${M2}:2`, `${M2}:3`,
              `${M3}:1`, `${M3}:2`, `${M3}:3`, `${M3}:4`,
            ]);

            await invariants.checkEffectsOnce(url, {
              section: sections,
              assemble: new Set([M1, M2, M3]),
              ping: new Set(["alive"]),
            });
            const starts: helpersH.ExpectedBodyStart[] = [];

            for (const key of sections) {
              starts.push({ body: "section", key, count: 1 });
            }

            for (const month of [M1, M2, M3]) {
              starts.push({ body: "assemble", key: month, count: 1 });
            }

            starts.push({ body: "ping", key: "alive", count: 1 });
            await helpersH.checkBodyStarts(url, starts);
            await invariants.checkNoStuckRun(app);
          });
        });
      });
    }, 300_000);
  }
});

describe("VER-04 a build without the builder registers no version", () => {
  for (const mode of MODES) {
    test(`ver_04_a_build_without_the_builder_registers_no_version [${mode}]`, async () => {
      await harness.withScenario("ver04_no_builder", async ({ url, workers: manager }) => {
        const report = program(mode, THREE_SECTIONS_BUILD);
        const noReport = program(mode, NO_REPORT_BUILD);
        const reportGraph = helpersH.must(report.monthlyReport, "three-section build has no report graph");

        // The only build that has registered in this database has no report graph.
        const worker = manager.start(`monthly_report:${mode}`, {
          name: "build3",
          env: { [BUILD_VARIABLE]: String(NO_REPORT_BUILD) },
        });

        await harness.openApp(report.definitions, url, async (app) => {
          await harness.openApp(noReport.definitions, url, async (appNoReport) => {
            await helpersH.liveWorkerId(appNoReport, worker.pid);
            const registered = await appNoReport.ops.registeredWorkflow("ver04_monthly_report");

            // guarantee: G10p
            assert.ok(
              registered.kind === "NOT_READ"
                || (registered.kind === "FOUND" && !registered.value.versions.some((version) => version.version === 1)),
              JSON.stringify(registered),
            );
            const started = await app.start(reportGraph, { month: M3 });

            // guarantee: G10p
            assert.ok(
              started.kind === "NOT_STARTED"
                && started.reason.kind === "DEPLOY_ERROR"
                && started.reason.code === "WORKFLOW_VERSION_NOT_REGISTERED",
              `start of an unregistered version: ${JSON.stringify(started)}`,
            );
            await invariants.checkNoStuckRun(appNoReport);
          });
        });
      });
    }, 120_000);
  }
});

describe("VER-04 an unreadable builder input quarantines with RECORD_UNREADABLE", () => {
  for (const mode of MODES) {
    test(`ver_04_an_unreadable_builder_input_quarantines_with_record_unreadable [${mode}]`, async () => {
      await harness.withScenario("ver04_bad_input", async ({ url, workers: manager }) => {
        const report = program(mode, THREE_SECTIONS_BUILD);
        const reportGraph = helpersH.must(report.monthlyReport, "three-section build has no report graph");

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(`monthly_report:${mode}`, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(report.definitions, url, async (app) => {
          // Build 1 installs the schema and registers the version, then stops: the run starts while no worker runs.
          const w1 = worker("build1", THREE_SECTIONS_BUILD);

          await helpersH.liveWorkerId(app, w1.pid);
          await w1.terminate();
          const run = await helpersH.startWorkflow(app, reportGraph, { month: "2027-02" });
          const w5 = worker("build5", BAD_INPUT_BUILD);

          await helpersH.liveWorkerId(app, w5.pid);
          const held = await helpersH.waitQuarantined(app, run, { what: "M4 quarantined by build 5" });

          // guarantee: G10p
          assert.equal(held.reason, "RECORD_UNREADABLE", JSON.stringify(held));
          // guarantee: G10p
          assert.deepEqual(await nodesOf(app, run), [], "a step was built from an unreadable input");
          const cancelled = await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          await helpersH.waitForEnd(app, run, { bound: END_BOUND });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 120_000);
  }
});
