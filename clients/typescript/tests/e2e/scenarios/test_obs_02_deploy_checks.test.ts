// Scenario OBS-02: deploy checks. `ops.checkLive` and `perennial check --live` with open runs that a deploy would break,
// a database URL that the configuration refuses, a port with no server, and work that no live worker serves.
// The `perennial check --live` command follows the table and the line form of the Python command (regression test:
// test_ts_bug_check_cli_contract.test.ts).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";
import type * as perennialSets from "../../../perennial/src/sets.ts";
import { BIN_PATH, TS_ROOT } from "../../support/cli_worker.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import {
  BUILD_VARIABLE,
  NOTICE_BUILD,
  PERMIT_BUILD,
  PERMIT_WORKFLOW,
  SHARED_WORKER_BUILD,
  URL_VARIABLE,
  VERDICT_SIGNAL,
  Verdict,
  program,
  otherServiceDefinitions,
} from "./programs/deploy_check.ts";

const SERVE_ENTRY = path.resolve(import.meta.dirname, "serve_entry.ts");
const CLI_BOUND_MS = 60_000;

/** The longest run of one `perennial check --live` process: the import of the app, one connect and the reads of the live
 * phases (one connect attempt waits at most 10 s). */
const END_BOUND = H.Duration.seconds(60);
const EXIT_OK = 0;
const EXIT_TRANSIENT = 4;
const EXIT_IMPORT_ERROR = 6;
const EXIT_FINDINGS = 7;
const EXIT_PROBLEMS = 8;

/** The exit codes of `perennial check`: none, a transient fault, an app module that raised, findings only, and a problem. */
const UNREACHABLE_URL = "postgresql://postgres:unused@127.0.0.1:1/perennial";

/** A URL whose port has no server (port 1); it holds a password, so the connect reads no password source. */
const P1 = "P1";
const P2 = "P2";

interface CommandResult {
  readonly status: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

function runCheck(url: string, build: number): CommandResult {
  const environment: Record<string, string> = {};

  for (const [key, value] of Object.entries(process.env)) {
    if (value !== undefined && key !== "PERENNIAL_FORCE_COLOR" && key !== "FORCE_COLOR") {
      environment[key] = value;
    }
  }

  environment["NO_COLOR"] = "1";
  environment["PERENNIAL_SCENARIO_APP"] = "deploy_check:shared_async";
  environment[URL_VARIABLE] = url;
  environment[BUILD_VARIABLE] = String(build);

  const result = spawnSync(process.execPath, [BIN_PATH, "check", SERVE_ENTRY, "--live"], {
    cwd: TS_ROOT,
    env: environment,
    encoding: "utf8",
    timeout: CLI_BOUND_MS,
  });

  return {
    status: result.status,
    stdout: result.stdout ?? "",
    stderr: result.stderr ?? "",
  };
}

type Problem = readonly [H.CheckProblemCode, H.ConfigProblem["severity"], string, string];

function serverProblems(checked: perennialSets.LiveCheckOutcome): Problem[] {
  if (checked.kind === "LIVE_CHECK_PASSED") {
    return [];
  }

  // guarantee: K9
  assert.equal(checked.kind, "LIVE_CHECK_REPORT", JSON.stringify(checked));

  if (checked.kind !== "LIVE_CHECK_REPORT") {
    throw new Error(JSON.stringify(checked));
  }

  return [...checked.problems, ...checked.findings]
    .filter((problem) => problem.subject.text === "server")
    .map((problem) => [problem.code, problem.severity, problem.subject.text, problem.detail] as const);
}

function programProblems(checked: perennialSets.LiveCheckOutcome): H.ConfigProblem[] {
  if (checked.kind === "LIVE_CHECK_PASSED") {
    return [];
  }

  // guarantee: C18p
  assert.equal(checked.kind, "LIVE_CHECK_REPORT", JSON.stringify(checked));

  if (checked.kind !== "LIVE_CHECK_REPORT") {
    throw new Error(JSON.stringify(checked));
  }

  return [...checked.problems, ...checked.findings].filter((problem) => problem.subject.text !== "server");
}

function routeProblems(checked: perennialSets.LiveCheckOutcome): Map<string, H.ConfigProblem> {
  const found = new Map<string, H.ConfigProblem>();

  for (const problem of programProblems(checked)) {
    if (problem.code === "WAITING_WORK_ON_UNSERVED_ROUTE") {
      found.set(problem.subject.text, problem);
    }
  }

  return found;
}

function expectedExit(server: readonly Problem[]): number {
  if (server.some((problem) => problem[1] === "PROBLEM")) {
    return EXIT_PROBLEMS;
  }

  return server.length > 0 ? EXIT_FINDINGS : EXIT_OK;
}

test("obs_02_check_live_names_what_a_deploy_would_break_and_the_command_exits_by_the_kind_of_problem", async () => {
  await harness.withScenario("obs02_deploy_checks", async ({ url, workers: manager }) => {
    const permit = program(PERMIT_BUILD);
    const notice = program(NOTICE_BUILD);
    const permitReview = helpersH.must(permit.permitReview, "missing permit workflow");

    const worker = manager.start("deploy_check:shared_async", {
      name: "w3",
      env: { [URL_VARIABLE]: url, [BUILD_VARIABLE]: String(SHARED_WORKER_BUILD) },
    });

    await harness.openApp(permit.definitions, url, async (app) => {
      await harness.openApp(notice.definitions, url, async (appNotice) => {
        await helpersH.liveWorkerId(app, worker.pid);

        // The test server has settings of its own that the live check names (they have the subject `server`); they are
        // the same in every check of this scenario. Every other problem belongs to the program.
        const baseline = serverProblems(await app.ops.checkLive());
        const runs = new Map<string, H.DurableRunRef<any, any, any>>();

        for (const label of [P1, P2]) {
          const run = await helpersH.startWorkflow(app, permitReview, { permitId: label });

          runs.set(label, run);
          await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", {
            what: `${label} waiting for its verdict`,
          });
        }

        // check_live of the build that the runs were made on: nothing beyond the server's own settings. Of the build that
        // drops their version, their signal and the tasks that they wait on: one problem for each, with its subject.
        const sameBuild = await app.ops.checkLive();

        // guarantee: C20p
        assert.deepEqual(serverProblems(sameBuild), baseline);
        // guarantee: C21p
        assert.deepEqual(programProblems(sameBuild), []);

        const dropping = await appNotice.ops.checkLive();

        // guarantee: K10
        assert.deepEqual(serverProblems(dropping), baseline);

        const removed = programProblems(dropping).map((problem) =>
          [problem.code, problem.severity, problem.subject.text, problem.detail] as const
        );

        const workflowVersion = `workflow ${PERMIT_WORKFLOW} version 1`;
        const otherTargets = `${workflowVersion} waits on it; this build does not declare it`;

        assert.deepEqual(removed, [
          ["VERSION_WITH_OPEN_RUNS_REMOVED", "PROBLEM", workflowVersion, "2 open runs; this build does not declare the version"],
          ["AWAITED_SIGNAL_REMOVED", "PROBLEM", `workflow ${PERMIT_WORKFLOW} signal ${VERDICT_SIGNAL}`, "2 runs await it; this build does not declare it"],
          ["REFERENCED_TASK_REMOVED", "PROBLEM", helpersH.must(permit.filePermit, "missing file_permit").name, otherTargets],
          ["REFERENCED_TASK_REMOVED", "PROBLEM", helpersH.must(permit.lookup, "missing lookup").name, otherTargets],
        ]);

        // Another service declares the signal of the running build with no match key. Its live check names the difference.
        await harness.openApp(otherServiceDefinitions(), url, async (appOther) => {
          const otherService = programProblems(await appOther.ops.checkLive());

          assert.deepEqual(
            otherService
              .filter((problem) => problem.code === "SIGNAL_MATCH_KEY_RULE_CHANGED")
              .map((problem) => [problem.severity, problem.subject.text, problem.detail]),
            [[
              "FINDING",
              `workflow ${PERMIT_WORKFLOW} signal ${VERDICT_SIGNAL}`,
              "the registry holds the match key rule REQUIRED, this build declares NOT_TAKEN",
            ]],
            JSON.stringify(otherService),
          );
        });

        // The command: the exit code says the worst kind of problem (none 0, findings 7, problems 8) and the lines name
        // each problem. The build that drops the version exits 8 and prints the four problems of the program.
        const sameRun = runCheck(url, PERMIT_BUILD);

        assert.equal(sameRun.status, expectedExit(baseline), `${String(sameRun.status)}: ${sameRun.stderr}`);
        assert.ok(!sameRun.stderr.includes("VERSION_WITH_OPEN_RUNS_REMOVED"), sameRun.stderr);

        const dropRun = runCheck(url, NOTICE_BUILD);

        assert.equal(dropRun.status, EXIT_PROBLEMS, `${String(dropRun.status)}: ${dropRun.stderr}`);

        for (const [code, , subject, detail] of removed) {
          assert.ok(
            dropRun.stderr.includes(`[PROBLEM] ${code} (${subject}): ${detail}`),
            `${code}: ${dropRun.stderr}`,
          );
        }

        // A URL that the configuration refuses never reaches the database: the app module raises (exit 6) and the
        // message names the cause. A port with no server is a transient fault of the connect (exit 4).
        const scheme = runCheck("postgresql+psycopg://postgres@127.0.0.1:55433/postgres", PERMIT_BUILD);

        assert.equal(scheme.status, EXIT_IMPORT_ERROR, scheme.stderr);
        assert.ok(scheme.stderr.includes('invalid database_url scheme "postgresql+psycopg"'), scheme.stderr);

        // The parameter joins the query of the test URL (which may already hold one, as `?sslmode=disable`).
        const setting = runCheck(`${url}${url.includes("?") ? "&" : "?"}keepalives=1`, PERMIT_BUILD);

        assert.equal(setting.status, EXIT_IMPORT_ERROR, setting.stderr);
        assert.ok(setting.stderr.includes("the parameter keepalives is refused"), setting.stderr);

        const unreachable = runCheck(UNREACHABLE_URL, PERMIT_BUILD);

        assert.equal(unreachable.status, EXIT_TRANSIENT, unreachable.stderr);
        assert.ok(unreachable.stderr.includes("DATABASE_UNREACHABLE"), unreachable.stderr);

        for (const refused of [scheme, setting, unreachable]) {
          assert.equal(refused.stdout, "", refused.stdout);
        }

        // Work that no live worker serves. The live worker has shared async children only: a task of the isolated
        // route waits, and the check says so. After the worker stops, a task of the shared async route waits too.
        const registrar = manager.start("deploy_check_registrar:shared_async", {
          name: "registrar",
          env: { [URL_VARIABLE]: url },
        });

        await helpersH.liveWorkerId(app, registrar.pid);
        await registrar.terminate();
        const isolated = await app.send(helpersH.must(permit.isolatedReport, "missing isolated_report"), { permitId: "R1" });

        assert.equal(isolated.kind, "SENT", JSON.stringify(isolated));

        if (isolated.kind !== "SENT") {
          throw new Error(JSON.stringify(isolated));
        }

        const withWorker = routeProblems(await app.ops.checkLive());

        assert.deepEqual([...withWorker.keys()], ["queue default ISOLATED"]);
        const isolatedProblem = helpersH.must(withWorker.get("queue default ISOLATED"), "missing isolated route problem");

        assert.ok(isolatedProblem.detail.includes("no live worker serves the route"), isolatedProblem.detail);
        assert.equal(isolatedProblem.severity, "FINDING", JSON.stringify(isolatedProblem));

        await worker.terminate();
        const shared = await app.send(helpersH.must(permit.lookup, "missing lookup"), { permitId: "R2" });

        assert.equal(shared.kind, "SENT", JSON.stringify(shared));

        if (shared.kind !== "SENT") {
          throw new Error(JSON.stringify(shared));
        }

        const withoutWorker = routeProblems(await app.ops.checkLive());

        assert.deepEqual([...withoutWorker.keys()].sort(), ["queue default ISOLATED", "queue default SHARED_ASYNC"]);

        // The worker comes back: the waiting task is served, the verdicts complete both permits, and the task of the
        // isolated route, which nobody serves, is cancelled.
        const worker2 = manager.start("deploy_check:shared_async", {
          name: "w3b",
          env: { [URL_VARIABLE]: url, [BUILD_VARIABLE]: String(SHARED_WORKER_BUILD) },
        });

        await helpersH.liveWorkerId(app, worker2.pid);
        const sharedEnd = await helpersH.waitForEnd(app, shared.run, { bound: END_BOUND });

        assert.equal(sharedEnd.kind, "COMPLETED", JSON.stringify(sharedEnd));

        for (const label of [P1, P2]) {
          const sent = await app.signal(
            helpersH.must(runs.get(label), `missing ${label}`),
            Verdict,
            { officer: `officer-${label}` },
            { matchKey: label },
          );

          assert.equal(sent.kind, "SIGNALED", `${label}: ${JSON.stringify(sent)}`);
        }

        const ends: [invariants.AnyWorkflowRunRef, unknown][] = [];

        for (const label of [P1, P2]) {
          const run = helpersH.must(runs.get(label), `missing ${label}`);
          const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: { permitId: label, officer: `officer-${label}` } },
            `${label}: ${JSON.stringify(end)}`,
          );
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          ends.push([run, end]);
        }

        await helpers.checkFreshAppReads(permit.definitions, url, ends);

        const cancelled = await app.cancel(isolated.run, {
          scope: "STOP_IF_RUNNING",
          reason: "no worker serves the isolated route",
        });

        assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
        await invariants.checkEffectsOnce(url, {
          lookup: new Set([P1, P2, "R2"]),
          file: new Set([P1, P2]),
        });
        await invariants.checkNoStuckRun(app);
        assert.deepEqual(programProblems(await app.ops.checkLive()), []);
      });
    });
  });
}, 360_000);
