// Regression test of the TypeScript defect that OBS-02 found: `perennial check --live` exits by the table of the Python
// command (problems 2, findings only 1, none 0) and prints each problem as `[SEVERITY] CODE (subject): detail`.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { describe, test } from "node:test";

import { BIN_PATH, TS_ROOT } from "../../support/cli_worker.ts";

import * as harness from "./harness.ts";

import { BUILD_VARIABLE, PERMIT_BUILD, SHARED_WORKER_BUILD, URL_VARIABLE, program } from "./programs/deploy_check.ts";

const SERVE_ENTRY = path.resolve(import.meta.dirname, "serve_entry.ts");

describe("TypeScript finding: perennial check --live exit code and problem lines", () => {
  test("the command exits by the worst severity and prints the Python problem line form", { timeout: 120_000 }, async () => {
    // A live worker installs the schema (on a database with no schema the live check does not run: NOT_CHECKED).
    await harness.withScenario("ts_bug_check_cli", async ({ url, workers }) => {
      const definitions = program(PERMIT_BUILD).definitions;

      const worker = workers.start("deploy_check:shared_async", {
        name: "w1",
        env: { [URL_VARIABLE]: url, [BUILD_VARIABLE]: String(SHARED_WORKER_BUILD) },
      });

      await harness.openApp(definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const checked = await app.ops.checkLive();
        const problems = checked.kind === "LIVE_CHECK_REPORT" ? [...checked.problems, ...checked.findings] : [];

        assert.ok(checked.kind !== "NOT_CHECKED", JSON.stringify(checked));

        const expectedExit = problems.some((problem) => problem.severity === "PROBLEM")
          ? 8
          : (problems.length > 0 ? 7 : 0);

        const environment: Record<string, string> = {};

        for (const [key, value] of Object.entries(process.env)) {
          if (value !== undefined && key !== "PERENNIAL_FORCE_COLOR" && key !== "FORCE_COLOR") {
            environment[key] = value;
          }
        }

        environment["NO_COLOR"] = "1";
        environment["PERENNIAL_SCENARIO_APP"] = "deploy_check:shared_async";
        environment[URL_VARIABLE] = url;
        environment[BUILD_VARIABLE] = String(PERMIT_BUILD);

        const result = spawnSync(process.execPath, [BIN_PATH, "check", SERVE_ENTRY, "--live"], {
          cwd: TS_ROOT,
          env: environment,
          encoding: "utf8",
          timeout: 60_000,
        });

        assert.equal(result.status, expectedExit, result.stderr ?? "");

        for (const problem of problems) {
          assert.ok(
            (result.stderr ?? "").includes(
              `[${problem.severity}] ${problem.code} (${problem.subject.text}): ${problem.detail}`,
            ),
            result.stderr ?? "",
          );
        }
      });
    });
  });
});
