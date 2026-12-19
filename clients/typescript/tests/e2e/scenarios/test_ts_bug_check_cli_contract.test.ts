// Smallest reproduction of the TypeScript finding in OBS-02: `horsies check --live` returns the wrong exit code and
// prints the live-check problems in a different text form from the Python command contract.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { describe, test } from "bun:test";

import { Horsies } from "../../../horsies/src/index.ts";
import { BIN_PATH, TS_ROOT } from "../../support/cli_worker.ts";
import { withTempDatabase } from "../../support/pg.ts";

import { BUILD_VARIABLE, PERMIT_BUILD, URL_VARIABLE, program } from "./programs/deploy_check.ts";

const SERVE_ENTRY = path.resolve(import.meta.dirname, "serve_entry.ts");

describe("TypeScript finding: horsies check --live exit code and problem lines", () => {
  test.failing("the command exits by the worst severity and prints the Python problem line form", async () => {
    await withTempDatabase("ts_bug_check_cli", async (url) => {
      const definitions = program(PERMIT_BUILD).definitions;
      const created = Horsies.create(definitions, { database: { url } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const app = created.value;

      try {
        const checked = await app.ops.checkLive();
        const problems = checked.kind === "LIVE_CHECK_FOUND_PROBLEMS" ? checked.problems : [];

        assert.ok(checked.kind !== "NOT_CHECKED", JSON.stringify(checked));
        const expectedExit = problems.some((problem) => problem.severity === "PROBLEM")
          ? 2
          : (problems.length > 0 ? 1 : 0);
        const environment: Record<string, string> = {};

        for (const [key, value] of Object.entries(process.env)) {
          if (value !== undefined && key !== "HORSIES_FORCE_COLOR" && key !== "FORCE_COLOR") {
            environment[key] = value;
          }
        }

        environment["NO_COLOR"] = "1";
        environment["HORSIES_SCENARIO_APP"] = "deploy_check:shared_async";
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
      } finally {
        await app.close();
      }
    });
  }, 60_000);
});
