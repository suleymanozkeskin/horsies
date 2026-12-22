// The pinned live sample of the Python generated layer on TypeScript live workers.

import assert from "node:assert/strict";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { test } from "bun:test";

import { parseCase } from "./case.ts";
import { observationText } from "./observe.ts";
import { runLiveCase } from "./live_driver.ts";
import type { LivePlanJson, LivePlanText } from "./live_driver.ts";
import { optionsFromEnvironment, runGeneratedBridge } from "./runner.ts";

interface LivePin {
  readonly mode: string;
  readonly seed: number;
}

const TEST_TIMEOUT_MS = 20 * 60_000;

function pinnedSeeds(options: ReturnType<typeof optionsFromEnvironment>): readonly LivePin[] {
  const pinsPath = path.join(options.outDir, "live-pins.json");

  mkdirSync(options.outDir, { recursive: true });
  runGeneratedBridge(options, ["live-pins", "--out", pinsPath]);

  const payload = JSON.parse(readFileSync(pinsPath, "utf8")) as { readonly pins: readonly LivePin[] };

  return payload.pins;
}

function safeName(id: string): string {
  return id.replace(/[^A-Za-z0-9_.-]/g, "_");
}

test(
  "generated live: the pinned sample",
  async () => {
    const options = optionsFromEnvironment(process.env, process.cwd(), import.meta.dirname);
    const pinnedSeedsList = pinnedSeeds(options);

    mkdirSync(options.outDir, { recursive: true });
    const plansPath = path.join(options.outDir, "live-plans.json");
    const args = ["live-plan", "--out", plansPath];

    for (const pinned of pinnedSeedsList) {
      args.push("--seed", String(pinned.seed));
    }

    runGeneratedBridge(options, args);
    const payload = JSON.parse(readFileSync(plansPath, "utf8")) as { readonly plans: readonly LivePlanJson[] };

    assert.equal(payload.plans.length, pinnedSeedsList.length);

    const observationsDir = path.join(options.outDir, "observations");

    mkdirSync(observationsDir, { recursive: true });

    const manifestItems: Array<Record<string, unknown>> = [];
    const failures: string[] = [];
    const plans = payload.plans as readonly LivePlanJson[];

    for (let index = 0; index < plans.length; index += 1) {
      const plan = plans[index];
      const pinned = pinnedSeedsList[index];

      assert.ok(plan !== undefined && pinned !== undefined);

      if (!plan.live) {
        failures.push(`live seed ${String(plan.seed)} is not live: ${plan.reason} ${plan.detail}`);
        continue;
      }

      const planText = plan as LivePlanText;

      assert.equal(planText.mode, pinned.mode, `live seed ${String(planText.seed)} mode`);

      const parsed = parseCase(planText.case_text);
      const result = await runLiveCase(planText);
      const id = `live-seed-${String(planText.seed)}`;

      if (result.kind === "live_not_observed") {
        manifestItems.push({
          id,
          kind: "seed",
          case_text: planText.case_text,
          listing: "",
          corpus: null,
          runs: [{ kind: "not_observed", failure: result.failure }],
        });
        failures.push(`live seed ${String(planText.seed)} not observed: ${JSON.stringify(result.failure)}\n${result.log_tails}`);
        continue;
      }

      assert.equal(parsed.seed, planText.seed.toString(16).padStart(16, "0"));

      const observationPath = path.join(observationsDir, `${safeName(id)}.json`);

      writeFileSync(observationPath, observationText(result.observation), "utf8");
      manifestItems.push({
        id,
        kind: "seed",
        case_text: planText.case_text,
        listing: "",
        corpus: null,
        runs: [{ kind: "observed", observation: observationPath }],
      });
    }

    const manifestPath = path.join(options.outDir, "manifest.json");
    const verdictsPath = path.join(options.outDir, "verdicts.json");

    writeFileSync(manifestPath, JSON.stringify({ items: manifestItems }), "utf8");
    runGeneratedBridge(options, [
      "judge",
      "--manifest",
      manifestPath,
      "--python-corpus",
      path.join(options.pythonRoot, "clients/python/tests/e2e/generated/corpus"),
      "--ts-corpus",
      path.join(import.meta.dirname, "corpus"),
      "--out",
      verdictsPath,
    ]);

    const verdicts = JSON.parse(readFileSync(verdictsPath, "utf8")) as {
      readonly results: readonly { readonly id: string; readonly outcome: string; readonly message: string }[];
    };

    const passedCount = verdicts.results.filter((verdict) => verdict.outcome === "passed").length;
    const knownCount = verdicts.results.filter((verdict) => verdict.outcome === "known").length;
    const failedCount = verdicts.results.filter((verdict) => verdict.outcome === "failed").length;

    for (const verdict of verdicts.results) {
      if (verdict.outcome === "known") {
        console.log(`known ${verdict.id}: ${verdict.message}`);
      }

      if (verdict.outcome === "failed") {
        failures.push(`${verdict.id}: ${verdict.message}`);
      }
    }

    console.log(
      `generated live pinned sample: ${String(verdicts.results.length)} items; ${String(passedCount)} passed, ` +
      `${String(knownCount)} known, ${String(failedCount)} failed, ` +
      `${String(verdicts.results.filter((verdict) => verdict.outcome === "not_observed").length)} not observed`,
    );

    if (failures.length > 0) {
      assert.fail(failures.join("\n\n"));
    }
  },
  TEST_TIMEOUT_MS,
);
