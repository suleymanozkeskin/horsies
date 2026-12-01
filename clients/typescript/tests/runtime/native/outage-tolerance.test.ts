// The outage tolerance of the config through the addon: the core's config reader reads the text of each variant and
// of the profile override that the package writes, the core refuses an override while the app declares `none()`
// (`HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE`, `HRS-231`), and a worker of a tolerating app is prepared. Every call is
// pure: the core of the process does not start, and nothing connects.
//
// Runs only where a built addon exists (`HORSIES_NATIVE_ADDON_PATH`).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { HorsiesErrorCode } from "../../../horsies/src/_catalog/error_codes.ts";
import {
  HELD_RESULTS_BUDGET_BYTES_MAX,
  OUTAGE_DURATION_MS_MAX,
} from "../../../horsies/src/_catalog/worker_manifest.ts";
import { checkAppDatabases } from "../../../horsies/src/native/sends/send-in.ts";
import { checkConfigWithCore, type CoreChecked, type AcceptedConfig } from "../../../horsies/src/app/core-checks.ts";
import { type AppConfigInput, parseAppConfig } from "../../../horsies/src/config/app-config.ts";
import { ByteSize, OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import { coreState } from "../../../horsies/src/native/process-core/process-core.ts";
import {
  checkAppConfig,
  checkTaskOptions,
  crashRuleLines,
  keyHorizonCheck,
  keyHorizonLines,
  parseDeclaredErrorCodes,
} from "../../../horsies/src/native/sends/sends.ts";
import { prepareWorker } from "../../../horsies/src/native/worker/worker.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

const DATABASE_URL = "postgresql://horsies@127.0.0.1:55432/horsies";

const CHECKS = { checkAppDatabases, checkAppConfig, parseDeclaredErrorCodes, checkTaskOptions, crashRuleLines, keyHorizonLines, keyHorizonCheck };

/** A tolerance of 60 s with a budget of 256 MiB. */
const TOLERATED = OutageTolerance.tolerate({ durationMs: 60_000, heldResultsBudget: ByteSize.mebibytes(256) });

/** A config of `tolerance` with the profile `io` of one isolated child and `override` as its budget, when given. */
function configOf(tolerance: OutageTolerance, override?: ByteSize): AppConfigInput {
  return {
    database: { databaseUrl: { kind: "value", value: DATABASE_URL } },
    databaseOutageTolerance: tolerance,
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
    workerProfiles: {
      io: {
        isolated: { kind: "isolatedChildren", count: 1 },
        ...(override === undefined ? {} : { heldResultsBudget: override }),
      },
    },
  };
}

/** The core's text of a config that the parse accepts. */
function coreText(input: AppConfigInput): string {
  const parsed = parseAppConfig(input, () => undefined);

  if (!parsed.ok) {
    assert.fail(`the parse refuses the config: ${JSON.stringify(parsed.error)}`);
  }

  return parsed.value.coreConfigJson;
}

/** The core check of `input`. */
function coreCheckOf(input: AppConfigInput): CoreChecked<AcceptedConfig> {
  return checkConfigWithCore(CHECKS, coreText(input), "MIGRATE_AND_VALIDATE");
}

/** The start members of a worker of the profile `io`, in the manifest's own forms. */
const START_TEXT = JSON.stringify({
  profile: { kind: "NAMED", name: "io" },
  metrics_endpoint: { kind: "NO_METRICS_ENDPOINT" },
  tasks: { ping: { execution: "ISOLATED", error_codes: [] } },
  handlers: { kind: "NO_HANDLERS" },
  worker_ended_spans: "NO_SPANS",
  child_launch: {
    command: { program: process.execPath, args: ["/app/main.js", "--horsies-child"] },
    preload: { kind: "NO_PRELOAD_PROGRAM" },
    program: { kind: "HOST" },
    log_level: "INFO",
  },
});

describe("the outage tolerance through the core's config check", () => {
  test("the core accepts none(), tolerate(), the bounds of each value and a profile override of a tolerance", () => {
    const accepted: readonly AppConfigInput[] = [
      configOf(OutageTolerance.none()),
      configOf(TOLERATED),
      configOf(OutageTolerance.tolerate({ durationMs: 1, heldResultsBudget: ByteSize.bytes(1) })),
      configOf(
        OutageTolerance.tolerate({
          durationMs: OUTAGE_DURATION_MS_MAX,
          heldResultsBudget: ByteSize.bytes(HELD_RESULTS_BUDGET_BYTES_MAX),
        }),
      ),
      configOf(TOLERATED, ByteSize.mebibytes(64)),
    ];

    for (const input of accepted) {
      const checked = coreCheckOf(input);

      assert.equal(checked.kind, "accepted", JSON.stringify(checked));
    }

    assert.equal(coreState(), "not_started");
  });

  test("a profile override while the app declares none() is refused with HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE", () => {
    const checked = coreCheckOf(configOf(OutageTolerance.none(), ByteSize.mebibytes(64)));

    assert.equal(checked.kind, "refused");

    const refusals = checked.kind === "refused" ? checked.refusals : [];

    assert.deepEqual(
      refusals.map((refused) => [refused.code, refused.path]),
      [[HorsiesErrorCode.HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE, "config"]],
    );
    assert.match(refusals[0]?.message ?? "", /"io"/);
  });

  test("a worker of a tolerating app with a profile override is prepared; the core does not start", () => {
    const prepared = prepareWorker(coreText(configOf(TOLERATED, ByteSize.mebibytes(64))), START_TEXT, "CAPPED");

    assert.equal(prepared.kind, "prepared");
    assert.equal(coreState(), "not_started");
  });
});
