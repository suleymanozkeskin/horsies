// The outage tolerance of the config: the constructors of `OutageTolerance` and `ByteSize`, the core's form of each
// variant and of the profile override of the held results budget, and one refusal per cause of an invalid value
// (`OUTAGE_TOLERANCE_INVALID`, `HRS-230`) with its field path.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { HorsiesErrorCode } from "../../../horsies/src/_catalog/error_codes.ts";
import {
  HELD_RESULTS_BUDGET_BYTES_MAX,
  OUTAGE_DURATION_MS_MAX,
} from "../../../horsies/src/_catalog/worker_manifest.ts";
import type { HorsiesError } from "../../../horsies/src/app/refusal.ts";
import { type AppConfigInput, coreAppConfigJson, parseAppConfig } from "../../../horsies/src/config/app-config.ts";
import { ByteSize, OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";

const DATABASE_URL = "postgresql://horsies@127.0.0.1:55432/horsies";

const DURATION_PATH = "databaseOutageTolerance.durationMs";
const BUDGET_PATH = "databaseOutageTolerance.heldResultsBudget";
const PROFILE_BUDGET_PATH = 'workerProfiles["io"].heldResultsBudget';

/** A config of `tolerance` and of the profile `io` with `profileBudget` as its override, when one is given. */
function configOf(tolerance: OutageTolerance, profileBudget?: ByteSize): AppConfigInput {
  return {
    database: { databaseUrl: { kind: "value", value: DATABASE_URL } },
    databaseOutageTolerance: tolerance,
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
    ...(profileBudget === undefined ? {} : { workerProfiles: { io: { heldResultsBudget: profileBudget } } }),
  };
}

/** The members of the core's config object that these tests read. */
type CoreObject = { readonly database_outage_tolerance: unknown; readonly worker_profiles: unknown };

/** The core object of a config that the parse must accept. */
function coreObjectOf(input: AppConfigInput): CoreObject {
  const parsed = parseAppConfig(input, () => undefined);

  assert.ok(parsed.ok, parsed.ok ? "" : JSON.stringify(parsed.error));

  // SAFETY: the parse wrote the text of a JSON object; a member that it leaves out reads as `undefined`.
  return JSON.parse(coreAppConfigJson(parsed.value)) as CoreObject;
}

/** The refusals of a config that the parse must refuse. */
function refusalsOf(input: AppConfigInput): readonly HorsiesError[] {
  const parsed = parseAppConfig(input, () => undefined);

  assert.equal(parsed.ok, false, "the config must be refused");

  return parsed.ok ? [] : parsed.error;
}

/** The one refusal of `input`: its code, path, message and help lines. */
function oneRefusal(input: AppConfigInput): HorsiesError {
  const refusals = refusalsOf(input);

  assert.equal(refusals.length, 1, JSON.stringify(refusals));

  const [first] = refusals;

  assert.ok(first !== undefined);

  return first;
}

/** A tolerance of 60 s with `budget`. */
function toleratingBudget(budget: ByteSize): OutageTolerance {
  return OutageTolerance.tolerate({ durationMs: 60_000, heldResultsBudget: budget });
}

/** A tolerance of `durationMs` with a budget of 256 MiB. */
function toleratingDuration(durationMs: number): OutageTolerance {
  return OutageTolerance.tolerate({ durationMs, heldResultsBudget: ByteSize.mebibytes(256) });
}

describe("ByteSize", () => {
  test("each unit is a power of 1,024 bytes", () => {
    assert.deepEqual(
      [ByteSize.bytes(7), ByteSize.kibibytes(2), ByteSize.mebibytes(3), ByteSize.gibibytes(1)].map((size) => size.sizeBytes),
      [7, 2048, 3_145_728, 1_073_741_824],
    );
  });

  test("a size is frozen", () => {
    assert.ok(Object.isFrozen(ByteSize.mebibytes(1)));
  });
});

describe("OutageTolerance", () => {
  test("none() is the frozen value of kind none", () => {
    const none = OutageTolerance.none();

    assert.deepEqual(none, { kind: "none" });
    assert.ok(Object.isFrozen(none));
  });

  test("tolerate() keeps the duration and the budget in a frozen value of kind tolerate", () => {
    const tolerance = OutageTolerance.tolerate({ durationMs: 60_000, heldResultsBudget: ByteSize.mebibytes(256) });

    assert.deepEqual(tolerance, { kind: "tolerate", durationMs: 60_000, heldResultsBudget: { sizeBytes: 268_435_456 } });
    assert.ok(Object.isFrozen(tolerance) && Object.isFrozen(tolerance.heldResultsBudget));
  });
});

describe("the core's form of the outage tolerance", () => {
  test("none() writes the core's none tag", () => {
    assert.deepEqual(coreObjectOf(configOf(OutageTolerance.none())).database_outage_tolerance, { kind: "none" });
  });

  test("tolerate() writes the duration in milliseconds and the budget in bytes", () => {
    assert.deepEqual(coreObjectOf(configOf(toleratingBudget(ByteSize.mebibytes(256)))).database_outage_tolerance, {
      kind: "tolerate",
      duration_ms: 60_000,
      held_results_budget_bytes: 268_435_456,
    });
  });

  test("the smallest and the largest duration and budget are accepted", () => {
    for (const tolerance of [
      OutageTolerance.tolerate({ durationMs: 1, heldResultsBudget: ByteSize.bytes(1) }),
      OutageTolerance.tolerate({
        durationMs: OUTAGE_DURATION_MS_MAX,
        heldResultsBudget: ByteSize.bytes(HELD_RESULTS_BUDGET_BYTES_MAX),
      }),
    ]) {
      assert.equal(coreObjectOf(configOf(tolerance)).database_outage_tolerance !== undefined, true);
    }
  });

  test("a profile override writes the budget of the profile in bytes", () => {
    const core = coreObjectOf(configOf(toleratingBudget(ByteSize.mebibytes(256)), ByteSize.mebibytes(64)));

    assert.deepEqual(core.worker_profiles, { io: { held_results_budget: 67_108_864 } });
  });

  test("a profile with no override writes no held_results_budget member", () => {
    const core = coreObjectOf({
      ...configOf(toleratingBudget(ByteSize.mebibytes(256))),
      workerProfiles: { io: { drainTimeoutMs: 1000 } },
    });

    assert.deepEqual(core.worker_profiles, { io: { drain_timeout: { secs: 1, nanos: 0 } } });
  });
});

describe("the refusals of an invalid outage value", () => {
  test("a duration that is not whole milliseconds is refused at its path", () => {
    const refused = oneRefusal(configOf(toleratingDuration(1.5)));

    assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, DURATION_PATH]);
    assert.match(refused.message, /not a whole number of milliseconds/);
  });

  test("a duration of zero is refused, and the help names none()", () => {
    const refused = oneRefusal(configOf(toleratingDuration(0)));

    assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, DURATION_PATH]);
    assert.match(refused.message, /is 0 ms; a duration must be at least 1 ms/);
    assert.deepEqual(refused.helpText, ["use OutageTolerance.none() for no tolerance"]);
  });

  test("a negative duration is refused as not positive", () => {
    assert.match(oneRefusal(configOf(toleratingDuration(-1))).message, /must be at least 1 ms/);
  });

  test("a duration above the maximum is refused with the maximum", () => {
    const refused = oneRefusal(configOf(toleratingDuration(OUTAGE_DURATION_MS_MAX + 1)));

    assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, DURATION_PATH]);
    assert.match(refused.message, /is 3600001 ms; the most is 3600000 ms/);
  });

  test("a budget of zero bytes is refused, and the help names none()", () => {
    const refused = oneRefusal(configOf(toleratingBudget(ByteSize.bytes(0))));

    assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, BUDGET_PATH]);
    assert.match(refused.message, /is 0 bytes; a budget must be at least 1 byte/);
    assert.deepEqual(refused.helpText, ["use OutageTolerance.none() to hold no result"]);
  });

  test("a budget above the maximum is refused with the maximum, and the help names the units", () => {
    const refused = oneRefusal(configOf(toleratingBudget(ByteSize.gibibytes(17))));

    assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, BUDGET_PATH]);
    assert.match(refused.message, /the most is 17179869184 bytes/);
    assert.deepEqual(refused.helpText, ["check the unit: bytes, kibibytes, mebibytes or gibibytes"]);
  });

  test("a budget that is not whole bytes is refused at its path", () => {
    const refused = oneRefusal(configOf(toleratingBudget(ByteSize.bytes(1.5))));

    assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, BUDGET_PATH]);
    assert.match(refused.message, /not a whole number of bytes/);
  });

  test("an invalid duration and an invalid budget give the refusal of the duration only, as the core checks it first", () => {
    const refused = oneRefusal(configOf(OutageTolerance.tolerate({ durationMs: 0, heldResultsBudget: ByteSize.bytes(0) })));

    assert.equal(refused.path, DURATION_PATH);
  });

  test("an invalid profile override is refused at the path of the profile", () => {
    for (const budget of [ByteSize.bytes(0), ByteSize.gibibytes(17), ByteSize.bytes(0.5)]) {
      const refused = oneRefusal(configOf(toleratingBudget(ByteSize.mebibytes(256)), budget));

      assert.deepEqual([refused.code, refused.path], [HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, PROFILE_BUDGET_PATH]);
    }
  });
});
