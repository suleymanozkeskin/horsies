// The outage tolerance of the app: what its workers do while the database is away (the core's `OutageTolerance`,
// `core/src/core/config/outage_tolerance.rs`), the byte size type of its held results budget, and the override of
// that budget in a worker profile.
//
// - The constructors build plain values and never throw. The parse of `Horsies.create` checks each value against the
//   bounds of the generated catalog (`OUTAGE_DURATION_MS_*`, `HELD_RESULTS_BUDGET_BYTES_*`) and refuses a value
//   outside them with `OUTAGE_TOLERANCE_INVALID` (`HRS-230`) and the field path.
// - The core checks the rules that need more than one field: a profile override while the app declares `none()`
//   (`HRS-231`, at `Horsies.create`), and the duration against the fail-closed window of each worker (`HRS-228`,
//   `HRS-229`, at the worker start).

import { HorsiesErrorCode } from "../_catalog/error_codes.ts";
import {
  HELD_RESULTS_BUDGET_BYTES_MAX,
  HELD_RESULTS_BUDGET_BYTES_MIN,
  OUTAGE_DURATION_MS_MAX,
  OUTAGE_DURATION_MS_MIN,
} from "../_catalog/worker_manifest.ts";
import { refusal } from "../app/refusal.ts";
import { unreachable } from "../wire/unreachable.ts";
import { accepted, type Checked, type ConfigJson, mapChecked, memberPath, refused } from "./checked.ts";

/** A size in whole bytes. `ByteSize.bytes`, `.kibibytes`, `.mebibytes` and `.gibibytes` build it. */
export type ByteSize = { readonly sizeBytes: number };

const BYTES_PER_KIBIBYTE = 1024;
const BYTES_PER_MEBIBYTE = 1024 * BYTES_PER_KIBIBYTE;
const BYTES_PER_GIBIBYTE = 1024 * BYTES_PER_MEBIBYTE;

/** A frozen size of `count` units of `unitBytes` bytes. Pure. */
function byteSizeOf(count: number, unitBytes: number): ByteSize {
  return Object.freeze({ sizeBytes: count * unitBytes });
}

/**
 * The constructors of a byte size. Each unit is a power of 1,024. A constructor never refuses: the parse of the
 * config checks the size where it is used.
 */
export const ByteSize: {
  /** `count` bytes. */
  readonly bytes: (count: number) => ByteSize;
  /** `count` kibibytes (1,024 bytes). */
  readonly kibibytes: (count: number) => ByteSize;
  /** `count` mebibytes (1,048,576 bytes). */
  readonly mebibytes: (count: number) => ByteSize;
  /** `count` gibibytes (1,073,741,824 bytes). */
  readonly gibibytes: (count: number) => ByteSize;
} = Object.freeze({
  bytes: (count: number) => byteSizeOf(count, 1),
  kibibytes: (count: number) => byteSizeOf(count, BYTES_PER_KIBIBYTE),
  mebibytes: (count: number) => byteSizeOf(count, BYTES_PER_MEBIBYTE),
  gibibytes: (count: number) => byteSizeOf(count, BYTES_PER_GIBIBYTE),
});

/** The worker holds no result through an outage, and no budget exists. The outage duration of the derivations is 0. */
export type NoOutageTolerance = { readonly kind: "none" };

/**
 * The worker rides through an outage of `durationMs` milliseconds (1 to 3,600,000) and holds finished results up to
 * `heldResultsBudget` (1 byte to 16 GiB). Both values are required together.
 */
export type ToleratedOutage = {
  readonly kind: "tolerate";
  readonly durationMs: number;
  readonly heldResultsBudget: ByteSize;
};

/** What the workers of the app do while the database is away. Required in the config, with no default. */
export type OutageTolerance = NoOutageTolerance | ToleratedOutage;

const NO_OUTAGE_TOLERANCE: NoOutageTolerance = Object.freeze({ kind: "none" });

/**
 * The constructors of an outage tolerance. A constructor never refuses: `Horsies.create` refuses a duration or a
 * budget outside its bound with `OUTAGE_TOLERANCE_INVALID` and the field path.
 */
export const OutageTolerance: {
  /** No tolerance: the worker holds no result through an outage. */
  readonly none: () => NoOutageTolerance;
  /** A tolerance of `durationMs` milliseconds with a held results budget of `heldResultsBudget`. */
  readonly tolerate: (values: {
    readonly durationMs: number;
    readonly heldResultsBudget: ByteSize;
  }) => ToleratedOutage;
} = Object.freeze({
  none: () => NO_OUTAGE_TOLERANCE,
  tolerate: (values: { readonly durationMs: number; readonly heldResultsBudget: ByteSize }) =>
    Object.freeze({
      kind: "tolerate",
      durationMs: values.durationMs,
      heldResultsBudget: Object.freeze({ sizeBytes: values.heldResultsBudget.sizeBytes }),
    }),
});

/** Where a number sits against the bound of a whole number of milliseconds or bytes. */
type WholeCheck = "notWhole" | "belowMinimum" | "aboveMaximum" | "inBound";

/**
 * Where `value` sits against `min` and `max`. `NaN` and a finite value with a fraction are not whole; `Infinity` is
 * above the maximum and `-Infinity` below the minimum. Both bounds are safe integers, so a value in the bound is a
 * safe integer. Pure.
 */
function wholeCheck(value: number, min: number, max: number): WholeCheck {
  if (Number.isNaN(value) || (Number.isFinite(value) && !Number.isInteger(value))) {
    return "notWhole";
  }

  if (value > max) {
    return "aboveMaximum";
  }

  return value < min ? "belowMinimum" : "inBound";
}

/** One refusal at `path` with the code `OUTAGE_TOLERANCE_INVALID`. Pure. */
function outageRefused<T>(path: string, message: string, help: string): Checked<T> {
  return refused(refusal(HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID, path, message, [help]));
}

/**
 * An outage duration at `path`: whole milliseconds from `OUTAGE_DURATION_MS_MIN` to `OUTAGE_DURATION_MS_MAX`, or the
 * refusal of its cause (not whole, not positive, above the maximum). Pure.
 */
function checkedOutageDuration(valueMs: number, path: string): Checked<number> {
  const check = wholeCheck(valueMs, OUTAGE_DURATION_MS_MIN, OUTAGE_DURATION_MS_MAX);

  switch (check) {
    case "notWhole":
      return outageRefused(path, `the outage duration ${valueMs} is not a whole number of milliseconds`, "give whole milliseconds");
    case "belowMinimum":
      return outageRefused(
        path,
        `the outage duration is ${valueMs} ms; a duration must be at least ${OUTAGE_DURATION_MS_MIN} ms`,
        "use OutageTolerance.none() for no tolerance",
      );
    case "aboveMaximum":
      return outageRefused(
        path,
        `the outage duration is ${valueMs} ms; the most is ${OUTAGE_DURATION_MS_MAX} ms`,
        "the maximum is half of the largest running_stale_threshold_ms; declare a shorter duration",
      );
    case "inBound":
      return accepted(valueMs);
    default:
      return unreachable(check, "checkedOutageDuration");
  }
}

/**
 * A held results budget at `path`: whole bytes from `HELD_RESULTS_BUDGET_BYTES_MIN` to `HELD_RESULTS_BUDGET_BYTES_MAX`,
 * as the core's number of bytes, or the refusal of its cause (not whole, not positive, above the maximum). Pure.
 */
export function heldResultsBudgetJson(size: ByteSize, path: string): Checked<ConfigJson> {
  const check = wholeCheck(size.sizeBytes, HELD_RESULTS_BUDGET_BYTES_MIN, HELD_RESULTS_BUDGET_BYTES_MAX);

  switch (check) {
    case "notWhole":
      return outageRefused(path, `the held results budget ${size.sizeBytes} is not a whole number of bytes`, "give whole bytes");
    case "belowMinimum":
      return outageRefused(
        path,
        `the held results budget is ${size.sizeBytes} bytes; a budget must be at least ${HELD_RESULTS_BUDGET_BYTES_MIN} byte`,
        "use OutageTolerance.none() to hold no result",
      );
    case "aboveMaximum":
      return outageRefused(
        path,
        `the held results budget is ${size.sizeBytes} bytes; the most is ${HELD_RESULTS_BUDGET_BYTES_MAX} bytes`,
        "check the unit: bytes, kibibytes, mebibytes or gibibytes",
      );
    case "inBound":
      return accepted(size.sizeBytes);
    default:
      return unreachable(check, "heldResultsBudgetJson");
  }
}

/**
 * The core's tagged `database_outage_tolerance` value of `tolerance` at `path`, or the refusal of its duration, then
 * of its budget: the core checks the duration first, so one refusal at most. Pure.
 */
export function outageToleranceJson(tolerance: OutageTolerance, path: string): Checked<ConfigJson> {
  switch (tolerance.kind) {
    case "none":
      return accepted({ kind: "none" });
    case "tolerate":
      return toleratedOutageJson(tolerance, path);
    default:
      return unreachable(tolerance, "outageToleranceJson");
  }
}

function toleratedOutageJson(tolerance: ToleratedOutage, path: string): Checked<ConfigJson> {
  const duration = checkedOutageDuration(tolerance.durationMs, memberPath(path, "durationMs"));

  if (duration.kind === "refused") {
    return duration;
  }

  return mapChecked(heldResultsBudgetJson(tolerance.heldResultsBudget, memberPath(path, "heldResultsBudget")), (bytes) =>
    Object.freeze({ kind: "tolerate", duration_ms: duration.value, held_results_budget_bytes: bytes }),
  );
}
