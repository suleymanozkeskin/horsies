// The key horizon: how long an idempotency key holds its task after the end of that task.
//
// - A horizon is a `Temporal.Duration` in days and smaller units, a whole number of microseconds, from
//   `KEY_HORIZON_MICROS_MIN` to `KEY_HORIZON_MICROS_MAX` microseconds (1 microsecond to 1825 days: the core's
//   `KeyHorizon`, through the generated catalog). `parseKeyHorizon` is the one boundary that checks it.
// - Three sources declare it: the app (`idempotencyKeyHorizon`, required), the task (`idempotencyKeyHorizon` of
//   `defineTask`) and the key of one send (`{ key, horizon }`). A keyed send takes the key's horizon, else the task's,
//   else the app's (`resolveKeyHorizon`, the core's `EffectiveKeyHorizon::resolve`).
// - The cap (the retention period of the send's class) is the core's: `Horsies.create` checks the horizon of each task
//   (`SendRules.keyHorizonCheck`), and the core's check of each send checks the horizon of the send.

import { KEY_HORIZON_MICROS_MAX, KEY_HORIZON_MICROS_MIN } from "../_catalog/worker_manifest.ts";
import { durationMicros } from "../codec/duration-micros.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";

declare const keyHorizonBrand: unique symbol;

/** A key horizon in whole microseconds, inside the core's bounds. Only `parseKeyHorizon` makes one. */
export type KeyHorizonMicros = number & { readonly [keyHorizonBrand]: "KeyHorizonMicros" };

/** The horizon that a task or a key declares: none (the horizon of the next source applies), or a parsed horizon. */
export type KeyHorizonSetting =
  | { readonly kind: "notDeclared" }
  | { readonly kind: "declared"; readonly micros: KeyHorizonMicros };

/** Why a value is not a key horizon. */
export type KeyHorizonRefused =
  /** The value is not a `Temporal.Duration` (a JavaScript caller can pass any value). */
  | "notADuration"
  /** The duration has years, months or weeks, which have no fixed length. */
  | "calendarUnits"
  /** The duration has a part below one microsecond. */
  | "notWholeMicroseconds"
  /** The duration is zero, negative, or above the longest horizon. */
  | "outOfRange";

const MICROSECONDS_PER_DAY = 86_400_000_000;

/** The longest horizon in whole days, for the texts of a refusal. */
const KEY_HORIZON_MAX_DAYS = KEY_HORIZON_MICROS_MAX / MICROSECONDS_PER_DAY;

/** How to give a key horizon that `parseKeyHorizon` accepts. */
export const KEY_HORIZON_HELP: string = `give a Temporal.Duration in days and smaller units, from 1 microsecond to ${KEY_HORIZON_MAX_DAYS} days`;

/** The setting of a source that declares no horizon. */
export const NO_KEY_HORIZON: KeyHorizonSetting = Object.freeze({ kind: "notDeclared" });

/** The horizon of `value`, or why it is not one. Pure. */
export function parseKeyHorizon(value: Temporal.Duration): Result<KeyHorizonMicros, KeyHorizonRefused> {
  // A JavaScript caller can pass any value.
  if (!(value instanceof Temporal.Duration)) {
    return err("notADuration");
  }

  const micros = durationMicros(value);

  if (!micros.ok) {
    return micros;
  }

  if (micros.value < BigInt(KEY_HORIZON_MICROS_MIN) || micros.value > BigInt(KEY_HORIZON_MICROS_MAX)) {
    return err("outOfRange");
  }

  // SAFETY: the brand is the fact that the count is inside the core's bounds, checked on the line above; the bound is a
  // safe integer (the generated catalog writes a bound above that range as a bigint), so the number is exact.
  return ok(Number(micros.value) as KeyHorizonMicros);
}

/** The setting of an optional horizon: none when left out, else the parsed horizon. Pure. */
export function parseKeyHorizonSetting(value: Temporal.Duration | undefined): Result<KeyHorizonSetting, KeyHorizonRefused> {
  if (value === undefined) {
    return ok(NO_KEY_HORIZON);
  }

  const parsed = parseKeyHorizon(value);

  return parsed.ok ? ok(Object.freeze({ kind: "declared", micros: parsed.value })) : parsed;
}

/** The rule that a refused value breaks, for the message of its refusal. Pure. */
export function keyHorizonRule(refused: KeyHorizonRefused): string {
  switch (refused) {
    case "notADuration":
      return "a key horizon is a Temporal.Duration";
    case "calendarUnits":
      return "a key horizon uses days and smaller units: a year, a month or a week has no fixed length";
    case "notWholeMicroseconds":
      return "a key horizon is a whole number of microseconds";
    case "outOfRange":
      return `a key horizon is from 1 microsecond to ${KEY_HORIZON_MAX_DAYS} days (${KEY_HORIZON_MICROS_MAX} microseconds)`;
    default:
      return unreachable(refused, "keyHorizonRule");
  }
}

/** The horizon of a keyed send: the key's, else the task's, else the app's. Pure. */
export function resolveKeyHorizon(
  app: KeyHorizonMicros,
  task: KeyHorizonSetting,
  key: KeyHorizonSetting,
): KeyHorizonMicros {
  switch (key.kind) {
    case "declared":
      return key.micros;
    case "notDeclared":
      return task.kind === "declared" ? task.micros : app;
    default:
      return unreachable(key, "resolveKeyHorizon");
  }
}
