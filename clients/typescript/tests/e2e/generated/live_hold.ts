// Holds of palette bodies on live workers and the planted bug of a live worker palette.

import { Duration } from "../../../perennial/src/index.ts";

import { GATE_BOUND_MS } from "./ledger.ts";

export const HOLD_VARIABLE = "PERENNIAL_GEN_HOLD";
export const PLANT_VARIABLE = "PERENNIAL_GEN_PLANT";

export type HoldStage = "before_effect" | "after_effect";

export type HeldGate = readonly [HoldStage, string];

export const BODY_TIMEOUT = Duration.seconds(30);
export const GATED_BODY_TIMEOUT = Duration.milliseconds(GATE_BOUND_MS + 60_000);

export class HoldTextError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "HoldTextError";
  }
}

export class PlantTextError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PlantTextError";
  }
}

export function holdText(gates: readonly HeldGate[]): string {
  const sorted = [...gates].map(([stage, path]) => [stage, path] as const).sort((left, right) => {
    if (left[0] !== right[0]) {
      return left[0] < right[0] ? -1 : 1;
    }

    return left[1] < right[1] ? -1 : left[1] > right[1] ? 1 : 0;
  });

  return JSON.stringify(sorted);
}

export function heldGates(): readonly HeldGate[] {
  const text = process.env[HOLD_VARIABLE];

  if (text === undefined) {
    return [];
  }

  let decoded: unknown;

  try {
    decoded = JSON.parse(text) as unknown;
  } catch (cause) {
    throw new HoldTextError(`${HOLD_VARIABLE} is not JSON: ${String(cause)}`);
  }

  if (!Array.isArray(decoded)) {
    throw new HoldTextError(`${HOLD_VARIABLE} is not a JSON list: ${JSON.stringify(text)}`);
  }

  const gates: HeldGate[] = [];

  for (const item of decoded) {
    if (!Array.isArray(item) || item.length !== 2) {
      throw new HoldTextError(`${HOLD_VARIABLE} holds ${JSON.stringify(item)}, not a [stage, path] pair: ${JSON.stringify(text)}`);
    }

    const [stage, path] = item as [unknown, unknown];

    if ((stage !== "before_effect" && stage !== "after_effect") || typeof path !== "string") {
      throw new HoldTextError(`${HOLD_VARIABLE} holds ${JSON.stringify(item)}, not a [stage, path] pair: ${JSON.stringify(text)}`);
    }

    gates.push([stage, path]);
  }

  return gates;
}

export function gateName(stage: HoldStage, path: string): string {
  return `hold:${stage}:${path}`;
}

export function isHeld(stage: HoldStage, path: string): boolean {
  return heldGates().some(([heldStage, heldPath]) => heldStage === stage && heldPath === path);
}

export function bodyTimeout(): Duration {
  return heldGates().length > 0 ? GATED_BODY_TIMEOUT : BODY_TIMEOUT;
}

export class HoldGateNeverOpened extends Error {
  constructor(message: string) {
    super(message);
    this.name = "HoldGateNeverOpened";
  }
}

export type PlantedBug = "none" | "no_loss_retry";

export function plantedBug(): PlantedBug {
  const text = process.env[PLANT_VARIABLE];

  if (text === undefined) {
    return "none";
  }

  if (text !== "none" && text !== "no_loss_retry") {
    throw new PlantTextError(`${PLANT_VARIABLE} is ${JSON.stringify(text)}, not one of ["none", "no_loss_retry"]`);
  }

  return text;
}
