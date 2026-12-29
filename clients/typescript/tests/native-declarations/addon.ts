// The generated declarations of the addon (`bridge/index.d.ts`, written by the native build) serve the hand-kept
// `BridgeAddon` interface that the client reads the addon through: every member of `BridgeAddon` exists in the
// generated declarations with arguments and a result that the interface accepts.

import type * as Generated from "../../bridge/index.js";
import type { BridgeAddon } from "../../perennial/src/engine/bridge.ts";

export function generatedDeclarationsServeBridgeAddon(generated: typeof Generated): BridgeAddon {
  return generated;
}
