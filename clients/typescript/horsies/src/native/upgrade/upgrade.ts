// The functions of the `upgrade` area of the addon through the call wrapper: a throw or a rejection of a call is a
// defect under the defect rule, and a thrown envelope is its error.

import { nativeValue, nativeValueAsync } from "../call/envelope.ts";
import type { CoreHandle } from "../handle/core-handle.ts";
import { upgradeAddon } from "./addon.ts";
import type { NativeUpgradeCancel, UpgradeEnded } from "./addon.ts";

/** A new cancel of one run. Pure: starts no core. */
export function newUpgradeCancel(): NativeUpgradeCancel {
  return nativeValue("newUpgradeCancel", () => upgradeAddon().newUpgradeCancel());
}

/**
 * Run `horsies upgrade` on the broker of `handle` until it ends, or until `cancel` ends it at its next safe point.
 * Starts the core of the process. Throws the `CoreError` of a core that refused the run.
 */
export async function runUpgrade(handle: CoreHandle, cancel: NativeUpgradeCancel): Promise<UpgradeEnded> {
  return nativeValueAsync("runUpgrade", () => upgradeAddon().runUpgrade(handle.native, cancel));
}

/**
 * Withdraw the advance request of the stored line on the broker of `handle`, when no run holds it. Starts the core of
 * the process. Throws the `CoreError` of a core that refused the call.
 */
export async function withdrawUpgrade(handle: CoreHandle): Promise<UpgradeEnded> {
  return nativeValueAsync("withdrawUpgrade", () => upgradeAddon().withdrawUpgrade(handle.native));
}

/** Cancel the run of `cancel` at its next safe point. Idempotent; returns at once. */
export function cancelUpgrade(cancel: NativeUpgradeCancel): void {
  nativeValue("cancel", () => cancel.cancel());
}
