// The generated declarations of the `upgrade` area match the hand-kept ones, function by function and method by
// method (arguments and result), and type by type.

import type * as Generated from "../../bridge/index.js";
import type { NativeUpgradeCancel, UpgradeAddon, UpgradeEnded } from "../../horsies/src/native/upgrade/addon.ts";
import type { Mutual, SameFunction } from "./mutual.ts";

export const newUpgradeCancelMatches: SameFunction<typeof Generated.newUpgradeCancel, UpgradeAddon["newUpgradeCancel"]> = true;

export const runUpgradeMatches: SameFunction<typeof Generated.runUpgrade, UpgradeAddon["runUpgrade"]> = true;

export const withdrawUpgradeMatches: SameFunction<typeof Generated.withdrawUpgrade, UpgradeAddon["withdrawUpgrade"]> = true;

// The class, method by method, and its member set: no method on one side only.
export const cancelMatches: SameFunction<Generated.UpgradeCancel["cancel"], NativeUpgradeCancel["cancel"]> = true;

export const upgradeCancelMatches: Mutual<Generated.UpgradeCancel, NativeUpgradeCancel> = true;

export const upgradeEndedMatches: Mutual<Generated.UpgradeEnded, UpgradeEnded> = true;
