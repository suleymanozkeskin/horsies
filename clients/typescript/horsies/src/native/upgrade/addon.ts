// The functions of the `upgrade` area of the addon, their records, and the accessor.
//
// - `newUpgradeCancel` is pure: it starts no core. It gives the cancel of one run, which the stop signals of the
//   command trigger while the run waits.
// - `runUpgrade` is a service run on the core's process runtime: it starts the core of the process, connects the
//   handle's broker and runs the core operation of `horsies upgrade` until it ends.
// - `withdrawUpgrade` is a service run of the same kind for `horsies upgrade --withdraw`: one read of the stored line
//   and, for an advance request that no run holds, its withdraw. It has no cancel.

import { requireAddon } from "../call/addon.ts";
import type { NativeEnvelope } from "../call/envelope.ts";
import type { NativeCoreHandle } from "../handle/addon.ts";

/** The cancel of one `horsies upgrade` run. */
export interface NativeUpgradeCancel {
  /**
   * Cancel the run at its next safe point (before a write, during a wait); an install that started runs to its end.
   * Idempotent; returns at once. A cancel before the run ends the run at its first safe point.
   */
  cancel(): NativeEnvelope<undefined>;
}

/**
 * How a run ended, as the core reports it for every client:
 * - `done`: the database is at this build's release line (`SETTLED`, `FIRST_LINE_SETTLED`, `ALREADY_SETTLED`), or the
 *   withdraw took back an advance request (`WITHDRAWN`); the text is for stdout;
 * - `refused`: the run did not settle this build's line; the text names what stays, and is for stderr.
 */
export type UpgradeEnded =
  | { readonly kind: "done"; readonly outcome: string; readonly text: string }
  | { readonly kind: "refused"; readonly outcome: string; readonly text: string };

/** The functions of the `upgrade` area. */
export interface UpgradeAddon {
  newUpgradeCancel(): NativeEnvelope<NativeUpgradeCancel>;
  runUpgrade(handle: NativeCoreHandle, cancel: NativeUpgradeCancel): Promise<NativeEnvelope<UpgradeEnded>>;
  withdrawUpgrade(handle: NativeCoreHandle): Promise<NativeEnvelope<UpgradeEnded>>;
}

/** The `upgrade` functions of the addon. Throws as `requireAddon` does. */
export function upgradeAddon(): UpgradeAddon {
  // SAFETY: the addon registers these functions with these signatures; the declaration test of
  // this area compares this interface with the declarations that the native build writes.
  return requireAddon() as UpgradeAddon;
}
