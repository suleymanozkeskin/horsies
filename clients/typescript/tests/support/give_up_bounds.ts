/** The `giveUpAfter` bounds of tests whose calls get no answer: each is the shortest that still shows the case. The core
 * reads the bound only after a try failed, so a slow call that gets its answer does not meet it. */

import { Duration } from "../../perennial/src/index.ts";

/** For a handle whose database URL names a port with no listener. Each try is refused at once, so the first refusal
 * comes long before this bound; the bound only ends the retries. */
export const CLOSED_PORT_GIVE_UP = Duration.milliseconds(100);

/** For a runtime on a real database that loses every reply of a call: the call commits at its first try and ends when
 * the bound passes. */
export const LOST_REPLY_GIVE_UP = Duration.milliseconds(300);

/** For a runtime that also repairs a reply that is lost once: the repair runs only when the first try ends inside the
 * bound, so a slow machine needs more time here. */
export const REPAIR_GIVE_UP = Duration.seconds(1);

/** The bound that a test chooses for its handle or its runtime. With no `giveUpAfter` the default bound applies. */
export type GiveUpSettings = { readonly giveUpAfter?: Duration };

/** The handle or the runtime has the default bound of the client. */
export const DEFAULT_GIVE_UP_SETTINGS: GiveUpSettings = {};
