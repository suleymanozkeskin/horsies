// The first import of the command: from here on `SIGTERM` ends it, until `app.serve()` listens. A child of a worker has its
// own listeners from its launcher, and it must outlive the signal: its worker decides when it ends.

import { readChildProcessState } from "../engine/child_process_state.ts";
import { endAtSigtermUntilServe } from "../engine/process_end.ts";

if (readChildProcessState() === undefined) {
  endAtSigtermUntilServe();
}
