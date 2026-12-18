// Preloaded by the runtime into each child of a worker, before the entry module runs: it takes the child marker out of
// `process.argv`. The entry module then sees exactly the arguments of its own command line, and a process that the
// worker did not start never takes the marker.

import { recordChildProcessState, takeChildMarker } from "./child_process_state.ts";

const state = takeChildMarker(process.argv, process.ppid);

if (state !== undefined) {
  recordChildProcessState(state);
}
