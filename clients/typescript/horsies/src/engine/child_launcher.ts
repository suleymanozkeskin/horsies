// Preloaded by the runtime into each child of a worker, before the entry module runs: it takes the child marker out of
// `process.argv`. The entry module then sees exactly the arguments of its own command line, and a process that the
// worker did not start never takes the marker.
//
// A child tells the addon that it is a child before the module import: the first core call of the child then starts
// the runtime with the shape of a child of the core host, not with the shape of a producer process.

import { recordChildProcessState, takeChildMarker } from "./child_process_state.ts";
import { getAddon, unwrapSync } from "./bridge.ts";

const state = takeChildMarker(process.argv, process.ppid);

if (state !== undefined) {
  recordChildProcessState(state);
  unwrapSync("markChildProcess", () => getAddon().markChildProcess());
}
