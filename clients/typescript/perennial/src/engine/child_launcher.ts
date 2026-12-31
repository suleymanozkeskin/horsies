// Preloaded by the runtime into each child of a worker, before the entry module runs: it takes the child marker out of
// `process.argv`. The entry module then sees exactly the arguments of its own command line, and a process that the
// worker did not start never takes the marker.
//
// A child tells the addon that it is a child before the module import: the first core call of the child then starts
// the runtime with the shape of a child of the core host, not with the shape of a producer process.
//
// A supervisor can send its stop signal to every process of the worker. The worker drains then, and it decides when a child
// ends. So a child has a listener that does nothing for each stop signal, from before the entry module on: the runtime ends
// a process with no listener, also after a one-time listener of the program ran.
//
// From here until the child host starts, a program that throws or ends reports its cause to the worker (`watchBoot`).

import { watchBoot } from "./child_boot_failure.ts";
import { recordChildProcessState, takeChildMarker } from "./child_process_state.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import { STOP_SIGNALS } from "./process_end.ts";

const state = takeChildMarker(process.argv, process.ppid);

if (state !== undefined) {
  recordChildProcessState(state);

  for (const signal of STOP_SIGNALS) {
    process.on(signal, () => undefined);
  }

  watchBoot(state);
  unwrapSync("markChildProcess", () => getAddon().markChildProcess());
}
