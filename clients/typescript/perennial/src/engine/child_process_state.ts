// What a child process of a worker knows about itself. The launcher (`child_launcher.ts`) takes the child marker out
// of `process.argv` before the entry module runs and keeps it here, so the program sees only its own arguments.

import { CHILD_MODE_FLAG } from "./child_flag.ts";

/** The facts that the worker gave a child: the descriptor of its socket and the pid of the worker. */
export interface ChildProcessState {
  readonly socketFd: number;
  readonly workerPid: number;
}

const STATE_KEY = Symbol.for("perennial.childProcessState");

/** The number of arguments that the core puts after the marker: the socket descriptor and the worker pid. */
const MARKER_ARGUMENT_COUNT = 2;

/** The marker at the end of `argv` as a state, or `undefined` when `argv` ends with no complete marker. Pure. */
export function childMarkerAtEnd(argv: readonly string[]): ChildProcessState | undefined {
  const markerIndex = argv.length - MARKER_ARGUMENT_COUNT - 1;

  if (markerIndex < 0 || argv[markerIndex] !== CHILD_MODE_FLAG) {
    return undefined;
  }

  const socketFd = Number(argv[markerIndex + 1]);
  const workerPid = Number(argv[markerIndex + 2]);

  if (!Number.isSafeInteger(socketFd) || socketFd < 0 || !Number.isSafeInteger(workerPid) || workerPid <= 0) {
    return undefined;
  }

  return { socketFd, workerPid };
}

/**
 * Takes the child marker out of `argv` and returns it, when the marker is at the end and the process was started by the
 * worker that the marker names (`parentPid`). A marker of another parent stays in `argv`: the process is not a child.
 * Changes `argv`.
 */
export function takeChildMarker(argv: string[], parentPid: number): ChildProcessState | undefined {
  const state = childMarkerAtEnd(argv);

  if (state === undefined || state.workerPid !== parentPid) {
    return undefined;
  }

  argv.splice(argv.length - MARKER_ARGUMENT_COUNT - 1, MARKER_ARGUMENT_COUNT + 1);

  return state;
}

/** Records the state of this process as a child. */
export function recordChildProcessState(state: ChildProcessState): void {
  Object.defineProperty(globalThis, STATE_KEY, { value: state, enumerable: false, configurable: false });
}

/** The state of this process as a child, or `undefined` when it is not a child. Pure. */
export function readChildProcessState(): ChildProcessState | undefined {
  // SAFETY: only `recordChildProcessState` defines this key, with a `ChildProcessState`.
  return (globalThis as unknown as Record<symbol, ChildProcessState | undefined>)[STATE_KEY];
}
