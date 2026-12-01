// The stop signals of a service command (the worker), and of `upgrade`: the first `SIGTERM` or `SIGINT` asks the
// service to stop once (or cancels the upgrade run once); each later signal is written to stderr and does nothing
// more. The handlers stay installed until the process ends
// (`cli.run` ends it after the log wait), so the default action of a later signal (the end of the process by the
// signal) does not run while the service drains or while the last log records go out, as in the Rust client. The
// addon installs no signal handler: the runtime of this process owns the signals.

import { unreachable } from "../native/call/never.ts";

/** A signal that stops a service command. */
export type StopSignalName = "SIGINT" | "SIGTERM";

/** The stop signals, in the order the handlers are installed. */
const STOP_SIGNALS: readonly StopSignalName[] = ["SIGTERM", "SIGINT"];

/** Where the handlers of the stop signals go: the process, or a fake in a test. */
export interface SignalSource {
  on(signal: StopSignalName, listener: () => void): void;
}

/** The signals of this process. */
export function processSignals(): SignalSource {
  return {
    on: (signal, listener) => {
      process.on(signal, listener);
    },
  };
}

/** Whether a stop was asked for. */
type StopState = { readonly kind: "waiting" } | { readonly kind: "stopAsked"; readonly signal: StopSignalName };

/** The lines of the signals of one command: the first signal, and a later one after the first. */
type SignalLines = {
  first(signal: StopSignalName): string;
  later(signal: StopSignalName, first: StopSignalName): string;
};

/**
 * Call `requestStop` at the first stop signal of `source`, and write one line for each signal to `writeLine`. The
 * handlers stay until the process ends. `command` names the command in the lines.
 */
export function stopOnSignals(
  source: SignalSource,
  command: string,
  requestStop: () => void,
  writeLine: (line: string) => void,
): void {
  onStopSignals(source, requestStop, writeLine, {
    first: (signal) => `horsies ${command}: ${signal} received; stopping after the drain`,
    later: (signal, first) => `horsies ${command}: ${signal} received; the stop asked by ${first} goes on`,
  });
}

/**
 * Call `cancel` at the first stop signal of `source`, and write one line for each signal to `writeLine`: the run ends
 * at its next safe point, and a later signal changes nothing. The handlers stay until the process ends. `command`
 * names the command in the lines.
 */
export function cancelOnSignals(
  source: SignalSource,
  command: string,
  cancel: () => void,
  writeLine: (line: string) => void,
): void {
  onStopSignals(source, cancel, writeLine, {
    first: (signal) => `horsies ${command}: ${signal} received; the run ends at its next safe point`,
    later: (signal, first) => `horsies ${command}: ${signal} received; the cancel asked by ${first} goes on`,
  });
}

/** Call `request` at the first stop signal of `source`; write the line of `lines` for each signal. */
function onStopSignals(source: SignalSource, request: () => void, writeLine: (line: string) => void, lines: SignalLines): void {
  let state: StopState = { kind: "waiting" };

  for (const signal of STOP_SIGNALS) {
    const listener = (): void => {
      switch (state.kind) {
        case "waiting":
          state = { kind: "stopAsked", signal };
          writeLine(lines.first(signal));
          request();

          return;
        case "stopAsked":
          writeLine(lines.later(signal, state.signal));

          return;
        default:
          unreachable(state);
      }
    };

    source.on(signal, listener);
  }
}
