// The format of the stderr lines that the bridge writes for the core log records of this process.

import type { LogFormat } from "../api/types.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import type { NativeLogFormat } from "./bridge.ts";

/** The code of `format` that the addon takes. Pure. */
function nativeLogFormatOf(format: LogFormat): NativeLogFormat {
  switch (format) {
    case "TEXT":
      return "textLogs";
    case "JSON":
      return "jsonLogs";
  }
}

/**
 * Write the stderr lines of later core log records of this process in `format`: one JSON object per line for `JSON`.
 * Loads the addon. A record that was written before the call keeps the format that was in force. Call it on the main
 * thread only: a worker-thread seat has no addon.
 */
export function applyLogFormat(format: LogFormat): void {
  unwrapSync("setLogFormat", () => getAddon().setLogFormat(nativeLogFormatOf(format)));
}
