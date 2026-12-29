// Run in a process of its own: the detached failure handlers of a child, then one failure that nobody awaits, with a
// value that has no text. Prints one line when the process still runs after it.

import { installDetachedFailureHandlers } from "../../perennial/src/engine/detached_failures.ts";

installDetachedFailureHandlers();

const noText: unknown = Object.create(null);

if (process.argv[2] === "rejected") {
  void Promise.reject(noText);
} else {
  setTimeout(() => {
    throw noText;
  }, 0);
}

setTimeout(() => {
  process.stdout.write("still running\n");
  process.exit(0);
}, 200);
