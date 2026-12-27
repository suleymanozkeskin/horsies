// A child process of `native_addon_load_failure.test.ts`: the first load of the process is a failed one, and the call
// layer takes the addon. It writes the name, the code and the message of what the call throws as one JSON line.

import { callAddon } from "../../perennial/src/native/call/callback.ts";
import { keptLoad } from "../../perennial/src/native/load.ts";

keptLoad(() => ({
  kind: "loadFailed",
  source: { kind: "devBuild", path: "/builds/perennial.node" },
  cause: "no such file",
}));

try {
  callAddon();
  process.stdout.write("no throw\n");
} catch (cause) {
  const thrown = cause as { readonly name: string; readonly code: string; readonly message: string };

  process.stdout.write(`${JSON.stringify({ name: thrown.name, code: thrown.code, message: thrown.message })}\n`);
}
