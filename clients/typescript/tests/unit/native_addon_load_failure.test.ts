// A failed addon load inside a caller of the call layer throws its own error, `RuntimeStartFailed`, and not
// `ClientDefect`: the caller takes the addon before the call. The first load of this process is a failed one.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { callAddon } from "../../horsies/src/native/call/callback.ts";
import { keptLoad } from "../../horsies/src/native/load.ts";

keptLoad(() => ({
  kind: "loadFailed",
  source: { kind: "devBuild", path: "/builds/horsies.node" },
  cause: "no such file",
}));

describe("a failed addon load in a caller of the call layer", () => {
  test("callAddon throws RuntimeStartFailed that names the source and the cause", () => {
    assert.throws(() => callAddon(), {
      name: "RuntimeStartFailed",
      code: "RUNTIME_START_FAILED",
      message: /the native addon did not load from the dev build \/builds\/horsies\.node: no such file/u,
    });
  });
});
