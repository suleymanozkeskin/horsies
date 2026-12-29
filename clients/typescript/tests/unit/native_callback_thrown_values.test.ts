// A function of the package that throws ends the call of the core, whatever value it throws: a wait of the core with no
// bound would else last for ever. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) with the cargo feature `test-probes`.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { describe, test } from "node:test";

import { wrapNativeCallback } from "../../perennial/src/engine/bridge.ts";
import { envelopeValue } from "../../perennial/src/native/call/envelope.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { probeAddon } from "../support/callback_probe.ts";

requireDevAddon();

const WAIT = { kind: "within", millis: 2_000 } as const;
const THROW_CASE = path.resolve(import.meta.dirname, "../support/thrown_value_case.ts");

/** How the call of a wrapped `callback` ended for the core. */
async function endOf(callback: () => string | Promise<string>): Promise<string> {
  return envelopeValue(await probeAddon().probeCallback(wrapNativeCallback<string, string>(callback), "ping", WAIT)).kind;
}

/** An `Error` whose member `name` is `value`. */
function errorWith(member: "name" | "message", value: unknown): Error {
  return Object.defineProperty(new Error("planned"), member, { value });
}

describe("a call of the core into the package", () => {
  test("ends when the function throws an error whose name or message is no text", async () => {
    for (const [member, value] of [["name", 7], ["name", undefined], ["message", { detail: "x" }], ["message", undefined]] as const) {
      const thrown = errorWith(member, value);

      assert.equal(
        await endOf(() => {
          throw thrown;
        }),
        "threw",
        `${member} = ${String(value)}, thrown`,
      );
      assert.equal(await endOf(() => Promise.reject(thrown)), "threw", `${member} = ${String(value)}, rejected`);
    }
  });

  for (const form of ["thrown", "rejected"] as const) {
    test(`ends when a value with no text is ${form}, and the process goes on`, () => {
      const ended = spawnSync(process.execPath, [THROW_CASE, form], { encoding: "utf8", timeout: 30_000 });

      assert.equal(ended.status, 0, `signal=${String(ended.signal)} stderr=${ended.stderr}`);
      assert.equal(ended.stdout.trim(), "threw");
    });
  }
});
