// Run in a process of its own: one call of the core into a wrapped function that throws (or rejects with) a value with
// no text. Prints how the call ended for the core.

import { wrapNativeCallback } from "../../perennial/src/engine/bridge.ts";
import { envelopeValue } from "../../perennial/src/native/call/envelope.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { probeAddon } from "./callback_probe.ts";

requireDevAddon();

const form = process.argv[2];
const noText: unknown = Object.create(null);

const wrapped = wrapNativeCallback<string, string>(() => {
  if (form === "rejected") {
    return Promise.reject(noText);
  }

  throw noText;
});

const ended = envelopeValue(await probeAddon().probeCallback(wrapped, "ping", { kind: "within", millis: 2_000 }));

process.stdout.write(`${ended.kind}\n`);

process.exit(0);
