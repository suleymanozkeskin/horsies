// The entry of a real seat worker thread for a test of the seat pool: it serves the seat protocol with the task `hold`.
// The test starts it through the `startWorker` part of `createSeatRunner` and adds `workerData.fixtureMode`:
//
// - `HOLD`: the body of `hold` never returns, so the seat stays busy.
// - `RETURN`: the body returns at once.
// - `RETURN_THEN_FAIL_RESULT_POST`: the body returns at once, and the post of its result throws.

import { parentPort, workerData } from "node:worker_threads";

import { Definitions, Duration, Retention, Retry, defineTask, h, implement, ok } from "../../perennial/src/index.ts";
import { serveSeatWorker } from "../../perennial/src/engine/seat_worker.ts";

const HOLD = defineTask({
  name: "hold",
  input: h.none(),
  output: h.int(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const mode = (workerData as { readonly fixtureMode?: string }).fixtureMode;

if (mode === "RETURN_THEN_FAIL_RESULT_POST" && parentPort !== null) {
  const post = parentPort.postMessage.bind(parentPort);

  parentPort.postMessage = (message: { readonly kind?: string }): void => {
    if (message.kind === "result") {
      throw new Error("the result post of the fixture failed");
    }

    post(message);
  };
}

const definitions = Definitions({
  tasks: [implement(HOLD, () => (mode === "HOLD" ? new Promise<never>(() => undefined) : Promise.resolve(ok(1))))],
});

await serveSeatWorker({ definitions, valueCodec: undefined });
