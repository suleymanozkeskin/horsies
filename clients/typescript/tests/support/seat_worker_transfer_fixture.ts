// Seat worker fixture that intercepts `parentPort.postMessage` to record whether `transferList`
// carries the output ArrayBuffer on result replies (TS-V6 worker side).

import { parentPort } from "node:worker_threads";

import { Definitions, Duration, Retention, Retry, defineTask, h, implement, ok } from "../../horsies/src/index.ts";
import { serveSeatWorker } from "../../horsies/src/engine/seat_worker.ts";

const ECHO_BIG = defineTask({
  name: "echo_big",
  input: h.string(),
  output: h.string(),
  execution: "SHARED_THREAD",
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(1),
});

if (parentPort !== null) {
  const originalPost = parentPort.postMessage.bind(parentPort);

  parentPort.postMessage = ((message: Record<string, unknown>, transferList?: readonly unknown[]): void => {
    if (message["kind"] === "result") {
      const answer = message["answer"] as { readonly output?: Uint8Array } | undefined;

      const transferred =
        answer?.output !== undefined &&
        transferList !== undefined &&
        transferList.includes(answer.output.buffer);

      originalPost({ ...message, __observedTransfer: transferred }, transferList as never);

      return;
    }

    originalPost(message, transferList as never);
  }) as typeof parentPort.postMessage;
}

const definitions = Definitions({
  tasks: [implement(ECHO_BIG, (_attempt, text) => Promise.resolve(ok(text)))],
});

await serveSeatWorker({ definitions, valueCodec: undefined });
