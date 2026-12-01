// expect: TS2345 at 15
// `resend` takes only `ENQUEUE_FAILED` and `RELEASE_LINE_NOT_YET_ADVANCED`; `IDEMPOTENCY_KEY_CONFLICT` is not retryable.

import { defineTask, type Horsies } from "../../../horsies/src/index.ts";
import { h } from "../../../horsies/src/wire/public.ts";

declare const app: Horsies;

const report = defineTask({ name: "report", input: {}, output: h.null() });

export async function send(): Promise<void> {
  const sent = await app.send(report, {});

  if (!sent.ok && sent.error.code === "IDEMPOTENCY_KEY_CONFLICT") {
    void (await app.resend(sent.error));
  }
}
