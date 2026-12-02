// expect: TS2345 at 15
// `resend` does not take `RELEASE_LINE_SUPERSEDED`: an advance away from the release line of this build is migrating.

import { defineTask, type Horsies } from "../../../horsies/src/index.ts";
import { h } from "../../../horsies/src/wire/public.ts";

declare const app: Horsies;

const report = defineTask({ name: "report", input: {}, output: h.null() });

export async function send(): Promise<void> {
  const sent = await app.send(report, {});

  if (!sent.ok && sent.error.code === "RELEASE_LINE_SUPERSEDED") {
    void (await app.resend(sent.error));
  }
}
