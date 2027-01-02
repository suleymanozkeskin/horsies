// `Database.closeIdleAfter`: the wire form of an absent setting, of `IdleClose.NEVER` and of `IdleClose.after`, and the
// defect for a value that `IdleClose` did not build. No database is opened.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { serializeDatabaseConfig } from "../../perennial/src/engine/serialize.ts";
import { Duration, PerennialDefect, IdleClose } from "../../perennial/src/index.ts";

const url = "postgresql://user@127.0.0.1:55433/perennial_never_opened";

describe("Database.closeIdleAfter", () => {
  test("is 10 minutes when it is absent", () => {
    assert.deepEqual(serializeDatabaseConfig({ url })["close_idle_after"], { kind: "AFTER", wait_us: 600_000_000 });
  });

  test("goes to the core as it is given", () => {
    const after = serializeDatabaseConfig({ url, closeIdleAfter: IdleClose.after(Duration.seconds(90)) });
    const never = serializeDatabaseConfig({ url, closeIdleAfter: IdleClose.NEVER });

    assert.deepEqual(after["close_idle_after"], { kind: "AFTER", wait_us: 90_000_000 });
    assert.deepEqual(never["close_idle_after"], { kind: "NEVER" });
  });

  test("is a defect when IdleClose did not build it", () => {
    const plain = JSON.parse('{"kind":"NEVER"}');

    assert.throws(() => serializeDatabaseConfig({ url, closeIdleAfter: plain }), PerennialDefect);
  });
});
