// A run ref that names no retention (a run known by its id only) is sent with the default retention of `Definitions`
// (7 days), not with another number. The same rule holds in the Python client.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { encodeCtxRetention } from "../../horsies/src/v9/context.ts";
import { Retention } from "../../horsies/src/v9/definitions.ts";

// `Definitions.default_retention` of the spec: roadmap api/v10/model/definitions.toml.
const SPEC_DEFAULT_RETENTION_DAYS = 7;

describe("the retention of a run ref on the wire", () => {
  it("a ref that names none is sent with the default retention", () => {
    assert.deepEqual(encodeCtxRetention(undefined), { kind: "days", days: SPEC_DEFAULT_RETENTION_DAYS });
  });

  it("a ref that names a retention is sent with it", () => {
    assert.deepEqual(encodeCtxRetention(Retention.days(30)), { kind: "days", days: 30 });
    assert.deepEqual(encodeCtxRetention(Retention.forever()), { kind: "forever" });
  });
});
