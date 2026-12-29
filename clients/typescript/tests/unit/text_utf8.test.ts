// The check for a key or a name text that UTF-8 cannot encode (a lone surrogate).

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { firstTextNotUtf8, hasLoneSurrogate } from "../../perennial/src/engine/text_utf8.ts";

describe("hasLoneSurrogate", () => {
  it("is true for a high surrogate with no pair and for a low surrogate with no pair", () => {
    assert.equal(hasLoneSurrogate("a\ud800b"), true);
    assert.equal(hasLoneSurrogate("a\udc00b"), true);
    assert.equal(hasLoneSurrogate("\ud800"), true);
  });

  it("is false for a text with a surrogate pair, with no surrogate, and for an empty text", () => {
    assert.equal(hasLoneSurrogate("caf\u00e9 \ud83d\ude00"), false);
    assert.equal(hasLoneSurrogate("plain"), false);
    assert.equal(hasLoneSurrogate(""), false);
  });
});

describe("firstTextNotUtf8", () => {
  it("names the first field whose text UTF-8 cannot encode", () => {
    const refused = firstTextNotUtf8({ key: "ok", matchKey: "a\ud800", dedupKey: "\udc00" });

    assert.equal(refused?.field, "matchKey");
    assert.match(refused?.message ?? "", /^matchKey has a character that UTF-8 cannot encode/);
  });

  it("gives nothing when every text can be encoded or is absent", () => {
    assert.equal(firstTextNotUtf8({ key: "ok", matchKey: undefined, dedupKey: null }), undefined);
  });
});
