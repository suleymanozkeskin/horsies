// The local registry of the install checks: the index, the package documents, the request paths and the answers.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

import { answerOf, packumentOf, registryEntriesOf, requestTargetOf, uplinkAnswerOf } from "./registry.ts";

const ENTRY = {
  name: "perennial-engine-linux-x64-gnu",
  version: "0.8.1",
  filename: "perennial-engine-linux-x64-gnu-0.8.1.tgz",
  integrity: "sha512-abc",
  shasum: "0123",
  files: ["package.json"],
  manifest: { name: "perennial-engine-linux-x64-gnu", version: "0.8.1", os: ["linux"], cpu: ["x64"], libc: ["glibc"] },
};

describe("registryEntriesOf", () => {
  test("reads the entries of the index", () => {
    const read = registryEntriesOf([ENTRY]);

    assert.ok(read.ok);
    assert.equal(read.value[0]?.filename, ENTRY.filename);
  });

  test("NotAList, EntryForm and RepeatedName", () => {
    assert.deepEqual(registryEntriesOf({}), { ok: false, error: { kind: "NotAList" } });
    assert.deepEqual(registryEntriesOf([{ ...ENTRY, shasum: 1 }]), { ok: false, error: { kind: "EntryForm", index: 0 } });
    assert.deepEqual(registryEntriesOf([ENTRY, ENTRY]), { ok: false, error: { kind: "RepeatedName", name: ENTRY.name } });
  });

  test("TooManyTarballs above the bound", () => {
    const entries = Array.from({ length: 33 }, (_, index) => ({ ...ENTRY, name: `package-${index}` }));

    assert.deepEqual(registryEntriesOf(entries), { ok: false, error: { kind: "TooManyTarballs", count: 33, bound: 32 } });
  });
});

describe("packumentOf", () => {
  test("is the package document of the npm registry, with the manifest and the dist of the tarball", () => {
    const read = registryEntriesOf([ENTRY]);

    assert.ok(read.ok && read.value[0] !== undefined);
    assert.deepEqual(packumentOf(read.value[0], "http://127.0.0.1:4873"), {
      name: ENTRY.name,
      "dist-tags": { latest: "0.8.1" },
      versions: {
        "0.8.1": {
          ...ENTRY.manifest,
          _id: "perennial-engine-linux-x64-gnu@0.8.1",
          dist: {
            tarball: "http://127.0.0.1:4873/-/tarballs/perennial-engine-linux-x64-gnu-0.8.1.tgz",
            integrity: "sha512-abc",
            shasum: "0123",
          },
        },
      },
    });
  });
});

describe("requestTargetOf", () => {
  test("a scoped name with an encoded or a plain slash, and a plain name", () => {
    assert.deepEqual(requestTargetOf("/@types%2fnode"), { kind: "packument", name: "@types/node" });
    assert.deepEqual(requestTargetOf("/perennial-engine-linux-x64-gnu"), { kind: "packument", name: "perennial-engine-linux-x64-gnu" });
    assert.deepEqual(requestTargetOf("/perennial-engine?write=true"), { kind: "packument", name: "perennial-engine" });
  });

  test("a tarball path", () => {
    assert.deepEqual(requestTargetOf("/-/tarballs/perennial-engine-0.8.1.tgz"), { kind: "tarball", filename: "perennial-engine-0.8.1.tgz" });
  });

  test("any other path is unknown", () => {
    assert.deepEqual(requestTargetOf("/-/tarballs/../index.json"), { kind: "unknown" });
    assert.deepEqual(requestTargetOf("/-/npm/v1/security/advisories/bulk"), { kind: "unknown" });
    assert.deepEqual(requestTargetOf("/%E0%A4%A"), { kind: "unknown" });
  });
});

describe("answerOf", () => {
  const packuments = new Map([["perennial-engine", '{"name":"perennial-engine"}']]);
  const tarballs = new Map([["perennial-engine-0.8.1.tgz", new Uint8Array([1, 2])]]);

  test("a known package document and a known tarball", () => {
    assert.deepEqual(answerOf({ kind: "packument", name: "perennial-engine" }, packuments, tarballs), {
      status: 200,
      contentType: "application/json",
      body: '{"name":"perennial-engine"}',
    });

    assert.equal(answerOf({ kind: "tarball", filename: "perennial-engine-0.8.1.tgz" }, packuments, tarballs).status, 200);
  });

  test("an unknown name, an unknown tarball and an unknown path are 404", () => {
    assert.equal(answerOf({ kind: "packument", name: "left-pad" }, packuments, tarballs).status, 404);
    assert.equal(answerOf({ kind: "tarball", filename: "other.tgz" }, packuments, tarballs).status, 404);
    assert.equal(answerOf({ kind: "unknown" }, packuments, tarballs).status, 404);
  });
});

describe("uplinkAnswerOf", () => {
  /** An uplink registry on a free port that answers `/acorn` and nothing else; the URL of its folder. Effects: listens. */
  async function withUplink(run: (url: string) => Promise<void>): Promise<void> {
    const server = createServer((request, response) => {
      if (request.url === "/acorn") {
        response.writeHead(200, { "content-type": "application/json" }).end('{"name":"acorn"}');
      } else {
        response.writeHead(404).end();
      }
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

    try {
      await run(`http://127.0.0.1:${(server.address() as AddressInfo).port}/`);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }

  test("passes on the answer of the uplink for a name that the tarballs do not hold", async () => {
    await withUplink(async (url) => {
      const answer = await uplinkAnswerOf(url, "/acorn");

      assert.equal(answer.status, 200);
      assert.equal(answer.contentType, "application/json");
      assert.equal(new TextDecoder().decode(answer.body as Uint8Array), '{"name":"acorn"}');
    });
  });

  test("a path that the uplink does not know is 404", async () => {
    await withUplink(async (url) => {
      assert.equal((await uplinkAnswerOf(url, "/left-pad")).status, 404);
    });
  });

  test("an uplink that does not answer is 404", async () => {
    assert.equal((await uplinkAnswerOf("http://127.0.0.1:1/", "/acorn")).status, 404);
  });
});
