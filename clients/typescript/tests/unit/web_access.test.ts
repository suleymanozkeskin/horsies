// Who reaches the web UI: each `WebAccess`, each level of a rule, and each refused mount. No database: the page needs none,
// and a command that may run answers `INTENT_HEADER_MISSING` before it connects.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { Definitions, Perennial, WebAccess, err, ok } from "../../perennial/src/index.ts";
import type { Ok, WebAccessLevel, WebAccessRequest, WebUi } from "../../perennial/src/index.ts";
import { headersByLowerName } from "../../perennial/src/engine/web_access.ts";

const COMMAND = "/api/queues/reports/pause";
const LOCALHOST = { Host: "localhost:8000" };

function ops() {
  const created = Perennial.create(Definitions({ tasks: [], workflows: [] }), {
    database: { url: "postgresql://u@127.0.0.1:1/never_reached" },
  });

  assert.ok(created.kind === "OK", JSON.stringify(created));

  return created.value.ops;
}

/** The status and the code of the answer: no text for a 200, and "a page" for a refusal that a person reads. */
async function call(web: WebUi, method: string, path: string, headers: Readonly<Record<string, string>> = {}) {
  const answer = await web.handle({ method, path, headers: new Map(Object.entries(headers)), body: new TextEncoder().encode("{}") });
  const text = new TextDecoder().decode(answer.body);

  if (answer.status === 200) {
    return [answer.status, ""];
  }

  if (text.startsWith("<!doctype html>")) {
    return [answer.status, "a page"];
  }

  // SAFETY: each other refusal of the core is a JSON object with a `code`.
  return [answer.status, (JSON.parse(text) as { readonly code: string }).code];
}

describe("an open mount", () => {
  it("serves its hosts and refuses another host and none", async () => {
    const web = ops().webUi({ access: WebAccess.openToEveryCaller({ hosts: ["localhost"] }), allowCommands: true });

    assert.deepEqual(await call(web, "GET", "/", LOCALHOST), [200, ""]);
    assert.deepEqual(await call(web, "GET", "/", { ":authority": "localhost" }), [200, ""]);
    assert.deepEqual(await call(web, "POST", COMMAND, LOCALHOST), [403, "INTENT_HEADER_MISSING"]);

    for (const foreign of [{ host: "rebind.attacker.example:8000" }, { ...LOCALHOST, host: "rebind.attacker.example" }, {}]) {
      for (const [method, path, code] of [["GET", "/", "a page"], ["GET", "/api/tasks", "HOST_NOT_SERVED"], ["POST", COMMAND, "HOST_NOT_SERVED"]] as const) {
        assert.deepEqual(await call(web, method, path, foreign), [421, code], `${path} ${JSON.stringify(foreign)}`);
      }
    }
  });

  for (const [hosts, text] of [
    [[], /the list of hosts is empty/],
    [["localhost:8000"], /is no host name/],
    [["*"], /is no host name/],
  ] as const) {
    it(`is refused where it is made for the hosts ${JSON.stringify(hosts)}`, () => {
      assert.throws(() => ops().webUi({ access: WebAccess.openToEveryCaller({ hosts }), allowCommands: false }), text);
    });
  }
});

describe("a rule", () => {
  for (const [level, allowCommands, code] of [
    ["NO_ACCESS", true, "NOT_AUTHORIZED"],
    ["VIEW", true, "NOT_AUTHORIZED"],
    ["VIEW_AND_COMMAND", false, "NOT_AUTHORIZED"],
    ["VIEW_AND_COMMAND", true, "INTENT_HEADER_MISSING"],
  ] as const) {
    it(`that answers ${level} with allowCommands ${String(allowCommands)} gives a command ${code}`, async () => {
      const web = ops().webUi({ access: WebAccess.checkedBy(async () => ok(level)), allowCommands });

      assert.deepEqual(await call(web, "POST", COMMAND), [403, code]);
    });
  }

  it("sees each read and command and not the page", async () => {
    const asked: WebAccessRequest[] = [];

    const access = WebAccess.checkedBy(async (request) => {
      asked.push(request);

      return ok("NO_ACCESS");
    });

    const web = ops().webUi({ access, allowCommands: true });

    assert.deepEqual(await call(web, "GET", "/"), [200, ""]);
    assert.deepEqual(asked, []);
    assert.deepEqual(await call(web, "GET", "/api/tasks?size=1", { Authorization: "Bearer a" }), [403, "NOT_AUTHORIZED"]);
    assert.deepEqual(asked, [{ method: "GET", path: "/api/tasks", headers: new Map([["authorization", "Bearer a"]]) }]);
  });

  it("that throws or answers no level gives the caller nothing", async () => {
    const failing = WebAccess.checkedBy(async () => {
      throw new Error("the session store is down");
    });

    await assert.rejects(call(ops().webUi({ access: failing, allowCommands: true }), "GET", "/api/tasks"), /the session store is down/);

    for (const answer of [true, "VIEW", undefined, null, ok(true), err("the session store is down"), err(null), err(undefined), err({}), err({ cause: 5 }), { kind: "ERR" }]) {
      // SAFETY: a program with no type check can answer any value.
      const other = WebAccess.checkedBy(async () => answer as unknown as Ok<WebAccessLevel>);

      await assert.rejects(call(ops().webUi({ access: other, allowCommands: true }), "GET", "/api/tasks"), /it answers ok\(level\) or err/);
    }
  });

  it("that fails answers 503 on each guarded route and keeps its cause from the caller", async () => {
    const access = WebAccess.checkedBy(async () => err({ cause: "the session store is down" }));
    const web = ops().webUi({ access, allowCommands: true });

    assert.deepEqual(await call(web, "GET", "/"), [200, ""], "the page asks no rule");

    for (const [method, path] of [["GET", "/api/meta"], ["GET", "/api/tasks"], ["GET", "/metrics"], ["POST", COMMAND]] as const) {
      assert.deepEqual(await call(web, method, path), [503, "ACCESS_RULE_FAILED"], path);
    }

    const answer = await web.handle({ method: "GET", path: "/api/tasks", headers: new Map(), body: new Uint8Array(0) });

    assert.doesNotMatch(new TextDecoder().decode(answer.body), /session store/);
  });
});

describe("the headers of every answer", () => {
  it("are on the answer to a body over the limit", async () => {
    const web = ops().webUi({ access: WebAccess.openToEveryCaller({ hosts: ["localhost"] }), allowCommands: true });
    const answer = await web.handle({ method: "POST", path: COMMAND, headers: new Map(), body: new Uint8Array(1024 * 1024 + 1) });

    assert.equal(answer.status, 413);
    assert.equal(answer.headers.get("cache-control"), "no-store");
    assert.match(answer.headers.get("content-security-policy") ?? "", /frame-ancestors 'self'/);
  });
});

describe("a style sheet that the policy of the page cannot allow", () => {
  for (const styleSheetUrl of ["http://[::1]/x.css", "http://user@cdn.example/x.css", " /x.css", "http:\\\\cdn.example/x.css"]) {
    it(`is refused where the mount is made: ${styleSheetUrl}`, () => {
      const access = WebAccess.openToEveryCaller({ hosts: ["localhost"] });

      assert.throws(() => ops().webUi({ access, allowCommands: false, styleSheetUrl }), /styleSheetUrl: the style sheet URL/);
    });
  }
});

describe("a value of a program with no type check", () => {
  for (const rule of [undefined, null, "VIEW"]) {
    it(`is refused as a rule: ${String(rule)}`, () => {
      // SAFETY: a program with no type check can give any value.
      assert.throws(() => WebAccess.checkedBy(rule as unknown as () => Promise<Ok<WebAccessLevel>>), /it is an async function/);
    });
  }

  for (const options of [undefined, {}, { hosts: "localhost" }, { hosts: ["localhost", 1] }]) {
    it(`is refused as the hosts: ${JSON.stringify(options)}`, () => {
      // SAFETY: a program with no type check can give any value.
      assert.throws(() => WebAccess.openToEveryCaller(options as unknown as { readonly hosts: readonly string[] }), /it is a list of host names/);
    });
  }
});

describe("a mount", () => {
  it("with no access or with another value is refused where it is made", () => {
    for (const options of [{ allowCommands: false }, { access: true, allowCommands: false }]) {
      // SAFETY: a program with no type check can give any options.
      assert.throws(() => ops().webUi(options as unknown as Parameters<ReturnType<typeof ops>["webUi"]>[0]), /access: expected WebAccess/);
    }
  });
});

describe("the headers of a request", () => {
  it("have lower-case names, and the values of a repeated name are joined", () => {
    const headers = headersByLowerName(new Map([["Host", "localhost"], ["Cookie", "a=1"], ["cookie", "b=2"], ["HOST", "other.example"]]));

    assert.deepEqual(headers, new Map([["host", "localhost, other.example"], ["cookie", "a=1; b=2"]]));
  });
});
