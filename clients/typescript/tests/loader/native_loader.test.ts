// The loader of the native addon: the platform lookup, the C library check, the dev addon path, the kept load and the
// open steps of the platform package. Needs no addon: every case opens a file that does not exist or reads no file.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { describe, it } from "node:test";
import { pathToFileURL } from "node:url";
import { Worker } from "node:worker_threads";

import { openAddonFile, platformPackageFailure, platformPackageName } from "../../perennial/src/native/addon-file.ts";
import {
  DEV_ADDON_PATH_VARIABLE,
  devAddonPath,
  devLoadFailureText,
  devLoadOf,
  loadDevAddon,
  requireDevAddon,
} from "../../perennial/src/native/dev-addon.ts";
import { BUILD_TEXT } from "../../perennial/src/native/build_text.ts";
import type { AddonLoad } from "../../perennial/src/native/load.ts";
import { linuxLibc, loadedFrom, nativePlatform, withHostAdvice } from "../../perennial/src/native/load.ts";
import { openPlatformPackage } from "../../perennial/src/native/platform-open/node.ts";

const LOAD_MODULE_URL = pathToFileURL(new URL("../../perennial/src/native/load.ts", import.meta.url).pathname).href;

const read = (text: string) => ({ kind: "read", text }) as const;
const mapLine = (file: string) => `7f0000000000-7f0000100000 r-xp 00000000 08:01 1234 ${file}`;

describe("the platform of a host", () => {
  it("gives darwin-arm64 for macOS on arm64 and refuses macOS on x64", () => {
    assert.deepEqual(nativePlatform({ kind: "darwin", arch: "arm64" }), { kind: "supported", platform: "darwin-arm64" });
    assert.deepEqual(nativePlatform({ kind: "darwin", arch: "x64" }), { kind: "unsupported", host: "darwin-x64" });
  });

  it("gives the gnu package for Linux with glibc and the musl package for Linux with musl, on arm64 and on x64", () => {
    const platform = (arch: NodeJS.Architecture, libc: "glibc" | "musl") => nativePlatform({ kind: "linux", arch, libc });

    assert.deepEqual(platform("x64", "glibc"), { kind: "supported", platform: "linux-x64-gnu" });
    assert.deepEqual(platform("arm64", "glibc"), { kind: "supported", platform: "linux-arm64-gnu" });
    assert.deepEqual(platform("x64", "musl"), { kind: "supported", platform: "linux-x64-musl" });
    assert.deepEqual(platform("arm64", "musl"), { kind: "supported", platform: "linux-arm64-musl" });
  });

  it("refuses Linux when the C library is undetected, a Linux CPU with no package, and another operating system", () => {
    assert.deepEqual(nativePlatform({ kind: "linux", arch: "x64", libc: "undetected" }), { kind: "unsupported", host: "linux-x64-undetected" });
    assert.deepEqual(nativePlatform({ kind: "linux", arch: "ia32", libc: "glibc" }), { kind: "unsupported", host: "linux-ia32-glibc" });
    assert.deepEqual(nativePlatform({ kind: "other", platform: "win32", arch: "x64" }), { kind: "unsupported", host: "win32-x64" });
  });

  it("names the platform package with the napi package name and the platform", () => {
    assert.equal(platformPackageName("darwin-arm64"), "perennial-engine-darwin-arm64");
    assert.equal(platformPackageName("linux-x64-musl"), "perennial-engine-linux-x64-musl");
  });
});

describe("the C library of a Linux process", () => {
  it("gives glibc when libc.so.6 is mapped, and when the versioned library of glibc 2.28 or 2.31 is mapped", () => {
    assert.equal(linuxLibc(read(mapLine("/usr/lib/x86_64-linux-gnu/libc.so.6"))), "glibc");
    assert.equal(linuxLibc(read(mapLine("/lib/x86_64-linux-gnu/libc-2.28.so"))), "glibc");
    assert.equal(linuxLibc(read(mapLine("/lib/x86_64-linux-gnu/libc-2.31.so"))), "glibc");
  });

  it("gives musl when the musl loader is mapped", () => {
    assert.equal(linuxLibc(read(mapLine("/lib/ld-musl-x86_64.so.1"))), "musl");
    assert.equal(linuxLibc(read(mapLine("/usr/lib/libc.musl-aarch64.so.1"))), "musl");
  });

  it("gives undetected when both libraries are mapped, neither is mapped, or the map could not be read", () => {
    const both = `${mapLine("/lib/ld-musl-x86_64.so.1")}\n${mapLine("/usr/lib/libc.so.6")}`;

    assert.equal(linuxLibc(read(both)), "undetected");
    assert.equal(linuxLibc(read(mapLine("/usr/lib/libm.so.6"))), "undetected");
    assert.equal(linuxLibc({ kind: "readFailed", cause: "EACCES" }), "undetected");
  });

  it("does not count a file that only starts like the versioned library as glibc", () => {
    assert.equal(linuxLibc(read(mapLine("/lib/libc-2.28.so.bak"))), "undetected");
    assert.equal(linuxLibc(read(mapLine("/lib/libc-2.x.so"))), "undetected");
  });
});

describe("the open of an addon file", () => {
  it("is loaded from its source when the file opened, and loadFailed with its source and cause when it did not", () => {
    const source = { kind: "devBuild", path: "/x.node" } as const;

    const exports = { buildText: (): string => BUILD_TEXT };

    assert.deepEqual(loadedFrom(source, { kind: "opened", exports }), { kind: "loaded", exports, source });
    assert.deepEqual(loadedFrom(source, { kind: "openFailed", cause: "no such file" }), { kind: "loadFailed", source, cause: "no such file" });
  });

  it("is loadFailed for an addon of another build and for an addon with no build text, with a cause that names both", () => {
    const source = { kind: "platformPackage", packageName: "perennial-engine-linux-x64-gnu" } as const;
    const another = loadedFrom(source, { kind: "opened", exports: { buildText: () => "0.9.0 of another source" } });
    const none = loadedFrom(source, { kind: "opened", exports: {} });

    assert.ok(another.kind === "loadFailed" && none.kind === "loadFailed");
    assert.ok(another.cause.includes("the build \"0.9.0 of another source\"") && another.cause.includes(JSON.stringify(BUILD_TEXT)), another.cause);
    assert.ok(none.cause.includes("no build text") && none.cause.includes(JSON.stringify(BUILD_TEXT)), none.cause);
  });

  it("fails for a file that does not exist, with a cause that names the path", () => {
    const opened = openAddonFile("/no/such/dir/perennial.node");

    assert.equal(opened.kind, "openFailed");
    assert.match(opened.kind === "openFailed" ? opened.cause : "", /\/no\/such\/dir\/perennial\.node/);
  });

  it("fails for a platform package that is not installed, with a cause that names the package", () => {
    const opened = openPlatformPackage("linux-arm64-musl");

    assert.ok(opened.kind === "notInstalled", opened.kind);
    assert.match(opened.cause, /perennial-engine-linux-arm64-musl/);
  });

  it("is notInstalled for a package that the runtime does not find or that a compiled program does not hold, and openFailed for every other error", () => {
    const name = "perennial-engine-linux-x64-musl";
    const notFound = Object.assign(new Error(`Cannot find module '${name}'`), { code: "MODULE_NOT_FOUND" });
    const notOpened = Object.assign(new Error("initial-exec TLS resolves to dynamic definition"), { code: "ERR_DLOPEN_FAILED" });

    assert.equal(platformPackageFailure(name, notFound).kind, "notInstalled");
    assert.equal(platformPackageFailure(name, new Error(`Cannot require module ${name}`)).kind, "notInstalled");
    assert.deepEqual(platformPackageFailure(name, notOpened), { kind: "openFailed", cause: notOpened.message });
  });

  it("names the glibc images for a musl package that is not installed, and gives every other cause as it is", () => {
    const missing = { kind: "notInstalled", cause: "Cannot find module 'x'" } as const;
    const broken = { kind: "openFailed", cause: "the file is cut" } as const;

    for (const platform of ["linux-x64-musl", "linux-arm64-musl"] as const) {
      const advised = withHostAdvice(platform, missing);

      assert.ok(advised.kind === "openFailed");
      assert.match(advised.cause, /musl \(for example Alpine Linux\).*node:26-trixie-slim or oven\/bun:debian\. Cannot find module 'x'$/u);
      assert.deepEqual(withHostAdvice(platform, broken), broken);
    }

    assert.deepEqual(withHostAdvice("linux-x64-gnu", missing), { kind: "openFailed", cause: missing.cause });
  });
});

describe("the dev addon path", () => {
  it("is notSet for an unset variable, notAbsolute for an empty value and a relative path, named for an absolute path", () => {
    assert.deepEqual(devAddonPath(undefined), { kind: "notSet" });
    assert.deepEqual(devAddonPath(""), { kind: "notAbsolute", path: "" });
    assert.deepEqual(devAddonPath("bridge/x.node"), { kind: "notAbsolute", path: "bridge/x.node" });
    assert.deepEqual(devAddonPath("/abs/x.node"), { kind: "named", path: "/abs/x.node" });
  });

  it("loads nothing for an unset variable and for a relative path", () => {
    assert.deepEqual(loadDevAddon(undefined), { kind: "pathNotSet" });
    assert.deepEqual(loadDevAddon("bridge/x.node"), { kind: "pathNotAbsolute", path: "bridge/x.node" });
  });

  it("names the variable in the text of an unset variable and of a relative path, and the path and cause of a failed load", () => {
    assert.match(devLoadFailureText({ kind: "pathNotSet" }), new RegExp(DEV_ADDON_PATH_VARIABLE));
    assert.match(devLoadFailureText({ kind: "pathNotAbsolute", path: "x.node" }), /PERENNIAL_NATIVE_ADDON_PATH must be an absolute path; it is "x\.node"/);
    assert.equal(devLoadFailureText({ kind: "loadFailed", path: "/x.node", cause: "boom" }), "the dev addon did not load from /x.node: boom");
    assert.equal(devLoadFailureText({ kind: "outsideMainThread", threadId: 3 }), "the dev addon loads only on the main thread; this is thread 3");
  });

  it("gives the kept load of the same dev build as loaded or loadFailed, and any other kept load as otherLoadKept", () => {
    const same = { kind: "devBuild", path: "/x.node" } as const;
    const loaded: AddonLoad = { kind: "loaded", exports: {}, source: same };
    const failed: AddonLoad = { kind: "loadFailed", source: same, cause: "no" };
    const otherBuild: AddonLoad = { kind: "loaded", exports: {}, source: { kind: "devBuild", path: "/y.node" } };
    const platformPackage: AddonLoad = { kind: "loadFailed", source: { kind: "platformPackage", packageName: "perennial-engine-darwin-arm64" }, cause: "no" };

    assert.deepEqual(devLoadOf("/x.node", loaded), { kind: "loaded", exports: {}, path: "/x.node" });
    assert.deepEqual(devLoadOf("/x.node", failed), { kind: "loadFailed", path: "/x.node", cause: "no" });
    assert.deepEqual(devLoadOf("/x.node", otherBuild), { kind: "otherLoadKept", kept: otherBuild });
    assert.deepEqual(devLoadOf("/x.node", platformPackage), { kind: "otherLoadKept", kept: platformPackage });
    assert.deepEqual(devLoadOf("/x.node", { kind: "platformUnsupported", host: "win32-x64" }), {
      kind: "otherLoadKept",
      kept: { kind: "platformUnsupported", host: "win32-x64" },
    });
    assert.deepEqual(devLoadOf("/x.node", { kind: "outsideMainThread", threadId: 2 }), { kind: "outsideMainThread", threadId: 2 });
  });

  it("names the source of a kept load that is not the dev build", () => {
    const kept: AddonLoad = { kind: "loaded", exports: {}, source: { kind: "platformPackage", packageName: "perennial-engine-darwin-arm64" } };

    assert.match(devLoadFailureText({ kind: "otherLoadKept", kept }), /perennial-engine-darwin-arm64/);
    assert.match(devLoadFailureText({ kind: "otherLoadKept", kept: { kind: "platformUnsupported", host: "win32-x64" } }), /win32-x64/);
  });
});

describe("requireDevAddon", () => {
  it("throws the text of an unset variable, and loads nothing", () => {
    const before = process.env[DEV_ADDON_PATH_VARIABLE];

    delete process.env[DEV_ADDON_PATH_VARIABLE];

    try {
      assert.throws(() => requireDevAddon(), { subject: "native addon", cause: devLoadFailureText({ kind: "pathNotSet" }) });
    } finally {
      if (before !== undefined) {
        process.env[DEV_ADDON_PATH_VARIABLE] = before;
      }
    }
  });
});

describe("the kept load", () => {
  it("runs the first load once and gives its outcome to every later call", () => {
    // A process of its own has an empty kept load: bun runs every test file in one process, and node does not.
    const code = `import { keptLoad } from ${JSON.stringify(LOAD_MODULE_URL)};
      let runs = 0;
      const first = keptLoad(() => { runs += 1; return { kind: "platformUnsupported", host: "first" }; });
      const second = keptLoad(() => { runs += 1; return { kind: "platformUnsupported", host: "second" }; });
      console.log(JSON.stringify({ runs, first, second }));`;

    const printed = execFileSync(process.execPath, ["--input-type=module", "-e", code], { encoding: "utf8" });
    const result = JSON.parse(printed) as { runs: number; first: AddonLoad; second: AddonLoad };

    assert.equal(result.runs, 1);
    assert.deepEqual(result.second, result.first);
    assert.deepEqual(result.first, { kind: "platformUnsupported", host: "first" });
  });

  it("the kept load runs its first load in a worker thread too, and keeps its outcome there", async () => {
    const source = `import { parentPort } from "node:worker_threads"; import { keptLoad } from ${JSON.stringify(LOAD_MODULE_URL)};
      let runs = 0;
      const first = keptLoad(() => { runs += 1; return { kind: "platformUnsupported", host: "worker-first" }; });
      const second = keptLoad(() => { runs += 1; return { kind: "platformUnsupported", host: "worker-second" }; });
      parentPort.postMessage({ first, second, runs });`;

    const worker = new Worker(source, { eval: true });

    const message = await new Promise<{ first: AddonLoad; second: AddonLoad; runs: number }>((resolve, reject) => {
      worker.once("message", resolve);
      worker.once("error", reject);
    });

    await worker.terminate();
    assert.equal(message.runs, 1);
    assert.deepEqual(message.second, message.first);
    assert.deepEqual(message.first, { kind: "platformUnsupported", host: "worker-first" });
  });
});
