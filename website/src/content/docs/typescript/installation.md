---
title: Installation
summary: Install the Perennial npm package on Node or Bun. The package manager selects one prebuilt native addon for the platform, so no Rust toolchain and no build step are necessary.
related: [index, quick-start/getting-started, cli]
tags: [typescript, install, npm, bun, node, platforms, native addon, bun build --compile]
---

# Installation

The package `perennial-engine` is TypeScript and JavaScript over a native addon that holds the core. The addon is prebuilt for each supported platform and ships in its own npm package. The package manager installs the one platform package that matches the host, so an install needs no Rust toolchain, no compiler and no install script.

## Requirements

| Item | Floor |
|------|-------|
| Node | 26 or later (`engines.node` is `>=26`) |
| Bun | 1.4 or later |
| TypeScript | 6.0 or later, for the published types |
| Platform | One row of [Platforms](#platforms) |
| Database | PostgreSQL 16 to 18. Older servers are refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`. A database belongs to one client: the core refuses a database that the Python client or the Rust client installed |

## Install the Package

```bash
bun add perennial-engine@~0.10.0
```

```bash
npm install perennial-engine@~0.10.0
```

The range `~0.10.0` takes each patch release of 0.10 and no other minor release. A minor release can break your code. See [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/).

The package is ES modules only. Its entry points are `perennial-engine`, and `perennial-engine/sets` for the code sets of each call. The `exports` map also exposes `perennial-engine/package.json`, and no other path. The package declares its `bin`: `perennial`, the command of [CLI Reference](/perennial/typescript/cli/).

Schemas are the `h.*` kinds of the package. The package needs no peer package for them. The package reads the optional peer package `@opentelemetry/api` when it is installed: it makes spans and producer metrics through it. The package also declares the optional peers `pg` and `postgres` for caller transactions with those drivers. A `postgres` (postgres.js) client needs a small adapter: reserve one connection and pass `{ query: (text, params) => reserved.unsafe(text, params) }`. See [Tracing Setup](/perennial/typescript/observability/tracing-setup/). See [Wire Types](/perennial/typescript/tasks/wire-types/).

## Platforms

| Host | Platform package | C library |
|------|------------------|-----------|
| Linux x86_64 | `perennial-engine-linux-x64-gnu` | glibc 2.17 or later |
| Linux arm64 | `perennial-engine-linux-arm64-gnu` | glibc 2.28 or later |
| macOS arm64 | `perennial-engine-darwin-arm64` | - |

Each platform package declares `os`, `cpu` and, on Linux, `libc`, so the package manager installs only the matching one. The packages are optional dependencies of `perennial-engine`.

These hosts have no platform package:

- Linux with musl (for example Alpine Linux). Use a glibc image, for example `node:26-trixie-slim` or `oven/bun:debian`.
- macOS on x86_64.
- Windows.

## A Host With No Platform Package

Importing `perennial-engine` loads no native code. The first call that needs the core loads the addon; `Perennial.create` is such a call, because it checks the config in the core. On a host with no platform package, that call throws `PerennialDefect` with the subject `perennial.native` and the cause:

```text
unsupported platform <host>
```

`<host>` is the platform and the CPU of the process, for example `darwin-x64` or `win32-x64`; on Linux it also names the C library, for example `linux-x64-undetected`, when the package cannot find the C library. When the platform package of the host is supported but missing or does not load, the cause is:

```text
failed to load native addon: <cause>
```

A musl host gets this cause too, and `<cause>` names the glibc images to use. Do not install `perennial-engine-linux-x64-musl` or `perennial-engine-linux-arm64-musl` by name: the registry has only an empty placeholder for these names.

## TypeScript Setup

Use a `module` or `moduleResolution` setting that reads the `exports` map: `nodenext`, `node16` or `bundler`. Set `strict` to `true`. The outcome types are unions on `kind`, and a `switch` that ends in `satisfies never` needs strict mode to hold.

```json
{
  "compilerOptions": {
    "target": "es2025",
    "module": "nodenext",
    "strict": true,
    "noEmit": true,
    "allowImportingTsExtensions": true,
    "types": ["node"]
  }
}
```

The examples of these docs import `./tasks.ts` with its extension, so `tsc` needs `allowImportingTsExtensions`, which works with `noEmit`. They use `process` of Node, so `tsc` needs the types of Node: `npm install -D typescript @types/node`. On Bun, install `@types/bun` and write `"types": ["bun"]`.

## A Single-File Program With `bun build --compile`

`bun build --compile` puts the addon of the installed platform package into the compiled file. The compiled file runs on a host that has no `node_modules` folder.

1. On a host of the target platform, install `perennial-engine` with Bun.
2. Compile the entry file of your program:

   ```bash
   bun build --compile ./src/main.ts --outfile my-app
   ```

3. Copy `my-app` to the target host and run it. The target host needs no Bun, no Node and no `node_modules`.

Build on a host of the target platform. The compiled file holds only the platform package that is installed, and the package manager installs only the package of the build host. A compiled file that holds no platform package for its host fails at the first call that needs the core, with the `PerennialDefect` of [A Host With No Platform Package](#a-host-with-no-platform-package).

A compiled executable can send, read and call the operator commands. It cannot be a worker: a worker starts each child process with the command of its own process, and a compiled executable cannot be started again as a script. `serve` refuses it. Run the worker with `perennial worker`.

On Bun, the package opens its platform package with a `require` of the package name, which the Bun bundler follows. On Node, the package finds the platform package at run time. Thus a Node single executable application, or a bundle of another bundler, does not hold the addon. For such a program, install the platform package in a `node_modules` folder that the program file can resolve.

## Threads

The main thread and each `worker_threads` isolate load the addon in their own context. An isolate of a thread seat loads it for the pure functions of a task body. The core runs in the process of the main thread. See [Execution Modes](/perennial/typescript/workers/thread-seats/).

## Next Steps

| Topic | Page |
|-------|------|
| A first app, a worker and a send | [Getting Started](/perennial/typescript/quick-start/getting-started/) |
| `Perennial.create` and the config | [App Config](/perennial/typescript/configuration/app-config/) |
| The `perennial` command | [CLI Reference](/perennial/typescript/cli/) |
