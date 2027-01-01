# Perennial

The TypeScript client of Perennial, a task queue and workflow engine on PostgreSQL, for Node and Bun.

The Python client, the Rust client and this package run on one core, written in Rust. This package loads the core as a
prebuilt native addon. The behaviour and the guarantees of the core are the same in each client, with these client differences. When a stored value has a key that its type does not name, Python and TypeScript refuse the value, and Rust ignores the key unless the type sets `deny_unknown_fields`. The TypeScript client runs `SHARED_ASYNC`, `SHARED_THREAD` and `ISOLATED` task seats on Node and Bun; a workflow with `execution: "SHARED_THREAD"` is refused (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`). On a `SHARED_ASYNC` seat, a body that does not end before `cancelGrace` passes goes on (JavaScript cannot cancel a running promise). It keeps its seat until it settles or the worker kills its child process, after a cancel and after a timeout, so a retry never runs beside it.

A database belongs to one client. The core refuses a database that the Python client or the Rust client installed.

## Requirements

| Item | Floor |
|------|-------|
| Node | 26 or later |
| Bun | 1.4 or later |
| TypeScript | 6.0 or later, for the published types |
| Database | PostgreSQL 16 to 18 |

## Install

With npm:

```bash
npm install perennial-engine
```

With Bun:

```bash
bun add perennial-engine
```

Then pin the minor line in `package.json`: `"perennial-engine": "~0.10.0"`. A minor release can break your code. See [Versions and Breaking Changes](https://suleymanozkeskin.github.io/perennial/operations/versions-and-breaking-changes/).

The package is ES modules only. Its entry points are `perennial-engine` and `perennial-engine/sets`.

## Platform packages

The native addon of each platform is in its own npm package. Each platform package is an optional dependency of
`perennial-engine` and declares `os`, `cpu` and, on Linux, `libc`. The package manager installs only the package of the host.
An install runs no install script and needs no Rust toolchain.

| Host | Platform package | C library |
|------|------------------|-----------|
| Linux x86_64 | `perennial-engine-linux-x64-gnu` | glibc 2.17 or later |
| Linux arm64 | `perennial-engine-linux-arm64-gnu` | glibc 2.28 or later |
| macOS arm64 | `perennial-engine-darwin-arm64` | - |

Linux with musl (for example Alpine Linux) has no platform package in this release. Use a glibc image, for
example `node:26-trixie-slim` or `oven/bun:debian`.
macOS on x86_64 has no platform package.

## Optional peer packages

| Package | Needed for |
|---------|------------|
| `@opentelemetry/api` | the spans and the producer metrics of an app that turns on OpenTelemetry tracing |
| `pg` | a caller transaction (`app.inTransaction`) with a node-postgres client; any client with `query(text, params)` works |
| `postgres` | a caller transaction with a postgres.js client; any client with `query(text, params)` works |

A caller transaction takes any driver client that has `query(text, params)`. The package needs no driver of its own.

## Lint rule

The package `eslint-plugin-perennial` has the ESLint rule `perennial/no-dropped-result`: an expression statement that
drops the outcome of a Perennial call is an error. Its version is the version of `perennial-engine`.

## Documentation

- [Overview](https://suleymanozkeskin.github.io/perennial/typescript/)
- [Installation](https://suleymanozkeskin.github.io/perennial/typescript/installation/)
- [Getting Started](https://suleymanozkeskin.github.io/perennial/typescript/quick-start/getting-started/)
- [Wire Types](https://suleymanozkeskin.github.io/perennial/typescript/tasks/wire-types/)
- [Defining Tasks](https://suleymanozkeskin.github.io/perennial/typescript/tasks/defining-tasks/)
- [Workflow API](https://suleymanozkeskin.github.io/perennial/typescript/concepts/workflows/workflow-api/)
- [Worker Setup](https://suleymanozkeskin.github.io/perennial/typescript/workers/worker-setup/)
- [Migrating to 0.10.0](https://suleymanozkeskin.github.io/perennial/migrations/migration-to-0-10-0/) from 0.9.0: a new database
- [Migrating to 0.9.0](https://suleymanozkeskin.github.io/perennial/migrations/migration-to-0-9-0/) from 0.8.2

## Changes

See [CHANGELOG.md](https://github.com/suleymanozkeskin/perennial/blob/main/CHANGELOG.md) of the repository.

## License

MIT
