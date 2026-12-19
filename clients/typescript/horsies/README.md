# horsies

The TypeScript client of horsies, a task queue and workflow engine on PostgreSQL, for Node and Bun.

The Python client, the Rust client and this package run on one core, written in Rust. This package loads the core as a
prebuilt native addon. The behaviour and the guarantees of the core are the same in each client, with these client differences. Every client refuses an unknown task parameter. Inside a nested value that a task reads, Python ignores an unknown key unless the model sets `extra='forbid'`, Rust ignores it unless the type sets `deny_unknown_fields`, and TypeScript refuses it. The TypeScript client runs `SHARED_ASYNC`, `SHARED_THREAD` and `ISOLATED` task seats on Node and Bun; a workflow with `execution: "SHARED_THREAD"` is refused (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`).

A database belongs to one client. The core refuses a database that the Python client or the Rust client installed.

## Requirements

| Item | Floor |
|------|-------|
| Node | 26 or later |
| Bun | 1.4 or later |
| TypeScript | 6.0 or later, for the published types |
| Database | PostgreSQL 14 or later |

## Install

With npm:

```bash
npm install horsies
```

With Bun:

```bash
bun add horsies
```

The package is ES modules only. Its entry points are `horsies`, `horsies/zod`, `horsies/caller/pg` and
`horsies/caller/postgres`.

## Platform packages

The native addon of each platform is in its own npm package. Each platform package is an optional dependency of
`horsies` and declares `os`, `cpu` and, on Linux, `libc`. The package manager installs only the package of the host.
An install runs no install script and needs no Rust toolchain.

| Host | Platform package | C library |
|------|------------------|-----------|
| Linux x86_64 | `@horsies/native-linux-x64-gnu` | glibc 2.17 or later |
| Linux arm64 | `@horsies/native-linux-arm64-gnu` | glibc 2.28 or later |
| macOS arm64 | `@horsies/native-darwin-arm64` | - |

The musl platform packages (`@horsies/native-linux-x64-musl` and `@horsies/native-linux-arm64-musl`, for example for
Alpine Linux) are built and checked with each release. They are on the npm registry only for a release that publishes
them. Check with `npm view @horsies/native-linux-x64-musl versions`. If `horsies` does not list the package as an
optional dependency, install it by name beside `horsies`. If the registry does not have it, use a glibc image, for
example `node:26-trixie-slim` or `oven/bun:debian`.
macOS on x86_64 has no platform package.

## Optional peer packages

| Package | Needed for |
|---------|------------|
| `zod` | zod schemas in `defineTask` and `defineWorkflow`, and the codecs of `horsies/zod` |
| `pg` | `horsies/caller/pg` |
| `postgres` | `horsies/caller/postgres` |
| `@opentelemetry/api` | the spans and the producer metrics of an app that turns on OpenTelemetry tracing |

## Lint rule

The package `@horsies/eslint-plugin` has the ESLint rule `horsies/no-dropped-result`: an expression statement that
drops a horsies `Result` is an error. Its version is the version of `horsies`.

## Documentation

- [Overview](https://suleymanozkeskin.github.io/horsies/typescript/)
- [Installation](https://suleymanozkeskin.github.io/horsies/typescript/installation/)
- [Getting Started](https://suleymanozkeskin.github.io/horsies/typescript/quick-start/getting-started/)
- [Wire Types](https://suleymanozkeskin.github.io/horsies/typescript/tasks/wire-types/)
- [Defining Tasks](https://suleymanozkeskin.github.io/horsies/typescript/tasks/defining-tasks/)
- [Workflow API](https://suleymanozkeskin.github.io/horsies/typescript/concepts/workflows/workflow-api/)
- [Worker Setup](https://suleymanozkeskin.github.io/horsies/typescript/workers/worker-setup/)

## Changes

See [CHANGELOG.md](https://github.com/suleymanozkeskin/horsies/blob/main/CHANGELOG.md) of the repository.

## License

MIT
