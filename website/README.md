# Perennial Documentation Site

Documentation site for [Perennial](https://github.com/suleymanozkeskin/perennial), built with [Astro](https://astro.build) + [Starlight](https://starlight.astro.build).

## Local Development

```
bun install
bun run dev
```

The dev server runs at `localhost:4321`.

## Documentation Structure

Documentation pages live in `src/content/docs/` as `.md` or `.mdx` files. Each file maps to a route based on its path.

| Path | Content |
| :--- | :--- |
| `index.mdx` | Landing page |
| `quick-start/` | Getting started, running a worker, the first graph, the first durable function |
| `concepts/` | Architecture, task lifecycle, result handling, queue modes, workflows |
| `tasks/` | Defining tasks, sending, errors and error handling, results, retry policy |
| `configuration/` | App, broker, broker connections, retention, and remote Postgres configuration |
| `workers/` | Worker architecture, execution modes, shared async and thread tasks, concurrency, heartbeats and recovery, event handlers, child process hooks |
| `scheduling/` | Scheduler overview, patterns, configuration |
| `monitoring/` | Web UI, health reads, broker methods, action semantics, worker health |
| `observability/` | Metrics, tracing, logs, the fleet collector, dashboards and alerts; `metric-reference.md` is generated |
| `operations/` | Deploying code changes, upgrading the release line, deployment topology, sending in your transaction, the outbox DDL, testing, autovacuum tuning |
| `guides/` | Async frameworks, starting a workflow once, sending from an HTTP route, crash-safe multi-step work |
| `migrations/` | Upgrade guide for each release that needs one |
| `troubleshooting/` | PgBouncer |
| `internals/` | Database schema, serialization, performance |
| `cli.md` | CLI reference |
| `benchmarks.md` | Speed beside other engines and libraries, their crash promises, and how to run the benchmarks |
| `questions-and-answers.md` | Questions and answers |
| `changelog.md` | Changelog |

## Adding Pages

Create a new `.md` file in the appropriate `src/content/docs/` subdirectory. Starlight picks it up automatically. To add it to the sidebar, update the `sidebar` config in `astro.config.mjs`.

## Build

```
bun run build
```

The build first checks that `src/content/docs/observability/metric-reference.md` is the page of the metric catalog of the core (`core/telemetry/src/telemetry/catalog_snapshot.txt`); after a change of the catalog, run `bun run metrics:reference` and commit the page. Output goes to `./dist/`. The build then runs `scripts/check-links.mjs`, which fails the build on an internal link or `#anchor` that no page of `./dist/` serves. Run the check again on an existing build with `bun run links:check`, and its tests with `bun run test`.
