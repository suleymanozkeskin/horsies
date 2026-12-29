// A user program that serves a scenario app with `app.serve()` (catalog dimension `entry`: serve_async).
//
// Each child process of the worker re-runs this exact command line and serves as a child when it reaches `serve()`, so
// this program does nothing before `serve()` that a child must not do twice. Exit codes: 0 the worker stopped;
// 1 serve() answered a refusal.

import { app } from "./serve_entry.ts";

const outcome = await app.serve();

await app.close();

process.exit(outcome.kind === "OK" ? 0 : 1);
