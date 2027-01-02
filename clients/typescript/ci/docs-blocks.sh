#!/usr/bin/env bash
# Every TypeScript block of the docs pages, the skill files and the package READMEs compiles against the source of the client with tsc of
# TypeScript 7 and tsc of TypeScript 6.0. A block that is not meant to compile carries a marker with its reason
# (tests/docs-check/extract.ts). It needs `bun` and no build of the addon.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
bun install --frozen-lockfile
(cd ci/typescript-floor && bun install --frozen-lockfile)
bun tests/docs-check/run.ts
