# The TypeScript worker of the end-path lab bench. Context: a directory with
# the client sources (`perennial/src`, `perennial/package.json`), the release
# addon `perennial.linux-x64-gnu.node`, `dev_addon_preload.ts`, `bench.ts` and
# `package.json`.
FROM docker.io/library/node:26.13.1-trixie-slim

WORKDIR /workspace

COPY perennial/package.json /workspace/clients/typescript/perennial/package.json
COPY perennial/src /workspace/clients/typescript/perennial/src
RUN npm --prefix /workspace/clients/typescript/perennial install --omit=dev --no-audit --no-fund

COPY package.json /workspace/tools/end-path-bench/typescript/package.json
COPY dev_addon_preload.ts /workspace/tools/end-path-bench/typescript/dev_addon_preload.ts
COPY bench.ts /workspace/tools/end-path-bench/typescript/bench.ts
COPY perennial.linux-x64-gnu.node /opt/perennial/perennial.linux-x64-gnu.node

ENV PERENNIAL_NATIVE_ADDON_PATH=/opt/perennial/perennial.linux-x64-gnu.node \
    NODE_OPTIONS=--import=/workspace/tools/end-path-bench/typescript/dev_addon_preload.ts
WORKDIR /workspace/tools/end-path-bench/typescript
