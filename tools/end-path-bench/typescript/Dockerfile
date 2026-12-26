# The TypeScript worker of the end-path lab bench. Context: a directory with
# the client sources (`horsies/src`, `horsies/package.json`), the release
# addon `horsies.linux-x64-gnu.node`, `dev_addon_preload.ts`, `bench.ts` and
# `package.json`.
FROM docker.io/library/node:26.13.1-trixie-slim

WORKDIR /workspace

COPY horsies/package.json /workspace/clients/typescript/horsies/package.json
COPY horsies/src /workspace/clients/typescript/horsies/src
RUN npm --prefix /workspace/clients/typescript/horsies install --omit=dev --no-audit --no-fund

COPY package.json /workspace/tools/end-path-bench/typescript/package.json
COPY dev_addon_preload.ts /workspace/tools/end-path-bench/typescript/dev_addon_preload.ts
COPY bench.ts /workspace/tools/end-path-bench/typescript/bench.ts
COPY horsies.linux-x64-gnu.node /opt/horsies/horsies.linux-x64-gnu.node

ENV HORSIES_NATIVE_ADDON_PATH=/opt/horsies/horsies.linux-x64-gnu.node \
    NODE_OPTIONS=--import=/workspace/tools/end-path-bench/typescript/dev_addon_preload.ts
WORKDIR /workspace/tools/end-path-bench/typescript
