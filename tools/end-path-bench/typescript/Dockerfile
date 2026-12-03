# The TypeScript worker of the end-path lab bench. Context: a directory with
# the client sources (`horsies/src`, `horsies/package.json`), the release
# addon `horsies.linux-x64-gnu.node`, `bench.ts` and `package.json`.
FROM docker.io/library/node:26.13.1-trixie-slim

WORKDIR /workspace

COPY horsies/package.json /workspace/clients/typescript/horsies/package.json
COPY horsies/src /workspace/clients/typescript/horsies/src

COPY package.json /workspace/tools/end-path-bench/typescript/package.json
RUN npm --prefix /workspace/tools/end-path-bench/typescript install --omit=dev --no-audit --no-fund

COPY bench.ts /workspace/tools/end-path-bench/typescript/bench.ts
COPY horsies.linux-x64-gnu.node /opt/horsies/horsies.linux-x64-gnu.node

ENV HORSIES_NATIVE_ADDON_PATH=/opt/horsies/horsies.linux-x64-gnu.node
WORKDIR /workspace/tools/end-path-bench/typescript
