# Digest-pinned node:26.13.1-trixie-slim (glibc 2.41 >= ubuntu-24.04 glibc 2.39).
FROM docker.io/library/node:26.13.1-trixie-slim@sha256:abe7e5a82b61a8ef67b315b85497c9e65173387ccf2f4a029248184b8e020be5

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY --from=horsies_ts package.json /workspace/clients/typescript/horsies/package.json
COPY --from=horsies_ts src /workspace/clients/typescript/horsies/src
RUN npm --prefix /workspace/clients/typescript/horsies install --omit=dev --no-audit --no-fund

COPY tier1/clients/typescript/package.json /workspace/faults/tier1/clients/typescript/package.json
COPY tier1/clients/typescript/package-lock.json /workspace/faults/tier1/clients/typescript/package-lock.json
RUN npm --prefix /workspace/faults/tier1/clients/typescript ci --omit=dev --no-audit --no-fund

COPY tier1/clients/typescript/app.ts /workspace/faults/tier1/clients/typescript/app.ts
COPY tier1/clients/typescript/main.ts /workspace/faults/tier1/clients/typescript/main.ts
COPY tier1/clients/typescript/caller-tx.ts /workspace/faults/tier1/clients/typescript/caller-tx.ts
COPY tier1/clients/typescript/dev_addon_preload.ts /workspace/faults/tier1/clients/typescript/dev_addon_preload.ts
COPY tier1/dist/ts/horsies.linux-x64-gnu.node /opt/horsies/horsies.linux-x64-gnu.node

ENV HORSIES_NATIVE_ADDON_PATH=/opt/horsies/horsies.linux-x64-gnu.node \
    NODE_OPTIONS=--import=/workspace/faults/tier1/clients/typescript/dev_addon_preload.ts

RUN mkdir -p /fault-shared
