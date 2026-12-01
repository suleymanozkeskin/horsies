ARG NODE_VERSION=26.13.1
FROM node:${NODE_VERSION}-bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY --from=horsies_ts package.json /workspace/clients/typescript/horsies/package.json
COPY --from=horsies_ts src /workspace/clients/typescript/horsies/src

COPY tier1/clients/typescript/package.json /workspace/faults/tier1/clients/typescript/package.json
RUN npm --prefix /workspace/faults/tier1/clients/typescript install --omit=dev --no-audit --no-fund

COPY tier1/clients/typescript/app.ts /workspace/faults/tier1/clients/typescript/app.ts
COPY tier1/clients/typescript/main.ts /workspace/faults/tier1/clients/typescript/main.ts
COPY tier1/dist/ts/horsies.linux-x64-gnu.node /opt/horsies/horsies.linux-x64-gnu.node

ENV HORSIES_NATIVE_ADDON_PATH=/opt/horsies/horsies.linux-x64-gnu.node

RUN mkdir -p /fault-shared
