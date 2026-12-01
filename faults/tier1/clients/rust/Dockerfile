FROM ubuntu:24.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY tier1/dist/rust/horsies-fault-rust /usr/local/bin/horsies-fault-rust
RUN chmod +x /usr/local/bin/horsies-fault-rust \
    && mkdir -p /fault-shared

WORKDIR /workspace
