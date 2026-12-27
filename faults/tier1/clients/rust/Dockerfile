# Digest-pinned ubuntu:24.04 (glibc 2.39, matching runs-on: ubuntu-24.04 builds).
FROM public.ecr.aws/docker/library/ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY tier1/dist/rust/horsies-fault-rust /usr/local/bin/horsies-fault-rust
RUN chmod +x /usr/local/bin/horsies-fault-rust \
    && mkdir -p /fault-shared

WORKDIR /workspace
