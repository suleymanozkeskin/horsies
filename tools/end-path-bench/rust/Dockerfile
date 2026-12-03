# The Rust worker of the end-path lab bench. Context: a directory with the
# release binary `end-path-bench`.
FROM docker.io/library/ubuntu:24.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY end-path-bench /usr/local/bin/end-path-bench
RUN chmod +x /usr/local/bin/end-path-bench
