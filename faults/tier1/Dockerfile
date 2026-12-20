# Digest-pinned ubuntu:24.04 (glibc 2.39, matching runs-on: ubuntu-24.04 wheel builds).
FROM docker.io/library/ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Digest-pinned uv 0.11.14 (the UV_VERSION of the workflows).
COPY --from=ghcr.io/astral-sh/uv:0.11.14@sha256:1025398289b62de8269e70c45b91ffa37c373f38118d7da036fb8bb8efc85d97 /uv /usr/local/bin/uv

ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONPATH=/workspace \
    PYTHONUNBUFFERED=1

COPY tier1/dist /tmp/wheelhouse

# No 0.9.0 row needs a release-line build or horsies 0.8.2: the release-line rows
# are retired (no ROW entry in the 0.9.0 manifest).
RUN uv venv --python 3.13 /opt/venv \
    && uv pip install --python /opt/venv/bin/python \
        /tmp/wheelhouse/horsies-*.whl \
        "fastapi==0.165.0" \
        "uvicorn==0.55.0" \
        "psycopg[binary]==3.3.9" \
        "pytest==9.2.0" \
        "pytest-asyncio==1.5.0" \
        "tzdata==2026.6" \
    && rm -rf /tmp/wheelhouse

WORKDIR /workspace
COPY . /workspace/faults

RUN mkdir -p /fault-shared /fault-out
