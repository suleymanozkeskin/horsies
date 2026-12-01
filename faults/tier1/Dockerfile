# Digest-pinned ubuntu:24.04 (glibc 2.39, matching runs-on: ubuntu-24.04 wheel builds).
FROM docker.io/library/ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.11.14 /uv /usr/local/bin/uv

ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONPATH=/workspace \
    PYTHONUNBUFFERED=1

COPY tier1/dist /tmp/wheelhouse

RUN uv venv --python 3.13 /opt/venv \
    && uv pip install --python /opt/venv/bin/python \
        /tmp/wheelhouse/horsies-*.whl \
        "fastapi>=0.115.0" \
        "uvicorn>=0.30.0" \
        "psycopg[binary]>=3.3.7" \
        "pytest>=8.3.4" \
        "pytest-asyncio>=0.25.0" \
    && rm -rf /tmp/wheelhouse

WORKDIR /workspace
COPY . /workspace/faults

RUN mkdir -p /fault-shared /fault-out
