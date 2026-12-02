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
COPY tier1/horsies-0.8.2-requirements.txt /tmp/horsies-0.8.2-requirements.txt

RUN uv venv --python 3.13 /opt/venv \
    && uv pip install --python /opt/venv/bin/python \
        /tmp/wheelhouse/horsies-*.whl \
        "fastapi==0.165.0" \
        "uvicorn==0.55.0" \
        "psycopg[binary]==3.3.9" \
        "pytest==9.2.0" \
        "pytest-asyncio==1.5.0" \
        "tzdata==2026.6"

# The release-line rows (L14, L29-L35) run other builds beside the build under test, one venv
# each under /opt/release-line/<build>: the fault harness build variants
# (dist/release-line/<variant>/, core/src/fault_harness_build.rs), and horsies 0.8.2, the last
# release before the release line (pinned with hashes). Each variant venv installs its wheel
# under a freeze of /opt/venv as constraints, so every dependency has the version of the build
# under test. A variant without a wheel gets no venv; the rows that need it report NOT_EXERCISED.
RUN set -eu; \
    uv pip freeze --python /opt/venv/bin/python | grep -v '^horsies' > /tmp/venv-constraints.txt; \
    for dir in /tmp/wheelhouse/release-line/*/; do \
        [ -d "$dir" ] || continue; \
        name="$(basename "$dir")"; \
        uv venv --python 3.13 "/opt/release-line/$name"; \
        uv pip install --python "/opt/release-line/$name/bin/python" \
            --constraint /tmp/venv-constraints.txt "$dir"horsies-*.whl "psycopg[binary]"; \
    done; \
    uv venv --python 3.13 /opt/release-line/v0-8-2; \
    uv pip install --python /opt/release-line/v0-8-2/bin/python --require-hashes \
        -r /tmp/horsies-0.8.2-requirements.txt; \
    rm -rf /tmp/wheelhouse /tmp/horsies-0.8.2-requirements.txt /tmp/venv-constraints.txt

WORKDIR /workspace
COPY . /workspace/faults

RUN mkdir -p /fault-shared /fault-out
