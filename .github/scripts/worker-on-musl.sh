#!/usr/bin/env bash
# Runs the live suite of one client in an Alpine container, on the runner's own CPU, against the PostgreSQL server of
# PERENNIAL_TEST_DATABASE_URL. The suites start real workers with child processes, kill them and read the recovery.
#   worker-on-musl.sh typescript   needs NODE_IMAGE, BUN_IMAGE, the installed workspace, and the addon file ADDON
#   worker-on-musl.sh python       needs IMPORT_IMAGE and one musllinux wheel in dist/
#
# The container has the network of the runner, because the server is on 127.0.0.1 there. `--init` gives it a first process that
# takes the exit codes of children whose parent was killed.
set -euo pipefail

[ "$#" -eq 1 ] || { echo "usage: worker-on-musl.sh typescript|python" >&2; exit 2; }
client="$1"
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
image="perennial-on-musl-$client"
in_alpine=(docker run --rm --init --network host --ulimit core=0 --volume "$PWD:/work" --workdir /work --env PERENNIAL_TEST_DATABASE_URL)

case "$client" in
  typescript)
    : "${NODE_IMAGE:?}" "${BUN_IMAGE:?}" "${ADDON:?}"
    # The suite runs on Bun and starts workers on Bun and on Node. run_scenarios.py needs Python, one test needs `ps -ax`.
    docker build --build-arg NODE_IMAGE --build-arg BUN_IMAGE --tag "$image" - <<'DOCKERFILE'
ARG NODE_IMAGE
ARG BUN_IMAGE
FROM ${BUN_IMAGE} AS bun
FROM ${NODE_IMAGE}
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
RUN apk add --no-cache procps-ng python3
DOCKERFILE
    "${in_alpine[@]}" --env PERENNIAL_NATIVE_ADDON_PATH="/work/$ADDON" "$image" \
      python3 scripts/run_scenarios.py typescript-live
    ;;
  python)
    : "${IMPORT_IMAGE:?}" "${UV_VERSION:?}"
    docker build --build-arg IMPORT_IMAGE --build-arg UV_VERSION --tag "$image" - <<'DOCKERFILE'
ARG IMPORT_IMAGE
FROM ${IMPORT_IMAGE}
ARG UV_VERSION
RUN apk add --no-cache bash procps-ng && pip install --no-cache-dir "uv==${UV_VERSION}"
DOCKERFILE
    # As the job `e2e` of tests-full.yml: the tests read the source of the client, and its native module comes from the wheel.
    # The module loads the libgcc_s that the wheel holds, from the folder perennial_engine.libs beside the package.
    "${in_alpine[@]}" --env UV_PROJECT=/work/clients/python --env UV_NO_SYNC=1 "$image" bash -euo pipefail -c '
      uv sync --dev --no-install-project
      uv pip install --python clients/python/.venv --no-deps dist/perennial_engine-*musllinux*.whl
      unzip -o -j dist/perennial_engine-*musllinux*.whl "perennial/_core*.so" -d clients/python/perennial
      unzip -o dist/perennial_engine-*musllinux*.whl "perennial_engine.libs/*" -d clients/python
      scripts/run_e2e_suite.sh -v --tb=short'
    ;;
  *) echo "worker-on-musl.sh: $client is no client" >&2; exit 2 ;;
esac
