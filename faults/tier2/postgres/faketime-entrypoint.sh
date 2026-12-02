#!/usr/bin/env bash
set -euo pipefail

SHARED_DIR="${FAULT_SHARED_DIR:-/fault-shared}"
REINIT_MARKER="${SHARED_DIR}/.tier2_reinit_faketime"
FAKETIME_FILE="${FAKETIME_TIMESTAMP_FILE:-${SHARED_DIR}/l19_faketime.rc}"
PGDATA_DIR="${PGDATA:-/var/lib/postgresql/data}"

mkdir -p "${SHARED_DIR}"
if [ ! -f "${FAKETIME_FILE}" ]; then
  printf '+0s\n' > "${FAKETIME_FILE}"
  chmod 0644 "${FAKETIME_FILE}"
fi

if [ -f "${REINIT_MARKER}" ]; then
  rm -rf "${PGDATA_DIR:?}"/* "${PGDATA_DIR}"/.[!.]* "${PGDATA_DIR}"/..?* 2>/dev/null || true
  rm -f "${REINIT_MARKER}"
fi

export LD_PRELOAD=/usr/local/lib/libfaketime.so.1
export FAKETIME_DONT_FAKE_MONOTONIC=1
export FAKETIME_NO_CACHE=1
export FAKETIME_TIMESTAMP_FILE="${FAKETIME_FILE}"

exec docker-entrypoint.sh "$@"
