#!/usr/bin/env bash
set -euo pipefail

PGDATA="${PGDATA:-/var/lib/postgresql/data}"
MARKER="${FAULT_SHARED_DIR:-/fault-shared}/.tier2_reinit_primary"

if [ -f "${MARKER}" ]; then
  mkdir -p "${PGDATA}"
  find "${PGDATA}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
  rm -f "${MARKER}"
fi

exec docker-entrypoint.sh "$@"
