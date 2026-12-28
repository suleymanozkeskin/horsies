#!/usr/bin/env bash
set -euo pipefail

PGDATA="${PGDATA:-/var/lib/postgresql/data}"
MARKER="${FAULT_SHARED_DIR:-/fault-shared}/.tier2_reinit_standby"
REPL_HOST="${TIER2_REPL_HOST:-toxiproxy}"
REPL_PORT="${TIER2_REPL_PORT:-15436}"
REPL_USER="${TIER2_REPL_USER:-replicator}"
REPL_PASSWORD="${TIER2_REPL_PASSWORD:-replicator}"
REPL_SLOT="${TIER2_REPL_SLOT:-standby_slot}"
STANDBY_APP_NAME="${TIER2_STANDBY_APP_NAME:-pg_standby}"
SHARED_DIR="${FAULT_SHARED_DIR:-/fault-shared}"
FAKETIME_FILE="${FAKETIME_TIMESTAMP_FILE:-${SHARED_DIR}/l43_standby_faketime.rc}"

mkdir -p "${SHARED_DIR}"
if [ ! -f "${FAKETIME_FILE}" ]; then
  printf '+0s\n' > "${FAKETIME_FILE}"
  chmod 0644 "${FAKETIME_FILE}"
fi

if [ -f "${MARKER}" ] || [ ! -f "${PGDATA}/PG_VERSION" ]; then
  rm -f "${MARKER}"
  mkdir -p "${PGDATA}"

  backed_up=0
  for _ in $(seq 1 60); do
    if pg_isready -h "${REPL_HOST}" -p "${REPL_PORT}" -U "${REPL_USER}" -d "${POSTGRES_DB:-perennial_faults}" -q; then
      find "${PGDATA}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
      chown -R postgres:postgres "${PGDATA}"
      chmod 0700 "${PGDATA}"
      if gosu postgres env PGPASSWORD="${REPL_PASSWORD}" pg_basebackup \
        -h "${REPL_HOST}" \
        -p "${REPL_PORT}" \
        -U "${REPL_USER}" \
        -D "${PGDATA}" \
        -Fp \
        -Xs \
        -R \
        -S "${REPL_SLOT}"; then
        backed_up=1
        break
      fi
    fi
    sleep 1
  done

  if [ "${backed_up}" -ne 1 ]; then
    echo "ERROR: pg_basebackup from ${REPL_HOST}:${REPL_PORT} failed after 60 attempts" >&2
    exit 1
  fi

  gosu postgres bash -c "cat >> '${PGDATA}/postgresql.auto.conf'" <<EOF
primary_conninfo = 'host=${REPL_HOST} port=${REPL_PORT} user=${REPL_USER} password=${REPL_PASSWORD} application_name=${STANDBY_APP_NAME}'
primary_slot_name = '${REPL_SLOT}'
EOF
  gosu postgres touch "${PGDATA}/standby.signal"
fi

export FAKETIME_DISABLE_SHM=1
export LD_PRELOAD=/usr/local/lib/libfaketime.so.1
export FAKETIME_DONT_FAKE_MONOTONIC=1
export FAKETIME_NO_CACHE=1
export FAKETIME_TIMESTAMP_FILE="${FAKETIME_FILE}"

exec docker-entrypoint.sh "$@"
