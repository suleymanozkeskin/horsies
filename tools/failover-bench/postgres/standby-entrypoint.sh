#!/usr/bin/env bash
set -euo pipefail

PGDATA="${PGDATA:-/var/lib/postgresql/data}"
REPL_HOST="${REPL_HOST:-pg-primary}"
REPL_PORT="${REPL_PORT:-5432}"
REPL_USER="${REPL_USER:-replicator}"
REPL_PASSWORD="${REPL_PASSWORD:-replicator}"
REPL_SLOT="${REPL_SLOT:-standby_slot}"
STANDBY_APP_NAME="${STANDBY_APP_NAME:-pg_standby}"

if [ ! -f "${PGDATA}/PG_VERSION" ]; then
  mkdir -p "${PGDATA}"
  chown -R postgres:postgres "${PGDATA}"
  chmod 0700 "${PGDATA}"

  backed_up=0
  for _ in $(seq 1 90); do
    if pg_isready -h "${REPL_HOST}" -p "${REPL_PORT}" -U "${REPL_USER}" -d "${POSTGRES_DB:-horsies_failover}" -q; then
      rm -rf "${PGDATA:?}"/*
      if gosu postgres env PGPASSWORD="${REPL_PASSWORD}" pg_basebackup \
        -h "${REPL_HOST}" \
        -p "${REPL_PORT}" \
        -U "${REPL_USER}" \
        -D "${PGDATA}" \
        -Fp \
        -Xs \
        -c fast \
        -R \
        -S "${REPL_SLOT}"; then
        backed_up=1
        break
      fi
    fi
    sleep 1
  done

  if [ "${backed_up}" -ne 1 ]; then
    echo "ERROR: pg_basebackup from ${REPL_HOST}:${REPL_PORT} failed after 90 attempts" >&2
    exit 1
  fi

  gosu postgres bash -c "cat >> '${PGDATA}/postgresql.auto.conf'" <<EOF
primary_conninfo = 'host=${REPL_HOST} port=${REPL_PORT} user=${REPL_USER} password=${REPL_PASSWORD} application_name=${STANDBY_APP_NAME}'
primary_slot_name = '${REPL_SLOT}'
synchronous_standby_names = ''
EOF
  gosu postgres touch "${PGDATA}/standby.signal"
fi

exec docker-entrypoint.sh "$@"
