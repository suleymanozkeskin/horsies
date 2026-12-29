#!/usr/bin/env bash
# PostgreSQL with pg_wal on a small tmpfs. The container stays up when the WAL disk
# fills and PostgreSQL aborts; the loop starts the same postmaster again in the same
# mount namespace, so the tmpfs survives and recovery succeeds once space returns.
set -u
while true; do
  bash /usr/local/bin/docker-entrypoint.sh "$@"
  code=$?
  echo "pg-wal: postgres exited with code ${code}; restarting in the same container in 1s"
  sleep 1
done
