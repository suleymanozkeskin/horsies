#!/usr/bin/env bash
# Sets the PostgreSQL service container of a test job up for the tests, and restarts it.
#   prepare-test-server.sh <container id>
#
# - max_connections 600: the tests run in parallel and hold more sessions than the 100 of the image. The live scenarios
#   need the most: several files at the same time, each with several workers.
# - fsync off: a commit does not wait for the disk. No test of these jobs stops or kills this server and then reads its
#   data; such tests (faults/tier2) start servers of their own.
# - authentication_timeout 15s: a connection that never finishes its login holds back every DROP DATABASE of the server
#   until this timeout, by default 60 s. It leaves time for a good login on a busy runner.
set -euo pipefail

[ "$#" -eq 1 ] || { echo "usage: prepare-test-server.sh <container id>" >&2; exit 2; }
container="$1"

query() { docker exec "$container" psql -U postgres -v ON_ERROR_STOP=1 -Atc "$1"; }

query "ALTER SYSTEM SET max_connections = 600"
query "ALTER SYSTEM SET fsync = off"
query "ALTER SYSTEM SET authentication_timeout = '15s'"
docker restart "$container"

for _ in $(seq 1 30); do
  if docker exec "$container" pg_isready -U postgres -q; then
    query "SELECT name || ' = ' || setting FROM pg_settings WHERE name IN ('max_connections', 'fsync', 'authentication_timeout') ORDER BY name"
    exit 0
  fi
  sleep 1
done
echo "the test server accepts no connection 30 s after its restart" >&2
exit 1
