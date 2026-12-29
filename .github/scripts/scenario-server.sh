#!/usr/bin/env bash
# Gives the PostgreSQL service container of a job the settings of the scenario suites, and restarts it.
#
# Usage: POSTGRES_CONTAINER=<id> .github/scripts/scenario-server.sh
#
# A scenario runs several live workers, each with its own connections, so the default of 100 connections is too small.
# idle_in_transaction_session_timeout is on, as perennial asks for: the server then ends the session of a frozen client.
# fsync is off, as in prepare-test-server.sh: each DROP DATABASE forces a checkpoint, and with fsync on such a checkpoint
# waits for the disk of the runner, 0.5 s on average. No test of these jobs kills this server and then reads its data.
# ALTER SYSTEM takes effect at the restart.
set -euo pipefail

container="${POSTGRES_CONTAINER:?the id of the service container}"

for setting in "max_connections = 600" "shared_buffers = '256MB'" "idle_in_transaction_session_timeout = '30s'" "fsync = off"; do
  docker exec "$container" psql -U postgres -c "ALTER SYSTEM SET $setting"
done
docker restart "$container"
for _ in $(seq 1 30); do
  if docker exec "$container" pg_isready -U postgres -q; then
    docker exec "$container" psql -U postgres -Atc "SHOW max_connections"
    exit 0
  fi
  sleep 1
done
echo "the test server accepts no connection 30 s after its restart" >&2
exit 1
