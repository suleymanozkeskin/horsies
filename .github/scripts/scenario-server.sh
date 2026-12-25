#!/usr/bin/env bash
# Gives the PostgreSQL service container of a job the settings of the scenario suites, and restarts it.
#
# Usage: POSTGRES_CONTAINER=<id> .github/scripts/scenario-server.sh
#
# A scenario runs several live workers, each with its own connections, so the default of 100 connections is too small.
# idle_in_transaction_session_timeout is on, as horsies asks for: the server then ends the session of a frozen client.
# ALTER SYSTEM takes effect at the restart.
set -euo pipefail

container="${POSTGRES_CONTAINER:?the id of the service container}"

for setting in "max_connections = 600" "shared_buffers = '256MB'" "idle_in_transaction_session_timeout = '30s'"; do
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
