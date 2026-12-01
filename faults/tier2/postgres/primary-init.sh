#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<'SQL'
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator';
  END IF;
END
$$;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'standby_slot') THEN
    PERFORM pg_create_physical_replication_slot('standby_slot');
  END IF;
END
$$;
SQL

cat >> "${PGDATA}/pg_hba.conf" <<'HBA'
host replication replicator all scram-sha-256
host all all all scram-sha-256
HBA

# Enable synchronous replication AFTER initdb and slot creation finish so the
# temporary initdb server does not deadlock waiting for pg_standby to connect.
cat >> "${PGDATA}/postgresql.conf" <<'CONF'
synchronous_standby_names = 'FIRST 1 (pg_standby)'
CONF
