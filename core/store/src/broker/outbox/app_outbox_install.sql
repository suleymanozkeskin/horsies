CREATE TABLE IF NOT EXISTS "public".perennial_app_outbox (
    command_id uuid NOT NULL,
    queued_at timestamptz NOT NULL DEFAULT now(),
    kind smallint NOT NULL,
    payload bytea NOT NULL,
    CONSTRAINT perennial_app_outbox_pkey PRIMARY KEY (command_id),
    CONSTRAINT perennial_app_outbox_kind_known CHECK (kind BETWEEN 1 AND 8),
    CONSTRAINT perennial_app_outbox_payload_length CHECK (octet_length(payload) BETWEEN 1 AND 268435456)
) WITH (fillfactor = 90, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
CREATE INDEX IF NOT EXISTS perennial_app_outbox_queued ON "public".perennial_app_outbox (queued_at, command_id);
CREATE TABLE IF NOT EXISTS "public".perennial_app_outbox_owner (
    only_row boolean NOT NULL DEFAULT true,
    installation_id uuid NOT NULL,
    CONSTRAINT perennial_app_outbox_owner_pkey PRIMARY KEY (only_row),
    CONSTRAINT perennial_app_outbox_owner_one_row CHECK (only_row)
);
