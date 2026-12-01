-- horsies schema migration 1015: validate the key reservation window CHECK that migration 1014 added NOT VALID.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1015 is refused by the checksum.
--
-- Changes:
-- - horsies_key_reservations_window_range: VALIDATE CONSTRAINT. Every stored window is at most 1825 days (migration
--   1014 checks each new row, and every older row is at most 30 days), so the validation cannot fail.
--
-- The migration writes no row and changes no function.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control.
--
-- Locks: VALIDATE CONSTRAINT takes SHARE UPDATE EXCLUSIVE on horsies_key_reservations and scans its rows. It runs in
-- its own transaction, apart from the ACCESS EXCLUSIVE of migration 1014, so keyed sends go on during the scan.

ALTER TABLE horsies_key_reservations VALIDATE CONSTRAINT horsies_key_reservations_window_range;
