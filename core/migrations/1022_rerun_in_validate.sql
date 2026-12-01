-- horsies schema migration 1022: validate the answer shape CHECK of horsies_command_answers that migration 1021 added
-- NOT VALID.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1022 is refused by the checksum.
--
-- Changes:
-- - horsies_command_answers_answer_shape: VALIDATE CONSTRAINT. Every stored row satisfies it (migration 1021 checks
--   each new row, and every older row is a TASK_SEND answer with no detail), so the validation cannot fail.
--
-- The migration writes no row and changes no function.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control.
--
-- Locks: VALIDATE CONSTRAINT takes SHARE UPDATE EXCLUSIVE on horsies_command_answers and scans its rows. It runs in
-- its own transaction, apart from the ACCESS EXCLUSIVE of migration 1021, so sends in a caller's transaction go on
-- during the scan.

ALTER TABLE horsies_command_answers VALIDATE CONSTRAINT horsies_command_answers_answer_shape;
