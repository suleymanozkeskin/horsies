-- horsies schema migration 1028: the count of the fires of a schedule slot that the database refused.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1028 is refused by the checksum.
--
-- A fire of a schedule slot that the database refuses with a permanent error (for example a CHECK of the task row)
-- stays due until it was refused three times. The scheduler counts each refusal in the row of the schedule, so every
-- scheduler and every restart sees the same count.
--
-- Changes:
-- - horsies_schedule_state: the nullable columns refused_slot_at and refused_fires.
--
-- Column meaning:
-- - refused_slot_at: the next_run_at of the slot whose fires the database refused last.
-- - refused_fires: how many fires of that slot were refused (1 or more).
-- Both are NULL until the first refused fire. A count belongs to its slot: when the row moves to another next_run_at,
-- the next refusal starts again at 1, and the old pair stays as the record of the last refused slot.
--
-- The two columns carry no CHECK and no default. A constraint added to an existing table is a contract change (it
-- needs an advance of the release line); a nullable column is not. The one statement that writes the columns sets
-- both, and the reader refuses a row that answers a NULL count.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control.
--
-- Locks: the two ADD COLUMN (nullable, no default) take ACCESS EXCLUSIVE on horsies_schedule_state until the
-- migration commits; they read no row, so the lock is held for catalog work only. The migration writes no row and
-- changes no function.

ALTER TABLE horsies_schedule_state
    ADD COLUMN refused_slot_at timestamp with time zone,
    ADD COLUMN refused_fires integer;
