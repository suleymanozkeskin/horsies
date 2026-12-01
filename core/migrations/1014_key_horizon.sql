-- horsies schema migration 1014: the key horizon. A reservation window of an idempotency key may be up to 1825 days.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1014 is refused by the checksum.
--
-- The window of a key reservation is the key horizon of its send: how long the key holds its task after the end of
-- that task. A client declares it for the app, a task or a key, from 1 microsecond to 1825 days (the longest finite
-- retention period), at most the retention period of the send's class.
--
-- Changes:
-- - horsies_key_reservation_claim: refuses a window above 1825 days (it refused one above 30 days). Every other rule
--   of the function is kept. It keeps its argument list and its result, so it is replaced in place. The comment above
--   it in this file is its contract from this migration on; the comment in core/baseline/0003_interim_functions.sql
--   is the contract before it.
-- - horsies_key_reservations_window_range: the CHECK of the table admits a window up to 1825 days (it admitted one up
--   to 30 days). The constraint is dropped and added again under its name as NOT VALID: new rows are checked at once,
--   and no row is scanned. Migration 1015 validates it in its own transaction. Every stored window is at most 30 days
--   and satisfies the new bound, so the validation cannot fail.
--
-- Rows written before this migration do not change, and the migration writes no row.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control.
--
-- Locks: DROP CONSTRAINT and ADD CONSTRAINT ... NOT VALID take ACCESS EXCLUSIVE on horsies_key_reservations until
-- the migration commits; neither reads a row, so the lock is held for catalog work only. CREATE OR REPLACE FUNCTION
-- locks only the function row of the catalog.

------------------------------------------------------------------------------------------------------------------------
-- The key claim
------------------------------------------------------------------------------------------------------------------------

-- The claim of an idempotency key by one send.
-- - A LIVE reservation of the key, or a TERMINAL one that expires after statement_timestamp(), answers REPLAY when
--   its fingerprint version and fingerprint equal the sent ones, else CONFLICT; both name its task_id and fingerprint
--   version. An expired TERMINAL reservation counts as absent: the claim deletes it. With no reservation the claim
--   inserts a LIVE one for p_task_id: APPLIED.
-- - Concurrent first claims of one key: the insert does nothing on a conflict. An insert that meets the uncommitted
--   reservation of another transaction waits for it; after a commit the next round reads that reservation in a new
--   statement (READ COMMITTED: a new snapshot) and answers REPLAY or CONFLICT, after a rollback the insert goes on.
--   One claim applies; every other claim is classified against it.
-- - A round is the read, the delete and the insert. A round ends with no answer only when the reservation that
--   stopped its insert was deleted or expired before the next read. After c_claim_rounds rounds with no answer the
--   claim raises 40001 (serialization_failure); a resend of the command claims again.
-- - Under REPEATABLE READ or SERIALIZABLE, an insert that meets a reservation committed after the transaction
--   snapshot raises 40001 (PostgreSQL's ON CONFLICT rule).
-- Refuses with 22023, before any write: a digest or fingerprint that is not 32 bytes; a window outside
-- (0, 1825 days];
-- a window with a year, month or day field (terminal time plus such a window depends on the session time zone; the
-- clients send a time interval, made from microseconds).
-- Locks the read reservation FOR UPDATE and the deleted expired reservation until the caller's transaction ends.
-- It does not commit.
CREATE OR REPLACE FUNCTION horsies_key_reservation_claim(p_key_digest bytea, p_key_scope_version smallint, p_reservation_window interval, p_fingerprint_version smallint, p_fingerprint bytea, p_task_id uuid) RETURNS horsies_key_reservation_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    c_claim_rounds CONSTANT integer := 3;
    v_task_id uuid;
    v_fingerprint_version smallint;
    v_fingerprint bytea;
BEGIN
    IF octet_length(p_key_digest) <> 32 THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'key digest must be 32 bytes';
    END IF;
    IF octet_length(p_fingerprint) <> 32 THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'fingerprint must be 32 bytes';
    END IF;
    IF p_reservation_window <= interval '0'
       OR p_reservation_window > interval '1825 days' THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'reservation window must be positive and at most 1825 days';
    END IF;
    IF extract(year FROM p_reservation_window) <> 0 OR extract(month FROM p_reservation_window) <> 0
       OR extract(day FROM p_reservation_window) <> 0 THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'reservation window must be a time interval with no year, month or day field',
            HINT = 'Make it from microseconds: <microseconds>::bigint * interval ''1 microsecond''.';
    END IF;

    FOR v_round IN 1..c_claim_rounds LOOP
        SELECT task_id, fingerprint_version, command_fingerprint
        INTO v_task_id, v_fingerprint_version, v_fingerprint
        FROM horsies_key_reservations
        WHERE idempotency_key_digest = p_key_digest
          AND (disposition = 'LIVE' OR expires_at > statement_timestamp())
        FOR UPDATE;
        IF FOUND THEN
            IF v_fingerprint = p_fingerprint
               AND v_fingerprint_version = p_fingerprint_version THEN
                RETURN ROW('REPLAY', v_task_id, v_fingerprint_version)
                    ::horsies_key_reservation_outcome;
            END IF;
            RETURN ROW('CONFLICT', v_task_id, v_fingerprint_version)
                ::horsies_key_reservation_outcome;
        END IF;

        DELETE FROM horsies_key_reservations
        WHERE idempotency_key_digest = p_key_digest
          AND disposition = 'TERMINAL'
          AND expires_at <= statement_timestamp();

        INSERT INTO horsies_key_reservations (
            idempotency_key_digest, key_scope_version,
            fingerprint_version, command_fingerprint, task_id,
            disposition, reservation_window, expires_at
        ) VALUES (
            p_key_digest, p_key_scope_version,
            p_fingerprint_version, p_fingerprint, p_task_id,
            'LIVE', p_reservation_window, NULL
        )
        ON CONFLICT (idempotency_key_digest) DO NOTHING;
        IF FOUND THEN
            RETURN ROW('APPLIED', p_task_id, NULL)
                ::horsies_key_reservation_outcome;
        END IF;
    END LOOP;

    RAISE EXCEPTION USING ERRCODE = 'serialization_failure',
        MESSAGE = 'key reservation claim: the reservation of the key changed in every round',
        DETAIL = format('key digest %s, %s rounds', encode(p_key_digest, 'hex'), c_claim_rounds),
        HINT = 'Send again: the next claim reads the reservation that is committed then.';
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The table CHECK
------------------------------------------------------------------------------------------------------------------------

ALTER TABLE horsies_key_reservations DROP CONSTRAINT horsies_key_reservations_window_range;

ALTER TABLE horsies_key_reservations ADD CONSTRAINT horsies_key_reservations_window_range CHECK (
    reservation_window > interval '0' AND reservation_window <= interval '1825 days'
) NOT VALID;
