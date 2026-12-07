-- horsies 0.9.0 baseline bookkeeping helper functions that reference tables created in 0001_schema.sql.
--
-- Installed after 0001_schema.sql and 0002_compact_checks.sql as part of baseline migration version 1000.

------------------------------------------------------------------------------------------------------------------------
-- Release line migration start (checks live workers in horsies_workers)
------------------------------------------------------------------------------------------------------------------------

-- horsies_begin_line_migration(p_to_line): transitions ADVANCE_REQUESTED to p_to_line into MIGRATING
-- once no live worker row remains in horsies_workers (dead_at IS NULL), and updates the write fence
-- so no line is admitted.
--
-- Preconditions (25000, invalid_transaction_state):
-- - Transaction isolation must be READ COMMITTED so the live-worker check reads a snapshot taken
--   after acquiring ACCESS EXCLUSIVE on horsies_release_line.
-- - lock_timeout must be non-zero so the caller bounds its lock wait.
CREATE FUNCTION horsies_begin_line_migration(p_to_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_line horsies_release_line;
BEGIN
    IF p_to_line IS NULL OR p_to_line < 1 OR p_to_line > 65535 THEN
        RAISE EXCEPTION 'horsies_begin_line_migration: the target line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'horsies_begin_line_migration: the transaction must be READ COMMITTED, it is %',
            current_setting('transaction_isolation')
            USING ERRCODE = 'invalid_transaction_state';
    END IF;
    IF current_setting('lock_timeout') = '0' THEN
        RAISE EXCEPTION 'horsies_begin_line_migration: lock_timeout is 0; set it to bound the wait for the lock'
            USING ERRCODE = 'invalid_transaction_state';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row;
    IF NOT FOUND THEN
        RETURN 'NOT_REQUESTED';
    END IF;
    IF v_line.state <> 'ADVANCE_REQUESTED' THEN
        RETURN 'NOT_REQUESTED';
    END IF;
    IF v_line.target_line <> p_to_line THEN
        RETURN 'OTHER_TARGET';
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_workers w WHERE w.dead_at IS NULL) THEN
        RETURN 'WORKERS_LIVE';
    END IF;
    UPDATE horsies_release_line r
    SET state = 'MIGRATING',
        migrating_at = statement_timestamp(),
        holder_free_seen_at = NULL
    WHERE r.only_row;
    PERFORM horsies_release_line_fence_migrating(v_line.settled_line, p_to_line);
    RETURN 'MIGRATING';
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Post-commit owed notices (UNLOGGED outbox and overflow created in 0001_schema.sql)
------------------------------------------------------------------------------------------------------------------------

-- horsies_owe_notice(p_channel, p_payload): records one owed notice in horsies_notice_outbox inside
-- the writing transaction without calling pg_notify.
--
-- Refuses (22023) a NULL/empty channel, channel >= 64 bytes, NULL/empty payload (empty payload is
-- reserved for gap notices), or payload >= 8000 bytes. When horsies_notice_overflow holds a row or
-- the outbox span reaches 65536 (checked every 1024 ids), records the channel in
-- horsies_notice_overflow instead of inserting into horsies_notice_outbox.
CREATE FUNCTION horsies_owe_notice(p_channel text, p_payload text) RETURNS void
    LANGUAGE plpgsql VOLATILE
    AS $$
DECLARE
    c_bound CONSTANT bigint := 65536;
    c_stride CONSTANT bigint := 1024;
    c_channel_limit_bytes CONSTANT integer := 64;
    c_payload_limit_bytes CONSTANT integer := 8000;
    v_id bigint;
    v_oldest bigint;
BEGIN
    IF p_channel IS NULL OR p_channel = '' THEN
        RAISE EXCEPTION 'horsies_owe_notice needs a channel name'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_channel) >= c_channel_limit_bytes THEN
        RAISE EXCEPTION 'horsies_owe_notice: the channel name % is % bytes; pg_notify takes fewer than %',
            p_channel, octet_length(p_channel), c_channel_limit_bytes
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_payload IS NULL OR p_payload = '' THEN
        RAISE EXCEPTION 'horsies_owe_notice needs a payload on channel %: the empty payload is the gap notice',
            p_channel
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_payload) >= c_payload_limit_bytes THEN
        RAISE EXCEPTION 'horsies_owe_notice: the payload on channel % is % bytes; pg_notify takes fewer than %',
            p_channel, octet_length(p_payload), c_payload_limit_bytes
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    IF EXISTS (SELECT 1 FROM horsies_notice_overflow) THEN
        IF NOT EXISTS (SELECT 1 FROM horsies_notice_overflow AS f WHERE f.channel = p_channel) THEN
            INSERT INTO horsies_notice_overflow (channel) VALUES (p_channel);
        END IF;
        RETURN;
    END IF;

    v_id := nextval('horsies_notice_outbox_id');
    IF v_id % c_stride = 0 THEN
        SELECT o.id INTO v_oldest FROM horsies_notice_outbox AS o ORDER BY o.id LIMIT 1;
        IF v_id - v_oldest >= c_bound THEN
            INSERT INTO horsies_notice_overflow (channel) VALUES (p_channel);
            RETURN;
        END IF;
    END IF;
    INSERT INTO horsies_notice_outbox (id, channel, payload) VALUES (v_id, p_channel, p_payload);
END
$$;

-- horsies_send_owed_notices(p_limit): drains up to p_limit committed outbox rows and up to p_limit
-- overflow rows using FOR UPDATE SKIP LOCKED, sending pg_notify for each and committing with
-- synchronous_commit = off so the server notify lock never waits on WAL flush or standbys.
--
-- Refuses (22023) a NULL or non-positive limit, and refuses (55000) a transaction that already
-- holds a transaction id.
CREATE FUNCTION horsies_send_owed_notices(p_limit integer)
    RETURNS TABLE(notices_sent integer, gap_rows_taken integer)
    LANGUAGE plpgsql VOLATILE
    AS $$
DECLARE
    v_notice record;
    v_gap record;
    v_notices integer := 0;
    v_gap_rows integer := 0;
BEGIN
    IF p_limit IS NULL OR p_limit < 1 THEN
        RAISE EXCEPTION 'horsies_send_owed_notices needs a row limit of 1 or more, got %', p_limit
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_send_owed_notices runs in a transaction of its own; this one has the id %',
            pg_current_xact_id_if_assigned()
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    PERFORM set_config('synchronous_commit', 'off', true);

    FOR v_notice IN
        WITH taken AS (
            DELETE FROM horsies_notice_outbox AS o
            WHERE o.id = ANY (ARRAY(
                SELECT h.id FROM horsies_notice_outbox AS h ORDER BY h.id LIMIT p_limit FOR UPDATE SKIP LOCKED
            ))
            RETURNING o.id, o.channel, o.payload
        )
        SELECT t.channel, t.payload FROM taken AS t ORDER BY t.id
    LOOP
        PERFORM pg_notify(v_notice.channel, v_notice.payload);
        v_notices := v_notices + 1;
    END LOOP;

    FOR v_gap IN
        WITH taken AS (
            DELETE FROM horsies_notice_overflow AS f
            WHERE f.ctid = ANY (ARRAY(
                SELECT g.ctid FROM horsies_notice_overflow AS g LIMIT p_limit FOR UPDATE SKIP LOCKED
            ))
            RETURNING f.channel
        )
        SELECT t.channel, count(*)::integer AS row_count FROM taken AS t GROUP BY t.channel ORDER BY t.channel
    LOOP
        PERFORM pg_notify(v_gap.channel, '');
        v_gap_rows := v_gap_rows + v_gap.row_count;
    END LOOP;

    RETURN QUERY SELECT v_notices, v_gap_rows;
END
$$;
