-- Perennial 0.9.0 baseline bookkeeping helper functions that reference tables created in 0001_schema.sql.
--
-- Installed after 0001_schema.sql and 0002_row_rules.sql as part of the baseline, migration version 1.

------------------------------------------------------------------------------------------------------------------------
-- Post-commit owed notices (UNLOGGED outbox and overflow created in 0001_schema.sql)
------------------------------------------------------------------------------------------------------------------------

-- perennial_owe_notice(p_channel, p_payload): records one owed notice in perennial_notice_outbox inside
-- the writing transaction without calling pg_notify.
--
-- Refuses (22023) a NULL/empty channel, channel >= 64 bytes, NULL/empty payload (empty payload is
-- reserved for gap notices), or payload >= 8000 bytes. When the outbox span reaches 65536 (checked
-- every 1024 ids, and at each id while perennial_notice_overflow holds a row), the notice is not
-- stored: the channel needs a row in perennial_notice_overflow, for which a drain sends a gap notice.
-- The transaction holds the row that is there (FOR KEY SHARE) until it ends, so that no drain takes
-- the row before the write commits; with no row that it can hold, it inserts its own. One committed
-- row for each channel is enough for any number of writes with no drain, so the table stays small.
CREATE FUNCTION perennial_owe_notice(p_channel text, p_payload text) RETURNS void
    LANGUAGE plpgsql VOLATILE
    AS $$
DECLARE
    c_bound CONSTANT bigint := 65536;
    c_stride CONSTANT bigint := 1024;
    c_channel_limit_bytes CONSTANT integer := 64;
    c_payload_limit_bytes CONSTANT integer := 8000;
    v_id bigint;
    v_oldest bigint;
    v_row_held boolean;
BEGIN
    IF p_channel IS NULL OR p_channel = '' THEN
        RAISE EXCEPTION 'perennial_owe_notice needs a channel name'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF pg_catalog.octet_length(p_channel) >= c_channel_limit_bytes THEN
        RAISE EXCEPTION 'perennial_owe_notice: the channel name % is % bytes; pg_notify takes fewer than %',
            p_channel, pg_catalog.octet_length(p_channel), c_channel_limit_bytes
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_payload IS NULL OR p_payload = '' THEN
        RAISE EXCEPTION 'perennial_owe_notice needs a payload on channel %: the empty payload is the gap notice',
            p_channel
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF pg_catalog.octet_length(p_payload) >= c_payload_limit_bytes THEN
        RAISE EXCEPTION 'perennial_owe_notice: the payload on channel % is % bytes; pg_notify takes fewer than %',
            p_channel, pg_catalog.octet_length(p_payload), c_payload_limit_bytes
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    v_id := pg_catalog.nextval('perennial.perennial_notice_outbox_id'::regclass);
    IF v_id % c_stride = 0 OR EXISTS (SELECT 1 FROM perennial.perennial_notice_overflow) THEN
        SELECT o.id INTO v_oldest FROM perennial.perennial_notice_outbox AS o ORDER BY o.id LIMIT 1;
        IF v_id - v_oldest >= c_bound THEN
            BEGIN
                PERFORM 1 FROM perennial.perennial_notice_overflow AS f
                WHERE f.channel = p_channel
                LIMIT 1
                FOR KEY SHARE SKIP LOCKED;
                v_row_held := FOUND;
            EXCEPTION WHEN serialization_failure THEN
                -- a transaction with one snapshot (REPEATABLE READ) can see a row that a drain took since
                v_row_held := false;
            END;
            IF NOT v_row_held THEN
                INSERT INTO perennial.perennial_notice_overflow (channel) VALUES (p_channel);
            END IF;
            RETURN;
        END IF;
    END IF;
    INSERT INTO perennial.perennial_notice_outbox (id, channel, payload) VALUES (v_id, p_channel, p_payload);
END
$$;

-- perennial_send_owed_notices(p_limit): drains up to p_limit committed outbox rows and up to p_limit
-- overflow rows using FOR UPDATE SKIP LOCKED, sending pg_notify for each and committing with
-- synchronous_commit = off so the server notify lock never waits on WAL flush or standbys. A write
-- that is still open can hold an overflow row, which then stays: the drain sends the gap notice of
-- its channel all the same, for the writes that committed, and a drain after the commit of that
-- write sends it again.
--
-- Refuses (22023) a NULL or non-positive limit, and refuses (55000) a transaction that already
-- holds a transaction id.
CREATE FUNCTION perennial_send_owed_notices(p_limit integer)
    RETURNS TABLE(notices_sent integer, gap_rows_taken integer)
    LANGUAGE plpgsql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
DECLARE
    v_notice record;
    v_gap record;
    v_notices integer := 0;
    v_gap_rows integer := 0;
BEGIN
    IF p_limit IS NULL OR p_limit < 1 THEN
        RAISE EXCEPTION 'perennial_send_owed_notices needs a row limit of 1 or more, got %', p_limit
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN
        RAISE EXCEPTION 'perennial_send_owed_notices runs in a transaction of its own; this one has the id %',
            pg_current_xact_id_if_assigned()
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    PERFORM set_config('synchronous_commit', 'off', true);

    FOR v_notice IN
        WITH taken AS (
            DELETE FROM perennial_notice_outbox AS o
            WHERE o.id = ANY (ARRAY(
                SELECT h.id FROM perennial_notice_outbox AS h ORDER BY h.id LIMIT p_limit FOR UPDATE SKIP LOCKED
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
            DELETE FROM perennial_notice_overflow AS f
            WHERE f.ctid = ANY (ARRAY(
                SELECT g.ctid FROM perennial_notice_overflow AS g LIMIT p_limit FOR UPDATE SKIP LOCKED
            ))
            RETURNING f.channel
        ),
        overflowed AS (
            SELECT t.channel, 1 AS taken_rows FROM taken AS t
            UNION ALL
            SELECT r.channel, 0 FROM perennial_notice_overflow AS r
        )
        SELECT o.channel, sum(o.taken_rows)::integer AS row_count
        FROM overflowed AS o
        GROUP BY o.channel
        ORDER BY o.channel
    LOOP
        PERFORM pg_notify(v_gap.channel, '');
        v_gap_rows := v_gap_rows + v_gap.row_count;
    END LOOP;

    RETURN QUERY SELECT v_notices, v_gap_rows;
END
$$;
