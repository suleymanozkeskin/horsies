-- horsies schema migration 1031: a published history reader refuses a missing leaf with 55H01.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row, and the same
-- transaction publishes the readers (horsies_publish_history_readers) after the text. A database that applied an
-- older text of migration 1031 is refused by the checksum.
--
-- Each published reader names each leaf of the manifest in its body. A leaf relation dropped outside the library
-- (DROP TABLE on the leaf) keeps its catalog row and stays in the readers until the next publication. A probe of
-- the dropped relation fails with 42P01 (undefined_table), which every catalog reads as permanent. The duplicate
-- guard probes every leaf of the coverage horizon, so every terminal write of every class failed for good until the
-- next coverage pass, and a repeat send, a send in a caller's transaction, a cancel and a history read of an absent
-- id failed for good too.
--
-- Changes:
-- - horsies_render_history_reader: the history section of each reader (the pruned probes, the fallback probes and
--   the probes of an id that is not a UUIDv7) runs in one PL/pgSQL block. Its handler takes undefined_table only and
--   raises SQLSTATE 55H01 (history leaf missing, class 55, transient) with the message "history leaf missing:
--   <reader signature> probes a leaf whose relation does not exist", DETAIL the message of the failed probe (it
--   names the relation), and a HINT that the next coverage pass creates the leaf again or publishes the readers
--   without it. The live probe of the detail and the result readers and the read of the clock exceptions of the
--   duplicate guard stay outside the block: there a 42P01 means that the session does not see the schema, and it
--   stays 42P01. An empty manifest renders no history section, so no block. The block writes nothing, so it takes
--   no transaction id. The argument list and the result are unchanged.
-- - horsies_history_reader_stamp: renderer version 3 (horsies:manifest:3:<sha256>). The rendered text changed, so
--   a reader of version 2 is stale: the publication of this migration replaces it.
-- - The four readers (horsies_task_history_duplicate_staged, horsies_task_provenance_staged,
--   horsies_task_detail_staged, horsies_task_result_staged) are published again in the transaction of this
--   migration with the new renderer, so they refuse a missing leaf from its commit on.
-- - Each caller of a reader gains the refusal 55H01 for a leaf that the reader names and whose relation is gone, in
--   place of 42P01: the moves to history (horsies_move_task_to_history, horsies_move_tasks_to_history, and every
--   terminal write and cancel that moves a task), horsies_enqueue_task (a REPEAT send), horsies_send_in,
--   horsies_rerun_in, horsies_rerun_in_refusal, horsies_cancel_task, horsies_terminalization_miss,
--   horsies_command_result, horsies_rerun_command_result, horsies_rerun_source_read, horsies_monitoring_task_detail,
--   horsies_workflow_settle_ended_node and horsies_run_claim_states. As for the missing target leaf of a move
--   (horsies_require_history_leaf), nothing of the refused statement committed, and the same statement succeeds
--   after the next coverage pass. Nothing else of these functions changes.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control. The comment above each function in this file, with the comment of the migration that
-- it names, is the contract of that function from this migration on.
--
-- Locks: none on a table. CREATE OR REPLACE FUNCTION locks only the function rows of the catalog. The publication in
-- the same transaction takes the publication lock and rewrites the manifest rows and the four readers. The migration
-- writes no other row.


------------------------------------------------------------------------------------------------------------------------
-- Reader publication
------------------------------------------------------------------------------------------------------------------------

-- horsies_history_reader_stamp(): the contract of the comment above its definition in
-- core/baseline/0008_history_maintenance_functions.sql,
-- with this change: the renderer version is 3. Renderer version 3 is the reader bodies of
-- horsies_render_history_reader of this migration (version 2 had no refusal of a missing leaf).
CREATE OR REPLACE FUNCTION horsies_history_reader_stamp() RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT 'horsies:manifest:3:' || encode(sha256(convert_to(COALESCE(
        string_agg(
            concat_ws(
                '|',
                m.leaf_name,
                m.probe_position,
                m.lower_bound_kind,
                COALESCE(extract(epoch FROM m.lower_anchor)::text, '-'),
                extract(epoch FROM m.upper_anchor)
            ),
            ',' ORDER BY m.probe_position
        ),
        ''
    ), 'UTF8')), 'hex')
    FROM horsies_task_lookup_manifest AS m
$$;

-- horsies_render_history_reader(p_reader text): the contract of the comment above its definition in
-- core/baseline/0008_history_maintenance_functions.sql,
-- with these changes: each reader with a history section runs that section in one block that turns undefined_table
-- (42P01) into SQLSTATE 55H01. MESSAGE: "history leaf missing: <signature of the reader, as
-- horsies_history_reader_signatures() names it> probes a leaf whose relation does not exist". DETAIL: SQLERRM of the
-- failed probe, which names the relation. HINT: the next coverage pass creates the leaf again or publishes the readers
-- without it. No other SQLSTATE is caught. The live probe and the read of the clock exceptions run outside the block.
-- A probe that found the id before the missing leaf still answers; no path answers absent after a failed probe.
-- Readers that the block refuses return no row. The block only reads, so it takes no transaction id.
CREATE OR REPLACE FUNCTION horsies_render_history_reader(p_reader text) RETURNS text
    LANGUAGE plpgsql STABLE
    SET "TimeZone" TO 'UTC'
    AS $renderer$
DECLARE
    v_header text;
    v_declare text := '';
    v_live_probe text := '';
    v_probe text;
    v_absence text;
    v_with_fallback boolean;
    v_pruned text;
    v_fallback text := '';
    v_any_id text;
    v_history_section text := '';
BEGIN
    CASE p_reader
        WHEN 'DUPLICATE_GUARD' THEN
            v_header := 'horsies_task_history_duplicate_staged(p_task_id uuid) RETURNS boolean';
            v_probe := $probe$
            PERFORM 1 FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN TRUE;
            END IF;$probe$;
            v_absence := 'RETURN EXISTS (SELECT 1 FROM horsies_task_history_clock_exceptions AS e '
                || 'WHERE e.task_id = p_task_id);';
            v_with_fallback := FALSE;
        WHEN 'PROVENANCE' THEN
            v_header := 'horsies_task_provenance_staged(p_task_id uuid) RETURNS TABLE(task_id uuid, status text, '
                || 'terminal_at timestamp with time zone, terminalization_kind text, is_workflow_task boolean, '
                || 'command_fingerprint_version smallint, command_fingerprint bytea, '
                || 'sent_at timestamp with time zone)';
            v_probe := $probe$
            RETURN QUERY SELECT h.task_id, h.status::text, h.terminal_at, h.terminalization_kind::text,
                h.is_workflow_task, h.command_fingerprint_version, h.command_fingerprint, h.sent_at
            FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN;
            END IF;$probe$;
            v_absence := 'RETURN;';
            v_with_fallback := TRUE;
        WHEN 'DETAIL' THEN
            v_header := 'horsies_task_detail_staged(p_task_id uuid) RETURNS TABLE(location text, '
                || 'task_row horsies_task_history)';
            v_declare := E'\n    v_row horsies_task_history;';
            v_live_probe := $probe$
    IF EXISTS (SELECT 1 FROM horsies_tasks AS t WHERE t.id = p_task_id) THEN
        RETURN QUERY SELECT 'LIVE'::text, NULL::horsies_task_history;
        RETURN;
    END IF;$probe$;
            v_probe := $probe$
            SELECT h.* INTO v_row FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN QUERY SELECT 'HISTORY'::text, v_row;
                RETURN;
            END IF;$probe$;
            v_absence := 'RETURN;';
            v_with_fallback := TRUE;
        WHEN 'RESULT' THEN
            v_header := 'horsies_task_result_staged(p_task_id uuid) RETURNS TABLE(location text, status text, '
                || 'failed_reason text, result_envelope_version smallint, result_payload bytea, '
                || 'result_digest bytea, task_name text)';
            v_live_probe := $probe$
    RETURN QUERY SELECT 'LIVE'::text, t.status::text, NULL::text, NULL::smallint, NULL::bytea, NULL::bytea,
        t.task_name::text
    FROM horsies_tasks AS t WHERE t.id = p_task_id;
    IF FOUND THEN
        RETURN;
    END IF;$probe$;
            v_probe := $probe$
            RETURN QUERY SELECT 'HISTORY'::text, h.status::text, h.final_failed_reason,
                h.result_envelope_version, h.result_payload, h.result_digest, h.task_name::text
            FROM %1$I AS h WHERE h.task_id = p_task_id;
            IF FOUND THEN
                RETURN;
            END IF;$probe$;
            v_absence := 'RETURN;';
            v_with_fallback := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_render_history_reader: unknown reader %', p_reader
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    SELECT
        string_agg(
            format(E'\n        IF v_effective_birth < %L::timestamptz THEN%s\n        END IF;', m.upper_anchor,
                   format(v_probe, m.leaf_name)),
            '' ORDER BY m.probe_position
        ),
        string_agg(format(v_probe, m.leaf_name), '' ORDER BY m.probe_position DESC)
    INTO v_pruned, v_any_id
    FROM horsies_task_lookup_manifest AS m;

    IF v_with_fallback THEN
        SELECT string_agg(
            format(E'\n        IF v_effective_birth >= %L::timestamptz THEN%s\n        END IF;', m.upper_anchor,
                   format(v_probe, m.leaf_name)),
            '' ORDER BY m.probe_position DESC
        )
        INTO v_fallback
        FROM horsies_task_lookup_manifest AS m;
    END IF;

    IF v_pruned IS NOT NULL THEN
        v_history_section := format(
            $section$
    BEGIN
    v_birth_at := horsies_uuid7_birth(p_task_id);
    IF v_birth_at IS NOT NULL THEN
        v_effective_birth := v_birth_at - interval '5 seconds';%s%s
    ELSE%s
    END IF;
    EXCEPTION WHEN undefined_table THEN
        RAISE EXCEPTION 'history leaf missing: %s probes a leaf whose relation does not exist'
            USING ERRCODE = '55H01', DETAIL = SQLERRM,
                HINT = 'The next coverage pass creates the leaf again or publishes the readers without it.';
    END;$section$,
            v_pruned, COALESCE(v_fallback, ''), v_any_id,
            (SELECT s.signature FROM horsies_history_reader_signatures() AS s WHERE s.reader = p_reader)
        );
    END IF;

    RETURN format(
        $function$CREATE OR REPLACE FUNCTION %s
    LANGUAGE plpgsql STABLE STRICT
    SET enable_seqscan TO 'off'
    AS $reader$
#variable_conflict use_column
DECLARE%s
    v_birth_at timestamp with time zone;
    v_effective_birth timestamp with time zone;
BEGIN%s%s
    %s
END
$reader$$function$,
        v_header, v_declare, v_live_probe, v_history_section, v_absence
    );
END
$renderer$;
