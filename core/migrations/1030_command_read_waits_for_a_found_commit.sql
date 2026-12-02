-- horsies schema migration 1030: a command read waits for synchronous replication only when it found a commit.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1030 is refused by the checksum.
--
-- Migration 1027 made each answer of horsies_command_result and horsies_rerun_command_result call
-- horsies_commit_waits_for_replication before its first read. An answer NOT_RECORDED reports no commit: the read found
-- no answer row and no task. Its call took a transaction id, wrote one WAL record and waited for the synchronous
-- standbys, with nothing to wait for. A caller that reads a command id again and again until its transaction commits
-- paid that for each read.
--
-- Changes:
-- - horsies_command_result: calls horsies_commit_waits_for_replication in the answers ANSWER and TASK only, after the
--   read that found the answer row or the task. The answer NOT_RECORDED takes no transaction id and writes no WAL.
-- - horsies_rerun_command_result: the same, in the answers ANSWER, TASK from the live table and TASK from history.
-- - Both functions keep their argument list, their result, VOLATILE (the answers ANSWER and TASK write WAL) and every
--   other statement.
--
-- The commit of the caller writes its commit record after the read, so the wait for that record covers every commit
-- that the read saw, wherever in the function the call is. A commit that the read did not see (a transaction that
-- commits after the read) waits for the standbys at its own commit, and a later read finds it.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control. The comment above each function in this file, with the comment of the migration that
-- it names, is the contract of that function from this migration on.
--
-- Locks: none on a table. CREATE OR REPLACE FUNCTION locks only the function rows of the catalog. The migration writes
-- no row.


------------------------------------------------------------------------------------------------------------------------
-- The command reads
------------------------------------------------------------------------------------------------------------------------

-- horsies_command_result: the contract of the comment above its definition in
-- core/migrations/1019_send_in.sql,
-- with these changes: the function is VOLATILE, and the answers ANSWER and TASK call
-- horsies_commit_waits_for_replication after the read that found them, so each commits with a wait for synchronous
-- replication: one WAL record and no row. The answer NOT_RECORDED takes no transaction id and writes nothing.
CREATE OR REPLACE FUNCTION horsies_command_result(p_command_id uuid)
RETURNS TABLE(source text, command_kind text, answer text, subject_task_id uuid)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_answer horsies_command_answers;
BEGIN
    IF p_command_id IS NULL THEN
        RAISE EXCEPTION 'horsies_command_result: the command id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT a.* INTO v_answer
    FROM horsies_command_answers a
    WHERE a.command_id = p_command_id
      AND (a.expires_at IS NULL OR a.expires_at > statement_timestamp());
    IF FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        RETURN QUERY SELECT 'ANSWER'::text, v_answer.command_kind::text, v_answer.answer::text,
            v_answer.subject_task_id;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_command_id)) THEN
        PERFORM horsies_commit_waits_for_replication();
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::text, NULL::text, NULL::uuid;
END
$$;

-- horsies_rerun_command_result: the contract of the comment above its definition in
-- core/migrations/1021_rerun_in.sql,
-- with these changes: the function is VOLATILE, and the answers ANSWER, TASK from the live table and TASK from history
-- call horsies_commit_waits_for_replication after the read that found them, so each commits with a wait for
-- synchronous replication: one WAL record and no row. The answer NOT_RECORDED takes no transaction id and writes
-- nothing.
CREATE OR REPLACE FUNCTION horsies_rerun_command_result(p_command_id uuid)
RETURNS TABLE(
    source text,
    command_kind text,
    answer text,
    subject_task_id uuid,
    answer_detail text,
    source_task_id uuid,
    rerun_of_task_id uuid,
    rerun_root_task_id uuid
)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_answer horsies_command_answers;
    v_rerun_of uuid;
    v_rerun_root uuid;
    v_detail record;
BEGIN
    IF p_command_id IS NULL THEN
        RAISE EXCEPTION 'horsies_rerun_command_result: the command id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT a.* INTO v_answer
    FROM horsies_command_answers a
    WHERE a.command_id = p_command_id
      AND (a.expires_at IS NULL OR a.expires_at > statement_timestamp());
    IF FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        RETURN QUERY SELECT 'ANSWER'::text, v_answer.command_kind::text, v_answer.answer::text,
            v_answer.subject_task_id, v_answer.answer_detail, v_answer.source_task_id, NULL::uuid, NULL::uuid;
        RETURN;
    END IF;
    SELECT t.rerun_of_task_id, t.rerun_root_task_id INTO v_rerun_of, v_rerun_root
    FROM horsies_tasks t
    WHERE t.id = p_command_id;
    IF FOUND THEN
        PERFORM horsies_commit_waits_for_replication();
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid, v_rerun_of,
            v_rerun_root;
        RETURN;
    END IF;
    SELECT d.location, d.task_row INTO v_detail FROM horsies_task_detail_staged(p_command_id) AS d;
    IF FOUND AND v_detail.location = 'HISTORY' THEN
        PERFORM horsies_commit_waits_for_replication();
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid,
            (v_detail.task_row).rerun_of_task_id, (v_detail.task_row).rerun_root_task_id;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid, NULL::uuid,
        NULL::uuid;
END
$$;
