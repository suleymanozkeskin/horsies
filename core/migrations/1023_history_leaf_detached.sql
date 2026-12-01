-- Migration 1023: a move to history whose leaf is detached, or being detached, is refused with 55H01 (history leaf
-- missing), a code of class 55 that every client reads as retryable, in place of the 23514 of partition routing.
--
-- horsies_require_history_leaf(p_class_key text, p_terminal_at timestamptz): refuse a move whose row no attached
-- history leaf takes, before the row is written, with SQLSTATE 55H01.
--
-- The leaf that takes a row: under the class partition horsies_task_history_<class key>, the static leaf
-- horsies_task_history_forever_open for the forever class, else the daily leaf
-- horsies_history_leaf_name(<class key>, <UTC day of p_terminal_at>) (as in migration 1000).
-- The check reads the two relation names (to_regclass, the system catalog cache) and the attachment of the leaf
-- (the catalog pg_inherits by inhrelid, with the AccessShareLock of a catalog read): no table of horsies, and no lock
-- of its own.
-- Refusals, each 55H01. The message names the class and the missing range, the UTC day of p_terminal_at as
-- [lower, upper) in ISO 8601 UTC; DETAIL names the cause; HINT names what ends it.
-- - The class partition or the leaf does not exist: the next coverage pass (the schema install, the worker start, the
--   reaper) creates the leaf, and the same move then succeeds.
-- - The leaf exists, and it is not a partition of its class partition (retention detached it, or a detach out of
--   band), or its detach is pending (a DETACH ... CONCURRENTLY that did not finish). Partition routing refuses such a
--   row with 23514, whose class is permanent and which names no constraint, so no client could tell it from a CHECK
--   of the row. The refusal is checked here, before the insert, not caught after it: a caught error needs a
--   subtransaction in every move, and each subtransaction that writes takes its own transaction id (up to 64 in one
--   statement of horsies_complete_tasks_fused).
-- Race: each caller holds the shared leaf lock of the row's leaf (horsies_task_history_leaf_lock_key) before this
-- check, and retention takes that lock exclusively, with a try-lock, for a detach and for its finalize. So the
-- attachment that the check reads holds until the insert. A DETACH ... CONCURRENTLY out of band takes no leaf lock:
-- its 23514 stays possible. A plain DETACH out of band waits for the move's lock on the class partition.
-- Callers: horsies_move_task_to_history and horsies_move_tasks_to_history (migration 1001), after their other
-- refusals and right before their insert.
-- Returns: nothing.
CREATE OR REPLACE FUNCTION horsies_require_history_leaf(p_class_key text, p_terminal_at timestamp with time zone) RETURNS void
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE
    v_day timestamp with time zone;
    v_partition text;
    v_leaf text;
    v_partition_oid oid;
    v_leaf_oid oid;
    v_attached_parent oid;
    v_detach_pending boolean;
    v_missing text;
    v_hint text;
BEGIN
    v_day := date_trunc('day', p_terminal_at, 'UTC');
    v_partition := 'horsies_task_history_' || p_class_key;
    IF p_class_key = 'forever' THEN
        v_leaf := 'horsies_task_history_forever_open';
    ELSE
        v_leaf := horsies_history_leaf_name(p_class_key, v_day);
    END IF;
    v_partition_oid := to_regclass(v_partition)::oid;
    v_leaf_oid := to_regclass(v_leaf)::oid;
    IF v_partition_oid IS NULL THEN
        v_missing := format('the class partition %s does not exist: the class is not registered', v_partition);
        v_hint := 'The schema install, the worker start and the reaper create the leaves of the current UTC day '
                  'and of the lookahead for the classes of their retention config; run one of them for this '
                  'class, then repeat the write.';
    ELSIF v_leaf_oid IS NULL THEN
        v_missing := format('the leaf %s does not exist', v_leaf);
        v_hint := 'The schema install, the worker start and the reaper create the leaves of the current UTC day '
                  'and of the lookahead for the classes of their retention config; run one of them for this '
                  'class, then repeat the write.';
    ELSE
        SELECT i.inhparent, i.inhdetachpending INTO v_attached_parent, v_detach_pending
        FROM pg_inherits AS i
        WHERE i.inhrelid = v_leaf_oid;
        IF NOT FOUND OR v_attached_parent <> v_partition_oid THEN
            v_missing := format('the leaf %s is not attached to %s: it was detached', v_leaf, v_partition);
        ELSIF v_detach_pending THEN
            v_missing := format('the leaf %s is being detached from %s', v_leaf, v_partition);
        ELSE
            RETURN;
        END IF;
        v_hint := 'Partition routing takes no row into a leaf that is detached or being detached. Repeat the write '
                  'once the detach has ended and a coverage pass covers the day.';
    END IF;
    RAISE EXCEPTION 'no task-history leaf of class % covers [%, %)',
        p_class_key,
        to_char(v_day AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
        to_char((v_day + interval '1 day') AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
        USING ERRCODE = '55H01',
              DETAIL = v_missing,
              HINT = v_hint;
END
$$;
