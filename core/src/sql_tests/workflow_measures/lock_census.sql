-- The lock census of the connected database: at the commit of each
-- transaction that writes a table with the trigger bench_note_locks, one row
-- per lock kind that its backend holds (pg_locks of its own pid), except the
-- census's own relations, the pg_locks view and the virtual transaction id.
-- A deferred constraint trigger runs at the commit, after every statement of
-- the transaction, so the row holds every lock that the transaction kept.
-- Each function binds the search path of the session that makes it: a session
-- of the core has another one, and the text of a relation name depends on it.
CREATE TABLE bench_lock_census (
    xid xid8 NOT NULL,
    noted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    locktype text NOT NULL,
    mode text NOT NULL,
    relation text,
    fastpath boolean NOT NULL,
    entries integer NOT NULL
);

CREATE INDEX bench_lock_census_xid ON bench_lock_census (xid);

CREATE FUNCTION bench_note_locks() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $f$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM bench_lock_census WHERE xid = pg_current_xact_id()) THEN
        INSERT INTO bench_lock_census (xid, locktype, mode, relation, fastpath, entries)
        SELECT pg_current_xact_id(), l.locktype, l.mode, l.relation::regclass::text, l.fastpath, count(*)::integer
        FROM pg_locks l
        WHERE l.pid = pg_backend_pid()
          AND l.locktype <> 'virtualxid'
          AND (l.relation IS NULL
               OR l.relation NOT IN ('bench_lock_census'::regclass, 'bench_lock_census_xid'::regclass,
                                     'pg_locks'::regclass))
        GROUP BY l.locktype, l.mode, l.relation, l.fastpath;
    END IF;
    RETURN NULL;
END
$f$;

-- One row per noted transaction, in commit order: the entries by kind (a lock
-- of the fast path is not an entry of the shared lock table) and the
-- relations that it holds in ROW EXCLUSIVE mode (the tables it wrote).
CREATE FUNCTION bench_lock_census_by_transaction()
RETURNS TABLE (xid text, noted_at double precision, advisory bigint, relation_fast_path bigint,
               relation_shared bigint, tuple bigint, transaction_id bigint, other_shared bigint, written text[])
LANGUAGE sql STABLE SET search_path FROM CURRENT AS $f$
SELECT c.xid::text,
       extract(epoch FROM min(c.noted_at))::double precision,
       coalesce(sum(c.entries) FILTER (WHERE c.locktype = 'advisory'), 0),
       coalesce(sum(c.entries) FILTER (WHERE c.locktype = 'relation' AND c.fastpath), 0),
       coalesce(sum(c.entries) FILTER (WHERE c.locktype = 'relation' AND NOT c.fastpath), 0),
       coalesce(sum(c.entries) FILTER (WHERE c.locktype = 'tuple'), 0),
       coalesce(sum(c.entries) FILTER (WHERE c.locktype = 'transactionid'), 0),
       coalesce(sum(c.entries) FILTER (WHERE c.locktype NOT IN ('advisory', 'relation', 'tuple', 'transactionid')
                                         AND NOT c.fastpath), 0),
       coalesce(array_agg(DISTINCT c.relation ORDER BY c.relation)
                FILTER (WHERE c.locktype = 'relation' AND c.mode = 'RowExclusiveLock'), '{}')
FROM bench_lock_census c
GROUP BY c.xid
ORDER BY min(c.noted_at)
$f$;
