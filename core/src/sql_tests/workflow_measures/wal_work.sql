-- The WAL work of one window of the connected database (pg_walinspect): the
-- records between two WAL positions that write a block of this database or
-- belong to a transaction that did, their bytes without full-page images,
-- their full-page image bytes, their commit records, and the B-tree leaf
-- entries that they insert (INSERT_LEAF, INSERT_POST and leaf page splits).
-- Records of other databases, records with no block in any database
-- (checkpoints, running transactions) and records of the system catalogs
-- (relfilenode below 16384: an autovacuum ANALYZE of a new database's
-- catalogs) are left out.
--
-- A window runs from one position to a later one, and the server must have
-- flushed its end: pg_walinspect fails for a window with no record. So a
-- caller takes each position in two statements, on a connection in autocommit:
-- SELECT bench_wal_mark(), whose commit writes a record and flushes the WAL up
-- to it, then SELECT pg_current_wal_flush_lsn(). The mark writes no block, so
-- the counts leave it out.
CREATE EXTENSION IF NOT EXISTS pg_walinspect;

CREATE FUNCTION bench_wal_mark()
RETURNS void
LANGUAGE sql VOLATILE AS $f$
-- For the whole transaction: its commit must wait for the flush.
SELECT set_config('synchronous_commit', 'on', true);
SELECT pg_logical_emit_message(true, 'bench_wal_mark', '');
$f$;

CREATE FUNCTION bench_wal_work(p_from pg_lsn, p_to pg_lsn)
RETURNS TABLE (records bigint, bytes_no_fpi bigint, fpi_bytes bigint, commits bigint, btree_entries bigint)
LANGUAGE sql STABLE AS $f$
WITH db AS (
    SELECT oid FROM pg_database WHERE datname = current_database()
),
blk AS MATERIALIZED (
    SELECT b.start_lsn, b.block_id, b.xid::text::bigint AS xid, b.reldatabase, b.resource_manager, b.record_type,
           CASE WHEN b.resource_manager = 'Btree' AND b.record_type LIKE 'SPLIT%' THEN b.description END AS description
    FROM pg_get_wal_block_info(p_from, p_to, false) b
    WHERE b.relfilenode >= 16384
),
rec AS MATERIALIZED (
    SELECT r.start_lsn, r.xid::text::bigint AS xid, r.resource_manager, r.record_type, r.record_length, r.fpi_length
    FROM pg_get_wal_records_info(p_from, p_to) r
),
mine AS MATERIALIZED (
    SELECT r.* FROM rec r
    WHERE r.start_lsn IN (SELECT start_lsn FROM blk WHERE reldatabase = (SELECT oid FROM db))
       OR (r.xid <> 0 AND r.xid IN (SELECT xid FROM blk WHERE reldatabase = (SELECT oid FROM db) AND xid <> 0))
)
SELECT
    (SELECT count(*) FROM mine),
    (SELECT coalesce(sum(record_length) - sum(fpi_length), 0) FROM mine)::bigint,
    (SELECT coalesce(sum(fpi_length), 0) FROM mine)::bigint,
    (SELECT count(*) FROM mine WHERE resource_manager = 'Transaction' AND record_type LIKE 'COMMIT%'),
    (SELECT count(*) FROM blk b
     WHERE b.block_id = 0
       AND b.reldatabase = (SELECT oid FROM db)
       AND b.resource_manager = 'Btree'
       AND (b.record_type IN ('INSERT_LEAF', 'INSERT_POST')
            OR (b.record_type LIKE 'SPLIT%' AND b.description LIKE 'level: 0%')))
$f$;

-- The same window by part: the relation of each record's first block (its
-- name with a leaf's suffix _c<class>_<range> cut, so the leaves of one table
-- add up) or, for a record with no block, its resource manager; then the
-- record type. Records, and bytes without full-page images.
CREATE FUNCTION bench_wal_by_part(p_from pg_lsn, p_to pg_lsn)
RETURNS TABLE (part text, records bigint, bytes_no_fpi bigint)
LANGUAGE sql STABLE AS $f$
WITH db AS (
    SELECT oid FROM pg_database WHERE datname = current_database()
),
blk AS MATERIALIZED (
    SELECT b.start_lsn, b.block_id, b.xid::text::bigint AS xid, b.reldatabase, b.relfilenode
    FROM pg_get_wal_block_info(p_from, p_to, false) b
    WHERE b.relfilenode >= 16384
),
rec AS MATERIALIZED (
    SELECT r.start_lsn, r.xid::text::bigint AS xid, r.resource_manager, r.record_type, r.record_length, r.fpi_length
    FROM pg_get_wal_records_info(p_from, p_to) r
),
mine AS MATERIALIZED (
    SELECT r.* FROM rec r
    WHERE r.start_lsn IN (SELECT start_lsn FROM blk WHERE reldatabase = (SELECT oid FROM db))
       OR (r.xid <> 0 AND r.xid IN (SELECT xid FROM blk WHERE reldatabase = (SELECT oid FROM db) AND xid <> 0))
),
first_block AS (
    SELECT DISTINCT ON (start_lsn) start_lsn, relfilenode
    FROM blk WHERE reldatabase = (SELECT oid FROM db)
    ORDER BY start_lsn, block_id
)
SELECT coalesce(regexp_replace(c.relname::text, '_c[0-9]+_[0-9]+', ''), m.resource_manager) || ' ' || m.record_type,
       count(*),
       sum(m.record_length - m.fpi_length)::bigint
FROM mine m
LEFT JOIN first_block f ON f.start_lsn = m.start_lsn
LEFT JOIN pg_class c ON c.relfilenode = f.relfilenode AND c.relfilenode <> 0
GROUP BY 1
ORDER BY 3 DESC
$f$;
