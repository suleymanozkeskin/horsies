//! Fenced synchronous live output chunk appends and leaf-named reads for
//! running task attempts (`perennial_task_run_output`).
//!
//! Each append runs in a single synchronous `READ COMMITTED` transaction:
//! 1. Locks the live entry in `perennial_attempt_queue` `FOR KEY SHARE` under
//!    `(task_run_id, retention_class_id, worker_id, claim_generation, attempt)`
//!    in `state IN (3, 5)` so every committed chunk orders strictly before the
//!    attempt's end while permitting concurrent stop requests (`state 3 -> 5`).
//! 2. Gives the row the number after the last row of the attempt and adds its
//!    bytes to `bytes_through` (`bigint`, `i64`). The database gives the number,
//!    so a write that failed leaves no gap, and the writes of a later claim of
//!    the attempt follow the ones of the claim before it.
//! 3. Holds the 64 KiB (`OUTPUT_CHUNK_BYTES_MAXIMUM = 65,536`) ceiling of a chunk and
//!    the output limit of the task ([`OutputLimit`]). The chunk that would pass the limit,
//!    or take the last chunk number, is not stored: the same statement writes the end
//!    marker (kind 2) in its place, and nothing follows it.
//!
//! Readers query the exact partition leaf (`perennial_task_run_output_c<class>_<YYYYMMDD>`)
//! naming both primary-key columns `(task_run_id, retention_class_id)` inside a
//! single `REPEATABLE READ` snapshot paired with an end-existence check so
//! `attempt_ended = true` never hides a late chunk. Missing leaves (`42P01`)
//! are returned explicitly rather than surfaced as raw SQL failures.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{
    is_undefined_table, load_retention_classes_in, load_retention_classes_on, registered_class,
    retention_leaf_name,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, query_unnamed_in, query_unnamed_on, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::{codec_root_of_task_run_on, CodecRootRead};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, RefusalCause, Row, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::{
    OUTPUT_CHUNK_BYTES_MAXIMUM, OUTPUT_READ_BYTES_MAXIMUM, OUTPUT_READ_CHUNKS_MAXIMUM,
};
use perennial_core_model::core::lifecycle::{AttemptFence, MAX_TASK_ATTEMPTS};
use perennial_core_model::core::task::{OutputLimit, OUTPUT_CHUNK_ROW_BYTES};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, ValueErased,
};

pub(crate) mod cut_outputs;

static OUTPUT_CHECKOUT_TAG: TypedStatement =
    TypedStatement::new("output_chunks_checkout", "SELECT 1", &[]);

/// Row kind in `perennial_task_run_output.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputChunkKind {
    /// Kind 1: a data chunk carrying 1..=65,537 stored bytes (65,536 chunk bytes and the codec header).
    Chunk,
    /// Kind 2: the end marker (`data IS NULL`): the output of the attempt was cut here.
    EndMarker,
}

impl OutputChunkKind {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Chunk => 1,
            Self::EndMarker => 2,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Chunk),
            2 => Some(Self::EndMarker),
            _ => None,
        }
    }
}

/// Request to append one synchronous live output chunk for a running attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendOutputChunkRequest {
    pub fence: AttemptFence,
    pub retention_class_id: i16,
    /// Plain chunk bytes prior to [`ValueCodec`] framing (must be non-empty).
    pub data: Vec<u8>,
    /// Codec root passed to [`ValueCodec`]: the codec root of the task run's
    /// tree ([`perennial_core_model::core::value_codec::value_tree_root`]). The attempt
    /// carries it, so the append reads no statement for it.
    pub codec_root: CodecRoot,
    /// The output limit of the task of the attempt.
    pub limit: OutputLimit,
}

/// Outcome of appending an output chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppendOutputOutcome {
    /// The chunk is stored and committed.
    Appended {
        seq: i32,
        written_at: DateTime<Utc>,
        bytes_through: i64,
    },
    /// The chunk would pass the output limit of the task, or take the last chunk number. It is not
    /// stored; the end marker is, with the number `seq`, and it is committed.
    CutHere { seq: i32 },
    /// Attempt fence did not match an active (`state IN (3, 5)`) queue entry.
    AttemptNotRunning,
    /// The output of the attempt was cut before: its last row is the end marker. Nothing was written.
    OutputEnded,
    /// Target `perennial_task_run_output` leaf table does not exist (`42P01`).
    MissingLeaf { leaf_name: String },
    /// The leaf table holds as many blocks as PostgreSQL allows (`54000`), so nothing was written,
    /// also no end marker.
    TableFull { leaf_name: String },
}

/// Request to read ordered output chunks from a task run attempt leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOutputChunksRequest {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub attempt: i16,
    /// Exclusive lower bound on sequence numbers (`0` reads from chunk `1`).
    pub after_seq: i32,
    /// Maximum chunks returned in one call (`1..=OUTPUT_READ_CHUNKS_MAXIMUM`).
    pub max_chunks: usize,
    /// Maximum total decoded+stored payload bytes returned in one call (`1..=OUTPUT_READ_BYTES_MAXIMUM`).
    pub max_bytes: usize,
    /// Codec root passed to [`ValueCodec`]. `None` reads the task run's codec root
    /// ([`perennial_core_model::core::value_codec::value_tree_root`]) from its rows.
    pub codec_root: Option<CodecRoot>,
}

impl ReadOutputChunksRequest {
    /// Construct a read request with default per-call read caps (`1,000` chunks / `4 MiB`).
    pub const fn new(
        task_run_id: Uuid,
        retention_class_id: i16,
        attempt: i16,
        after_seq: i32,
    ) -> Self {
        Self {
            task_run_id,
            retention_class_id,
            attempt,
            after_seq,
            max_chunks: OUTPUT_READ_CHUNKS_MAXIMUM,
            max_bytes: OUTPUT_READ_BYTES_MAXIMUM,
            codec_root: None,
        }
    }
}

/// Payload carried by one decoded output row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputChunkData {
    /// Decoded plain chunk bytes.
    Decoded(Vec<u8>),
    /// Stored chunk existed, but its encryption key was erased by [`ValueCodec`].
    Erased(ValueErased),
    /// Explicit end-of-output marker (`kind = 2`).
    EndMarker,
}

/// One output row read from `perennial_task_run_output`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputChunkRow {
    pub seq: i32,
    pub written_at: DateTime<Utc>,
    pub bytes_through: i64,
    pub kind: OutputChunkKind,
    pub data: OutputChunkData,
}

/// Result of reading live output chunks for one attempt in a single snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOutputOutcome {
    /// Chunks available after `after_seq`, together with whether more rows remain
    /// beyond the per-call bound and whether the attempt has already ended.
    Chunks {
        chunks: Vec<OutputChunkRow>,
        has_more: bool,
        attempt_ended: bool,
    },
    /// Target `perennial_task_run_output` leaf table does not exist (`42P01`).
    MissingLeaf { leaf_name: String },
}

/// Errors produced by live output chunk operations.
#[derive(Debug, thiserror::Error)]
pub enum OutputChunkError {
    #[error("output chunk data must be non-empty")]
    EmptyChunk,
    #[error("output chunk attempt must be in 1..={MAX_TASK_ATTEMPTS}, got {attempt}")]
    InvalidAttempt { attempt: i16 },
    #[error("output read after_seq must be >= 0, got {after_seq}")]
    InvalidAfterSeq { after_seq: i32 },
    #[error("encoded output chunk of {actual} bytes exceeds per-chunk limit of {limit} bytes")]
    ChunkTooLarge { actual: usize, limit: usize },
    #[error(
        "invalid output read bounds: max_chunks={max_chunks} (1..={OUTPUT_READ_CHUNKS_MAXIMUM}), \
         max_bytes={max_bytes} (1..={OUTPUT_READ_BYTES_MAXIMUM})"
    )]
    InvalidReadBounds { max_chunks: usize, max_bytes: usize },
    #[error("output chunk codec error: {0}")]
    Codec(#[from] ValueCodecError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<ContractBreach> for OutputChunkError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(breach.into())
    }
}

/// Appends one live output chunk synchronously under the running attempt's fence.
///
/// Enforces the per-chunk stored byte cap (`OUTPUT_CHUNK_BYTES_MAXIMUM` chunk bytes and the codec header)
/// and the output limit of the request. The append writes the chunk or the end marker, never both.
pub async fn append_output_chunk(
    pool: &CorePool,
    log: StatementLog,
    request: &AppendOutputChunkRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    if request.data.is_empty() {
        return Err(OutputChunkError::EmptyChunk);
    }

    let ctx = CodecContext::new(CodecRole::OutputChunk, request.codec_root);
    let stored = encode_stored_bytes(
        codec,
        &request.data,
        &ctx,
        Some(CodecRole::OutputChunk.max_stored_bytes()),
    )
    .map_err(|err| match err {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            OutputChunkError::ChunkTooLarge { actual, limit }
        }
        other @ (ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_)) => OutputChunkError::Codec(other),
    })?;
    if stored.len() > CodecRole::OutputChunk.max_stored_bytes() {
        return Err(OutputChunkError::ChunkTooLarge {
            actual: stored.len(),
            limit: CodecRole::OutputChunk.max_stored_bytes(),
        });
    }

    let row = NewOutputRow {
        fence: request.fence,
        retention_class_id: request.retention_class_id,
        stored_data: stored.as_slice(),
        limit: request.limit,
    };
    append_output_row(pool, log, &row).await
}

/// One chunk to append to the output of a running attempt.
struct NewOutputRow<'a> {
    fence: AttemptFence,
    retention_class_id: i16,
    stored_data: &'a [u8],
    limit: OutputLimit,
}

/// What one try of an append found.
enum AppendTry {
    /// The append is decided.
    Decided(AppendOutputOutcome),
    /// Another write of the attempt took the number first and committed. The
    /// next try reads its row and takes the number after it.
    NumberTaken,
}

const APPEND_STATEMENT: &str = "output_chunks_append_leaf";

/// The greatest number of a chunk. The end marker takes the number after the last chunk, so it
/// always has one in the `integer` column.
const LAST_CHUNK_NUMBER: i32 = i32::MAX - 1;

/// The append to the leaf `leaf_name`: locks the entry of the attempt and
/// inserts the row with the number after the last row. The row is the chunk when it stays within
/// the limit `$7`, else the end marker.
fn append_sql(leaf_name: &str) -> String {
    format!(
        "WITH fence AS ( \
             SELECT 1 \
             FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1 \
               AND retention_class_id = $5 \
               AND worker_id = $2 \
               AND claim_generation = $3 \
               AND attempt = $4 \
               AND state IN (3, 5) \
             FOR KEY SHARE \
         ), \
         last AS ( \
             SELECT seq, bytes_through, kind \
             FROM perennial.{leaf_name} \
             WHERE task_run_id = $1 \
               AND retention_class_id = $5 \
               AND attempt = $4 \
             ORDER BY seq DESC \
             LIMIT 1 \
         ), \
         place AS ( \
             SELECT before.seq + 1 AS seq, before.bytes_through, \
                 before.seq < {LAST_CHUNK_NUMBER} \
                     AND before.bytes_through + octet_length($6) \
                         + (before.seq + 1) * {OUTPUT_CHUNK_ROW_BYTES} <= $7 AS fits \
             FROM (SELECT coalesce((SELECT seq FROM last), 0)::bigint AS seq, \
                          coalesce((SELECT bytes_through FROM last), 0::bigint) AS bytes_through \
                  ) AS before \
         ), \
         ins AS ( \
             INSERT INTO perennial.{leaf_name} ( \
                 task_run_id, written_at, bytes_through, seq, attempt, \
                 retention_class_id, kind, data \
             ) \
             SELECT \
                 $1, \
                 perennial.perennial_now(), \
                 place.bytes_through + CASE WHEN place.fits THEN octet_length($6) ELSE 0 END, \
                 place.seq::integer, \
                 $4, \
                 $5, \
                 CASE WHEN place.fits THEN 1::smallint ELSE 2::smallint END, \
                 CASE WHEN place.fits THEN $6 END \
             FROM fence CROSS JOIN place \
             WHERE NOT EXISTS (SELECT 1 FROM last WHERE kind = 2) \
             ON CONFLICT (task_run_id, attempt, seq, retention_class_id) DO NOTHING \
             RETURNING seq, written_at, bytes_through, kind \
         ) \
         SELECT \
             EXISTS (SELECT 1 FROM fence) AS fence_held, \
             EXISTS (SELECT 1 FROM last WHERE kind = 2) AS output_ended, \
             (SELECT seq FROM ins) AS seq, \
             (SELECT written_at FROM ins) AS written_at, \
             (SELECT bytes_through FROM ins) AS bytes_through, \
             (SELECT kind FROM ins) AS kind"
    )
}

/// What the row of [`append_sql`] says of an append. Pure.
fn append_try_of(row: &Row) -> Result<AppendTry, BrokerError> {
    let fence_held: bool = decode_col(row, APPEND_STATEMENT, "fence_held")?;
    if !fence_held {
        return Ok(AppendTry::Decided(AppendOutputOutcome::AttemptNotRunning));
    }
    let output_ended: bool = decode_col(row, APPEND_STATEMENT, "output_ended")?;
    if output_ended {
        return Ok(AppendTry::Decided(AppendOutputOutcome::OutputEnded));
    }
    let seq: Option<i32> = decode_col(row, APPEND_STATEMENT, "seq")?;
    let written_at: Option<DateTime<Utc>> = decode_col(row, APPEND_STATEMENT, "written_at")?;
    let bytes_through: Option<i64> = decode_col(row, APPEND_STATEMENT, "bytes_through")?;
    let kind: Option<i16> = decode_col(row, APPEND_STATEMENT, "kind")?;
    let (Some(seq), Some(written_at), Some(bytes_through), Some(kind)) =
        (seq, written_at, bytes_through, kind)
    else {
        return Ok(AppendTry::NumberTaken);
    };
    Ok(AppendTry::Decided(
        match kind == OutputChunkKind::EndMarker.to_db_code() {
            true => AppendOutputOutcome::CutHere { seq },
            false => AppendOutputOutcome::Appended {
                seq,
                written_at,
                bytes_through,
            },
        },
    ))
}

/// Appends `row` after the last row of its attempt and commits it. A failure
/// before the commit leaves no row; a lost reply of the commit may hide a
/// committed row.
///
/// Two writes at once (or a write of the claim before this one) can take the
/// same number. The later one waits for the other's commit and takes the next
/// number: each new try follows a row that another write committed, and the
/// deadline of the call bounds the tries.
async fn append_output_row(
    pool: &CorePool,
    log: StatementLog,
    row: &NewOutputRow<'_>,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &OUTPUT_CHECKOUT_TAG, deadline).await?;
    let leaf_name = resolve_leaf_on(
        &mut conn,
        log,
        "perennial_task_run_output",
        row.fence.task_run_id,
        row.retention_class_id,
        deadline,
    )
    .await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let sql = append_sql(&leaf_name);
    let outcome = loop {
        match append_once_in(&mut tx, log, &sql, row, deadline).await {
            Ok(AppendTry::Decided(outcome)) => break outcome,
            Ok(AppendTry::NumberTaken) => {}
            Err(BrokerError::Statement(failure)) if is_undefined_table(&failure) => {
                let _ = tx.rollback(deadline).await;
                return Ok(AppendOutputOutcome::MissingLeaf { leaf_name });
            }
            Err(BrokerError::Statement(failure)) if is_table_full(&failure) => {
                let _ = tx.rollback(deadline).await;
                return Ok(AppendOutputOutcome::TableFull { leaf_name });
            }
            Err(error) => return Err(error.into()),
        }
    };
    match &outcome {
        AppendOutputOutcome::Appended { .. } | AppendOutputOutcome::CutHere { .. } => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
        }
        AppendOutputOutcome::AttemptNotRunning
        | AppendOutputOutcome::OutputEnded
        | AppendOutputOutcome::MissingLeaf { .. }
        | AppendOutputOutcome::TableFull { .. } => roll_back(tx, deadline).await?,
    }
    Ok(outcome)
}

/// Whether a table cannot take one block more: SQLSTATE `54000`, `program_limit_exceeded`. Of the
/// limits with this code, an append of one bounded chunk can only meet this one. Pure.
fn is_table_full(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(server),
            ..
        } if server.code().code() == "54000"
    )
}

/// One try of the append in the transaction `tx`.
async fn append_once_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    sql: &str,
    row: &NewOutputRow<'_>,
    deadline: WorkDeadline,
) -> Result<AppendTry, BrokerError> {
    let rows = query_unnamed_in(
        tx,
        log,
        APPEND_STATEMENT,
        sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int8,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Int8,
        ],
        &[
            &row.fence.task_run_id,
            &row.fence.worker_id,
            &row.fence.claim_generation,
            &row.fence.attempt,
            &row.retention_class_id,
            &row.stored_data,
            &row.limit.stored_bytes(),
        ],
        deadline,
    )
    .await?;
    let answer = rows
        .first()
        .ok_or(BrokerError::RowDecode(RowDecodeError::NoRow {
            statement: APPEND_STATEMENT,
        }))?;
    append_try_of(answer)
}

/// Reads ordered live output chunks for `(task_run_id, retention_class_id, attempt)`
/// after `after_seq` from the exact leaf table inside a single `REPEATABLE READ`
/// snapshot, also reporting whether the attempt has already ended.
pub async fn read_output_chunks(
    pool: &CorePool,
    log: StatementLog,
    request: &ReadOutputChunksRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<ReadOutputOutcome, OutputChunkError> {
    if !(1..=MAX_TASK_ATTEMPTS).contains(&request.attempt) {
        return Err(OutputChunkError::InvalidAttempt {
            attempt: request.attempt,
        });
    }
    if request.after_seq < 0 {
        return Err(OutputChunkError::InvalidAfterSeq {
            after_seq: request.after_seq,
        });
    }
    if request.max_chunks == 0
        || request.max_chunks > OUTPUT_READ_CHUNKS_MAXIMUM
        || request.max_bytes == 0
        || request.max_bytes > OUTPUT_READ_BYTES_MAXIMUM
    {
        return Err(OutputChunkError::InvalidReadBounds {
            max_chunks: request.max_chunks,
            max_bytes: request.max_bytes,
        });
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &OUTPUT_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let class_meta =
        load_retention_classes_in(&mut tx, log, &[request.retention_class_id], deadline).await?;
    let meta = registered_class(
        &class_meta,
        request.retention_class_id,
        format_args!("task run {}", request.task_run_id),
    )?;

    let output_leaf = retention_leaf_name(
        "perennial_task_run_output",
        request.task_run_id,
        request.retention_class_id,
        meta,
    )?;
    let ends_leaf = retention_leaf_name(
        "perennial_task_run_ends",
        request.task_run_id,
        request.retention_class_id,
        meta,
    )?;
    let sup_leaf = retention_leaf_name(
        "perennial_task_run_superseded_attempts",
        request.task_run_id,
        request.retention_class_id,
        meta,
    )?;

    // Determine within the SAME REPEATABLE READ snapshot whether this attempt
    // has already ended (either superseded or final task run end). This statement comes
    // before the read of the output leaf: the drop of an id range takes the ends leaf, the
    // superseded leaf and the output leaf in this order, and holds each.
    let end_probe_sql = format!(
        "SELECT \
             EXISTS ( \
                 SELECT 1 FROM perennial.{ends_leaf} \
                 WHERE task_run_id = $1 \
                   AND retention_class_id = $2 \
             ) \
             OR EXISTS ( \
                 SELECT 1 FROM perennial.{sup_leaf} \
                 WHERE task_run_id = $1 \
                   AND retention_class_id = $2 \
                   AND attempt = $3 \
             ) AS attempt_ended"
    );
    let end_rows = match query_unnamed_in(
        &mut tx,
        log,
        "output_chunks_probe_attempt_ended",
        &end_probe_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[
            &request.task_run_id,
            &request.retention_class_id,
            &request.attempt,
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            let _ = tx.rollback(deadline).await;
            return Ok(ReadOutputOutcome::MissingLeaf {
                leaf_name: output_leaf,
            });
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };

    // Fetch up to max_chunks + 1 rows using a two-ended range on `seq` so the
    // planner stays on the leaf primary key index under generic plans.
    let fetch_window = i32::try_from(request.max_chunks)
        .unwrap_or(i32::MAX)
        .saturating_add(1);
    let upper_seq = request.after_seq.saturating_add(fetch_window);
    let read_sql = format!(
        "SELECT seq, written_at, bytes_through, kind, data \
         FROM perennial.{output_leaf} \
         WHERE task_run_id = $1 \
           AND retention_class_id = $2 \
           AND attempt = $3 \
           AND seq > $4 \
           AND seq <= $5 \
         ORDER BY seq ASC"
    );

    let rows = match query_unnamed_in(
        &mut tx,
        log,
        "output_chunks_read_leaf",
        &read_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &request.task_run_id,
            &request.retention_class_id,
            &request.attempt,
            &request.after_seq,
            &upper_seq,
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            let _ = tx.rollback(deadline).await;
            return Ok(ReadOutputOutcome::MissingLeaf {
                leaf_name: output_leaf,
            });
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };

    let attempt_ended: bool = match end_rows.first() {
        Some(row) => decode_col(row, "output_chunks_probe_attempt_ended", "attempt_ended")?,
        None => false,
    };

    tx.commit(deadline).await.map_err(BrokerError::from)?;

    if rows.is_empty() {
        return Ok(ReadOutputOutcome::Chunks {
            chunks: Vec::new(),
            has_more: false,
            attempt_ended,
        });
    }
    let root = match codec_root_of_task_run_on(
        &mut conn,
        log,
        request.task_run_id,
        request.retention_class_id,
        request.codec_root,
        deadline,
    )
    .await?
    {
        CodecRootRead::Root(root) => root,
        CodecRootRead::LeafMissing { leaf_name } => {
            return Ok(ReadOutputOutcome::MissingLeaf { leaf_name });
        }
    };
    let ctx = CodecContext::new(CodecRole::OutputChunk, root);

    let mut chunks = Vec::with_capacity(rows.len().min(request.max_chunks));
    let mut bytes_accum: usize = 0;
    let mut has_more = false;

    for row in &rows {
        if chunks.len() >= request.max_chunks {
            has_more = true;
            break;
        }
        let seq: i32 = decode_col(row, "output_chunks_read_leaf", "seq")?;
        let written_at: DateTime<Utc> = decode_col(row, "output_chunks_read_leaf", "written_at")?;
        let bytes_through: i64 = decode_col(row, "output_chunks_read_leaf", "bytes_through")?;
        let kind_raw: i16 = decode_col(row, "output_chunks_read_leaf", "kind")?;
        let kind = parse_kind(kind_raw, "output_chunks_read_leaf")?;
        let raw_data: Option<&[u8]> = decode_col(row, "output_chunks_read_leaf", "data")?;

        let (data, chunk_len) = match (kind, raw_data) {
            (OutputChunkKind::Chunk, Some(stored)) => {
                let len = stored.len();
                match decode_stored_bytes(codec, stored, &ctx) {
                    Ok(plain) => (OutputChunkData::Decoded(plain), len),
                    Err(ValueCodecError::Erased(erased)) => (OutputChunkData::Erased(erased), len),
                    Err(err) => return Err(OutputChunkError::Codec(err)),
                }
            }
            (OutputChunkKind::EndMarker, None) => (OutputChunkData::EndMarker, 0),
            (OutputChunkKind::Chunk, None) | (OutputChunkKind::EndMarker, Some(_)) => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: "output_chunks_read_leaf",
                    reason: format!(
                        "inconsistent output chunk kind {kind_raw} vs data nullability"
                    ),
                })
                .into());
            }
        };

        if !chunks.is_empty() && bytes_accum.saturating_add(chunk_len) > request.max_bytes {
            has_more = true;
            break;
        }
        bytes_accum = bytes_accum.saturating_add(chunk_len);
        chunks.push(OutputChunkRow {
            seq,
            written_at,
            bytes_through,
            kind,
            data,
        });
    }

    Ok(ReadOutputOutcome::Chunks {
        chunks,
        has_more,
        attempt_ended,
    })
}

async fn resolve_leaf_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    table: &str,
    task_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<String, BrokerError> {
    let class_meta = load_retention_classes_on(conn, log, &[retention_class_id], deadline).await?;
    let meta = registered_class(
        &class_meta,
        retention_class_id,
        format_args!("task run {task_run_id}"),
    )?;
    retention_leaf_name(table, task_run_id, retention_class_id, meta)
}

fn parse_kind(code: i16, statement: &'static str) -> Result<OutputChunkKind, BrokerError> {
    OutputChunkKind::from_db_code(code).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement,
            reason: format!("unknown output chunk kind {code}"),
        })
    })
}

fn decode_col<'a, T>(
    row: &'a perennial_core_db::db::Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, BrokerError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column,
            cause,
        })
    })
}

/// Cuts the output of the attempt of `fence` with a chunk that a limit of one byte does not take,
/// so the append itself writes the end marker.
#[cfg(test)]
pub(crate) async fn cut_output_for_test(
    pool: &CorePool,
    fence: AttemptFence,
    retention_class_id: i16,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    let request = AppendOutputChunkRequest {
        fence,
        retention_class_id,
        data: b"over the limit".to_vec(),
        codec_root: CodecRoot::task_run(fence.task_run_id),
        limit: OutputLimit::AtMost(std::num::NonZeroU64::MIN),
    };
    append_output_chunk(pool, StatementLog::Off, &request, None).await
}

#[cfg(test)]
mod limit_tests;

#[cfg(test)]
pub(crate) mod tests {
    use chrono::Duration as ChronoDuration;

    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::history::identity::uuid7::mint_task_id_at;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    struct XorCodec {
        key: u8,
        erased_root: Option<CodecRoot>,
    }

    impl ValueCodec for XorCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.key).collect()
        }

        fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
            if self.erased_root == Some(context.root) {
                return None;
            }
            Some(data.iter().map(|b| b ^ self.key).collect())
        }
    }

    pub(crate) async fn send_and_begin(fx: &TaskSendFixture, tag: &str) -> (Uuid, AttemptFence) {
        let cfg = PrepareSendConfig::default();
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
        let ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let task_run_id = match ans.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        let worker_id = fx.ids.worker_id;
        let gen: i64 = sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 AND state = 1 \
             RETURNING claim_generation",
        )
        .bind(task_run_id)
        .bind(worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let fence = AttemptFence::new(task_run_id, gen, worker_id, 1).unwrap();
        (task_run_id, fence)
    }

    #[tokio::test]
    async fn append_and_read_ordered_chunks_with_codec() {
        let fx = TaskSendFixture::new().await;
        let (task_run_id, fence) = send_and_begin(&fx, "out-ordered").await;
        let codec = XorCodec {
            key: 0x5A,
            erased_root: None,
        };

        // An empty chunk is refused before the database is asked.
        assert!(matches!(
            append_output_chunk(
                &fx.core,
                StatementLog::Off,
                &AppendOutputChunkRequest {
                    fence,
                    retention_class_id: fx.period_14d_class,
                    data: Vec::new(),
                    codec_root: CodecRoot::task_run(fence.task_run_id),
                    limit: OutputLimit::Unlimited,
                },
                Some(&codec),
            )
            .await,
            Err(OutputChunkError::EmptyChunk)
        ));

        // Seq 1 succeeds.
        let r1 = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                data: b"hello ".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        match r1 {
            AppendOutputOutcome::Appended {
                seq, bytes_through, ..
            } => {
                assert_eq!(seq, 1);
                assert_eq!(bytes_through, 7); // 1 header + 6 bytes
            }
            other => panic!("expected Appended, got {other:?}"),
        }

        // Seq 2 succeeds with cumulative bytes_through.
        let r2 = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                data: b"world!".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            r2,
            AppendOutputOutcome::Appended {
                seq: 2,
                bytes_through: 14,
                ..
            }
        ));

        // Read back with matching codec while attempt is running.
        let read = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest::new(task_run_id, fx.period_14d_class, 1, 0),
            Some(&codec),
        )
        .await
        .unwrap();
        match read {
            ReadOutputOutcome::Chunks {
                chunks,
                has_more,
                attempt_ended,
            } => {
                assert!(!has_more);
                assert!(!attempt_ended);
                assert_eq!(chunks.len(), 2);
                assert_eq!(chunks[0].seq, 1);
                assert_eq!(chunks[0].bytes_through, 7);
                assert_eq!(chunks[0].data, OutputChunkData::Decoded(b"hello ".to_vec()));
                assert_eq!(chunks[1].seq, 2);
                assert_eq!(chunks[1].bytes_through, 14);
                assert_eq!(chunks[1].data, OutputChunkData::Decoded(b"world!".to_vec()));
            }
            other => panic!("expected Chunks, got {other:?}"),
        }

        // Read with erased key reports ValueErased per chunk without failing.
        let erased_codec = XorCodec {
            key: 0x5A,
            erased_root: Some(CodecRoot::task_run(task_run_id)),
        };
        let erased_read = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest::new(task_run_id, fx.period_14d_class, 1, 0),
            Some(&erased_codec),
        )
        .await
        .unwrap();
        match erased_read {
            ReadOutputOutcome::Chunks { chunks, .. } => {
                assert_eq!(chunks.len(), 2);
                assert!(matches!(chunks[0].data, OutputChunkData::Erased(_)));
                assert!(matches!(chunks[1].data, OutputChunkData::Erased(_)));
            }
            other => panic!("expected Chunks, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fence_rejects_stale_generation_and_ended_attempt_but_allows_state_5() {
        let fx = TaskSendFixture::new().await;
        let (task_run_id, fence) = send_and_begin(&fx, "out-fence").await;

        // Wrong generation fails fence.
        let wrong_gen = AttemptFence::new(
            task_run_id,
            fence.claim_generation + 1,
            fence.worker_id,
            fence.attempt,
        )
        .unwrap();
        let res = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence: wrong_gen,
                retention_class_id: fx.period_14d_class,
                data: b"stale".to_vec(),
                codec_root: CodecRoot::task_run(wrong_gen.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(res, AppendOutputOutcome::AttemptNotRunning);

        // Transition attempt to state 5 (stop requested): body may still flush trailing output.
        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 5, stop_cause = 3, stop_requested_at = greatest(perennial.perennial_now(), begun_at) \
             WHERE task_run_id = $1 AND state = 3",
        )
        .bind(task_run_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        let state5_res = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                data: b"final-flush".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            state5_res,
            AppendOutputOutcome::Appended { seq: 1, .. }
        ));

        // End the task run via perennial_end_task_run.
        let end_status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, \
                 p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, \
                 p_outcome => 3::smallint, \
                 p_worker_id => $3, \
                 p_claim_generation => $4, \
                 p_attempt => 1::smallint, \
                 p_ended_how => 20::smallint \
             )",
        )
        .bind(task_run_id)
        .bind(fx.period_14d_class)
        .bind(fence.worker_id)
        .bind(fence.claim_generation)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(end_status, "APPLIED");

        // Late chunk after end is refused by the fence.
        let after_end = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                data: b"too-late".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(after_end, AppendOutputOutcome::AttemptNotRunning);

        // Reader now reports attempt_ended = true and preserves chunk 1.
        let read = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest::new(task_run_id, fx.period_14d_class, 1, 0),
            None,
        )
        .await
        .unwrap();
        match read {
            ReadOutputOutcome::Chunks {
                chunks,
                has_more,
                attempt_ended,
            } => {
                assert!(!has_more);
                assert!(attempt_ended);
                assert_eq!(chunks.len(), 1);
                assert_eq!(
                    chunks[0].data,
                    OutputChunkData::Decoded(b"final-flush".to_vec())
                );
            }
            other => panic!("expected Chunks, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn enforces_64kib_per_chunk_cap_and_allows_bigint_bytes_through_over_16mib() {
        let fx = TaskSendFixture::new().await;
        let (task_run_id, fence) = send_and_begin(&fx, "out-bigint").await;

        let max_plain_len = OUTPUT_CHUNK_BYTES_MAXIMUM;
        // 65,537 plain bytes + 1 codec header byte = 65,538 > 65,537 -> refused!
        let oversized = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                data: vec![b'z'; max_plain_len + 1],
                codec_root: CodecRoot::task_run(fence.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            None,
        )
        .await;
        assert!(matches!(
            oversized,
            Err(OutputChunkError::ChunkTooLarge {
                actual: 65_538,
                limit: 65_537,
            })
        ));

        // Stream 260 full 64 KiB chunks (260 * 65,536 = 17,039,360 bytes > 16 MiB = 16,777,216).
        // Proves zero per-attempt 16 MiB cap and bigint `bytes_through` support!
        // `bytes_through` counts stored bytes: the chunk and its codec header byte.
        const STORED_FULL_CHUNK: i64 = 65_537;
        let full_chunk = vec![b'A'; max_plain_len];
        let mut last_bytes_through: i64 = 0;
        for seq in 1..=260_i32 {
            let outcome = append_output_chunk(
                &fx.core,
                StatementLog::Off,
                &AppendOutputChunkRequest {
                    fence,
                    retention_class_id: fx.period_14d_class,
                    data: full_chunk.clone(),
                    codec_root: CodecRoot::task_run(fence.task_run_id),
                    limit: OutputLimit::Unlimited,
                },
                None,
            )
            .await
            .unwrap();
            match outcome {
                AppendOutputOutcome::Appended {
                    seq: got_seq,
                    bytes_through,
                    ..
                } => {
                    assert_eq!(got_seq, seq);
                    assert_eq!(bytes_through, i64::from(seq) * STORED_FULL_CHUNK);
                    last_bytes_through = bytes_through;
                }
                other => panic!("expected Appended at seq {seq}, got {other:?}"),
            }
        }

        assert!(
            last_bytes_through > 16_777_216,
            "expected bytes_through > 16 MiB, got {last_bytes_through}"
        );
        assert_eq!(last_bytes_through, 260 * STORED_FULL_CHUNK);

        // Read back the tail chunks past 16 MiB using default 4 MiB read window.
        let tail = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest::new(task_run_id, fx.period_14d_class, 1, 255),
            None,
        )
        .await
        .unwrap();
        match tail {
            ReadOutputOutcome::Chunks {
                chunks,
                has_more,
                attempt_ended,
            } => {
                assert!(!has_more);
                assert!(!attempt_ended);
                assert_eq!(chunks.len(), 5);
                assert_eq!(chunks[0].seq, 256);
                assert_eq!(chunks[0].bytes_through, 256 * STORED_FULL_CHUNK);
                assert_eq!(chunks[4].seq, 260);
                assert_eq!(chunks[4].bytes_through, 260 * STORED_FULL_CHUNK);
            }
            other => panic!("expected Chunks, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn missing_leaf_returns_missing_leaf_without_error() {
        let fx = TaskSendFixture::new().await;
        let far_past = Utc::now() - ChronoDuration::days(400);
        let uncovered_id = mint_task_id_at(far_past.timestamp_millis()).unwrap();
        let fence = AttemptFence::new(uncovered_id, 1, fx.ids.worker_id, 1).unwrap();

        let append_res = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                data: b"ghost".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                limit: OutputLimit::Unlimited,
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            append_res,
            AppendOutputOutcome::MissingLeaf { .. }
        ));

        let read_res = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest::new(uncovered_id, fx.period_14d_class, 1, 0),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(read_res, ReadOutputOutcome::MissingLeaf { .. }));
    }
}
