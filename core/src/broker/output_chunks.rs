//! Fenced synchronous live output chunk appends and leaf-named reads for
//! running task attempts (`horsies_task_run_output`).
//!
//! Each append runs in a single synchronous `READ COMMITTED` transaction:
//! 1. Locks the live entry in `horsies_attempt_queue` `FOR KEY SHARE` under
//!    `(task_run_id, retention_class_id, worker_id, claim_generation, attempt)`
//!    in `state IN (3, 5)` so every committed chunk orders strictly before the
//!    attempt's end while permitting concurrent stop requests (`state 3 -> 5`).
//! 2. Verifies monotonic `seq` continuity (`seq = 1` or previous row `seq - 1`
//!    with `kind = 1`) and accumulates `bytes_through` as `bigint` (`i64`).
//! 3. Enforces only the 64 KiB (`OUTPUT_CHUNK_BYTES_MAXIMUM = 65,536`) per-chunk
//!    stored byte ceiling with no per-attempt chunk count or total byte cap.
//!
//! Readers query the exact partition leaf (`horsies_task_run_output_c<class>_<YYYYMMDD>`)
//! naming both primary-key columns `(task_run_id, retention_class_id)` inside a
//! single `REPEATABLE READ` snapshot paired with an end-existence check so
//! `attempt_ended = true` never hides a late chunk. Missing leaves (`42P01`)
//! are returned explicitly rather than surfaced as raw SQL failures.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{
    is_undefined_table, load_retention_classes_in, load_retention_classes_on, retention_leaf_name,
};
use crate::broker::core_rows::{
    checkout_batch, query_unnamed_in, query_unnamed_on, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::{codec_root_of_task_run_on, CodecRootRead};
use crate::core::defaults::{
    OUTPUT_CHUNK_BYTES_MAXIMUM, OUTPUT_READ_BYTES_MAXIMUM, OUTPUT_READ_CHUNKS_MAXIMUM,
};
use crate::core::lifecycle::{AttemptFence, MAX_TASK_ATTEMPTS};
use crate::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, ValueErased,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, TypedStatement, WorkDeadline,
};

static OUTPUT_CHECKOUT_TAG: TypedStatement =
    TypedStatement::new("output_chunks_checkout", "SELECT 1", &[]);

/// Row kind in `horsies_task_run_output.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputChunkKind {
    /// Kind 1: a data chunk carrying 1..=65,537 stored bytes (65,536 chunk bytes and the codec header).
    Chunk,
    /// Kind 2: an explicit end-of-output marker (`data IS NULL`).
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
    /// Monotonic 1-based chunk sequence number within this attempt (`>= 1`).
    pub seq: i32,
    /// Plain chunk bytes prior to [`ValueCodec`] framing (must be non-empty).
    pub data: Vec<u8>,
    /// Codec root passed to [`ValueCodec`]: the codec root of the task run's
    /// tree ([`crate::core::value_codec::value_tree_root`]). The attempt
    /// carries it, so the append reads no statement for it.
    pub codec_root: CodecRoot,
}

/// Request to append an explicit end-of-output marker (`kind = 2`) for a running attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendOutputEndRequest {
    pub fence: AttemptFence,
    pub retention_class_id: i16,
    /// Monotonic 1-based sequence number immediately following the last chunk (`>= 1`).
    pub seq: i32,
}

/// Outcome of appending an output chunk or end marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppendOutputOutcome {
    /// New chunk or end marker committed synchronously.
    Appended {
        seq: i32,
        written_at: DateTime<Utc>,
        bytes_through: i64,
        kind: OutputChunkKind,
    },
    /// Same `(task_run_id, attempt, seq)` had already committed (idempotent retry).
    AlreadyWritten {
        seq: i32,
        written_at: DateTime<Utc>,
        bytes_through: i64,
        kind: OutputChunkKind,
    },
    /// Attempt fence did not match an active (`state IN (3, 5)`) queue entry.
    AttemptNotRunning,
    /// `seq > 1` and the chunk `seq - 1` is missing: the numbering of the writer has a gap.
    SequenceGap,
    /// The chunk `seq - 1` is the end marker: the output of the attempt ended, and nothing more is kept.
    OutputEnded,
    /// Target `horsies_task_run_output` leaf table does not exist (`42P01`).
    MissingLeaf { leaf_name: String },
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
    /// ([`crate::core::value_codec::value_tree_root`]) from its rows.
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

/// One output row read from `horsies_task_run_output`.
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
    /// Target `horsies_task_run_output` leaf table does not exist (`42P01`).
    MissingLeaf { leaf_name: String },
}

/// Errors produced by live output chunk operations.
#[derive(Debug, thiserror::Error)]
pub enum OutputChunkError {
    #[error("output chunk data must be non-empty")]
    EmptyChunk,
    #[error("output chunk sequence must be >= 1, got {seq}")]
    InvalidSequence { seq: i32 },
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

/// Appends one live output chunk synchronously under the running attempt's fence.
///
/// Enforces the per-chunk stored byte cap (`OUTPUT_CHUNK_BYTES_MAXIMUM` chunk bytes and the codec header)
/// with no per-attempt chunk count or total byte ceiling (`bytes_through` is
/// stored as `bigint` / `i64`).
pub async fn append_output_chunk(
    pool: &CorePool,
    log: StatementLog,
    request: &AppendOutputChunkRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    if request.seq < 1 {
        return Err(OutputChunkError::InvalidSequence { seq: request.seq });
    }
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

    append_output_row_inner(
        pool,
        log,
        request.fence,
        request.retention_class_id,
        request.seq,
        OutputChunkKind::Chunk,
        Some(stored.as_slice()),
    )
    .await
}

/// Appends an explicit end-of-output marker (`kind = 2`) synchronously under the
/// running attempt's fence.
pub async fn append_output_end_marker(
    pool: &CorePool,
    log: StatementLog,
    request: &AppendOutputEndRequest,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    if request.seq < 1 {
        return Err(OutputChunkError::InvalidSequence { seq: request.seq });
    }

    append_output_row_inner(
        pool,
        log,
        request.fence,
        request.retention_class_id,
        request.seq,
        OutputChunkKind::EndMarker,
        None,
    )
    .await
}

async fn append_output_row_inner(
    pool: &CorePool,
    log: StatementLog,
    fence: AttemptFence,
    retention_class_id: i16,
    seq: i32,
    kind: OutputChunkKind,
    stored_data: Option<&[u8]>,
) -> Result<AppendOutputOutcome, OutputChunkError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &OUTPUT_CHECKOUT_TAG, deadline).await?;
    let leaf_name = resolve_leaf_on(
        &mut conn,
        log,
        "horsies_task_run_output",
        fence.task_run_id,
        retention_class_id,
        deadline,
    )
    .await?;

    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let prev_seq = seq.saturating_sub(1);
    let kind_code = kind.to_db_code();
    let sql = format!(
        "WITH fence AS ( \
             SELECT 1 \
             FROM horsies.horsies_attempt_queue \
             WHERE task_run_id = $1 \
               AND retention_class_id = $5 \
               AND worker_id = $2 \
               AND claim_generation = $3 \
               AND attempt = $4 \
               AND state IN (3, 5) \
             FOR KEY SHARE \
         ), \
         prev AS ( \
             SELECT bytes_through, kind \
             FROM horsies.{leaf_name} \
             WHERE task_run_id = $1 \
               AND retention_class_id = $5 \
               AND attempt = $4 \
               AND seq = $8 \
         ), \
         c AS ( \
             SELECT \
                 coalesce((SELECT bytes_through FROM prev), 0::bigint) AS before_bytes, \
                 (($6 = 1 AND NOT EXISTS (SELECT 1 FROM prev)) \
                  OR (SELECT kind FROM prev) = 1) AS continues \
             FROM fence \
         ), \
         ins AS ( \
             INSERT INTO horsies.{leaf_name} ( \
                 task_run_id, written_at, bytes_through, seq, attempt, \
                 retention_class_id, kind, data \
             ) \
             SELECT \
                 $1, \
                 horsies.horsies_now(), \
                 c.before_bytes + coalesce(octet_length($7)::bigint, 0::bigint), \
                 $6, \
                 $4, \
                 $5, \
                 $9, \
                 $7 \
             FROM c \
             WHERE c.continues \
             ON CONFLICT (task_run_id, attempt, seq, retention_class_id) DO NOTHING \
             RETURNING written_at, bytes_through, kind \
         ) \
         SELECT \
             EXISTS (SELECT 1 FROM fence) AS fence_held, \
             (SELECT continues FROM c) AS seq_continues, \
             (SELECT kind FROM prev) AS prev_kind, \
             (SELECT written_at FROM ins) AS written_at, \
             (SELECT bytes_through FROM ins) AS bytes_through, \
             (SELECT kind FROM ins) AS kind"
    );

    let result = query_unnamed_in(
        &mut tx,
        log,
        "output_chunks_append_leaf",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int8,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Bytea,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &fence.task_run_id,
            &fence.worker_id,
            &fence.claim_generation,
            &fence.attempt,
            &retention_class_id,
            &seq,
            &stored_data,
            &prev_seq,
            &kind_code,
        ],
        deadline,
    )
    .await;

    let rows = match result {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            let _ = tx.rollback(deadline).await;
            return Ok(AppendOutputOutcome::MissingLeaf { leaf_name });
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };

    let Some(row) = rows.first() else {
        roll_back(tx, deadline).await?;
        return Err(BrokerError::RowDecode(RowDecodeError::NoRow {
            statement: "output_chunks_append_leaf",
        })
        .into());
    };

    let fence_held: bool = decode_col(row, "output_chunks_append_leaf", "fence_held")?;
    if !fence_held {
        roll_back(tx, deadline).await?;
        return Ok(AppendOutputOutcome::AttemptNotRunning);
    }

    let seq_continues: Option<bool> =
        decode_col(row, "output_chunks_append_leaf", "seq_continues")?;
    if seq_continues != Some(true) {
        let prev_kind: Option<i16> = decode_col(row, "output_chunks_append_leaf", "prev_kind")?;
        roll_back(tx, deadline).await?;
        return Ok(match prev_kind.and_then(OutputChunkKind::from_db_code) {
            Some(OutputChunkKind::EndMarker) => AppendOutputOutcome::OutputEnded,
            Some(OutputChunkKind::Chunk) | None => AppendOutputOutcome::SequenceGap,
        });
    }

    let written_at: Option<DateTime<Utc>> =
        decode_col(row, "output_chunks_append_leaf", "written_at")?;
    let bytes_through: Option<i64> = decode_col(row, "output_chunks_append_leaf", "bytes_through")?;
    let inserted_kind: Option<i16> = decode_col(row, "output_chunks_append_leaf", "kind")?;

    if let (Some(written_at), Some(bytes_through), Some(kind_raw)) =
        (written_at, bytes_through, inserted_kind)
    {
        let parsed_kind = parse_kind(kind_raw, "output_chunks_append_leaf")?;
        tx.commit(deadline).await.map_err(BrokerError::from)?;
        return Ok(AppendOutputOutcome::Appended {
            seq,
            written_at,
            bytes_through,
            kind: parsed_kind,
        });
    }

    // Conflict on (task_run_id, attempt, seq, retention_class_id): read the
    // committed row so idempotent retries return exact facts.
    let probe_sql = format!(
        "SELECT written_at, bytes_through, kind \
         FROM horsies.{leaf_name} \
         WHERE task_run_id = $1 \
           AND retention_class_id = $2 \
           AND attempt = $3 \
           AND seq = $4"
    );
    let existing_rows = query_unnamed_in(
        &mut tx,
        log,
        "output_chunks_probe_existing_leaf",
        &probe_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &fence.task_run_id,
            &retention_class_id,
            &fence.attempt,
            &seq,
        ],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let Some(existing) = existing_rows.first() else {
        roll_back(tx, deadline).await?;
        return Err(BrokerError::HistoryReadContract(format!(
            "output chunk ({}, attempt {}, seq {}) conflicted on insert but was absent on probe",
            fence.task_run_id, fence.attempt, seq
        ))
        .into());
    };
    let existing_written_at: DateTime<Utc> =
        decode_col(existing, "output_chunks_probe_existing_leaf", "written_at")?;
    let existing_bytes_through: i64 = decode_col(
        existing,
        "output_chunks_probe_existing_leaf",
        "bytes_through",
    )?;
    let existing_kind_raw: i16 = decode_col(existing, "output_chunks_probe_existing_leaf", "kind")?;
    let existing_kind = parse_kind(existing_kind_raw, "output_chunks_probe_existing_leaf")?;

    tx.commit(deadline).await.map_err(BrokerError::from)?;
    Ok(AppendOutputOutcome::AlreadyWritten {
        seq,
        written_at: existing_written_at,
        bytes_through: existing_bytes_through,
        kind: existing_kind,
    })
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
    let meta = class_meta
        .get(&request.retention_class_id)
        .copied()
        .ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "retention_class_id {} not registered in horsies_retention_classes",
                request.retention_class_id
            ))
        })?;

    let output_leaf = retention_leaf_name(
        "horsies_task_run_output",
        request.task_run_id,
        request.retention_class_id,
        meta,
    )?;
    let ends_leaf = retention_leaf_name(
        "horsies_task_run_ends",
        request.task_run_id,
        request.retention_class_id,
        meta,
    )?;
    let sup_leaf = retention_leaf_name(
        "horsies_task_run_superseded_attempts",
        request.task_run_id,
        request.retention_class_id,
        meta,
    )?;

    // Fetch up to max_chunks + 1 rows using a two-ended range on `seq` so the
    // planner stays on the leaf primary key index under generic plans.
    let fetch_window = i32::try_from(request.max_chunks)
        .unwrap_or(i32::MAX)
        .saturating_add(1);
    let upper_seq = request.after_seq.saturating_add(fetch_window);
    let read_sql = format!(
        "SELECT seq, written_at, bytes_through, kind, data \
         FROM horsies.{output_leaf} \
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

    // Determine within the SAME REPEATABLE READ snapshot whether this attempt
    // has already ended (either superseded or final task run end).
    let end_probe_sql = format!(
        "SELECT \
             EXISTS ( \
                 SELECT 1 FROM horsies.{sup_leaf} \
                 WHERE task_run_id = $1 \
                   AND retention_class_id = $2 \
                   AND attempt = $3 \
             ) \
             OR EXISTS ( \
                 SELECT 1 FROM horsies.{ends_leaf} \
                 WHERE task_run_id = $1 \
                   AND retention_class_id = $2 \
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
        let raw_data: Option<Vec<u8>> = decode_col(row, "output_chunks_read_leaf", "data")?;

        let (data, chunk_len) = match (kind, raw_data) {
            (OutputChunkKind::Chunk, Some(stored)) => {
                let len = stored.len();
                match decode_stored_bytes(codec, &stored, &ctx) {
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
    let meta = class_meta
        .get(&retention_class_id)
        .copied()
        .ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
            "retention_class_id {retention_class_id} not registered in horsies_retention_classes"
        ))
        })?;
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
    row: &'a crate::db::Row,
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

#[cfg(test)]
mod tests {
    use chrono::Duration as ChronoDuration;

    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::core::history::identity::uuid7::mint_task_id_at;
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

    async fn send_and_begin(fx: &TaskSendFixture, tag: &str) -> (Uuid, AttemptFence) {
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
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), \
                 begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', \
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
    async fn append_and_read_ordered_chunks_with_codec_idempotency_and_gaps() {
        let fx = TaskSendFixture::new().await;
        let (task_run_id, fence) = send_and_begin(&fx, "out-ordered").await;
        let codec = XorCodec {
            key: 0x5A,
            erased_root: None,
        };

        // Empty chunk and invalid sequence are refused before touching PG.
        assert!(matches!(
            append_output_chunk(
                &fx.core,
                StatementLog::Off,
                &AppendOutputChunkRequest {
                    fence,
                    retention_class_id: fx.period_14d_class,
                    seq: 1,
                    data: Vec::new(),
                    codec_root: CodecRoot::task_run(fence.task_run_id),
                },
                Some(&codec),
            )
            .await,
            Err(OutputChunkError::EmptyChunk)
        ));
        assert!(matches!(
            append_output_chunk(
                &fx.core,
                StatementLog::Off,
                &AppendOutputChunkRequest {
                    fence,
                    retention_class_id: fx.period_14d_class,
                    seq: 0,
                    data: b"x".to_vec(),
                    codec_root: CodecRoot::task_run(fence.task_run_id),
                },
                Some(&codec),
            )
            .await,
            Err(OutputChunkError::InvalidSequence { seq: 0 })
        ));

        // Seq 1 succeeds.
        let r1 = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                seq: 1,
                data: b"hello ".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
            },
            Some(&codec),
        )
        .await
        .unwrap();
        let bytes1 = match r1 {
            AppendOutputOutcome::Appended {
                seq,
                bytes_through,
                kind,
                ..
            } => {
                assert_eq!(seq, 1);
                assert_eq!(bytes_through, 7); // 1 header + 6 bytes
                assert_eq!(kind, OutputChunkKind::Chunk);
                bytes_through
            }
            other => panic!("expected Appended, got {other:?}"),
        };

        // Re-sending seq 1 is idempotent (AlreadyWritten).
        let r1_dup = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                seq: 1,
                data: b"hello ".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            r1_dup,
            AppendOutputOutcome::AlreadyWritten {
                seq: 1,
                bytes_through,
                kind: OutputChunkKind::Chunk,
                ..
            } if bytes_through == bytes1
        ));

        // Gap seq = 3 before seq = 2 is refused.
        let gap = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                seq: 3,
                data: b"skipped".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert_eq!(gap, AppendOutputOutcome::SequenceGap);

        // Seq 2 succeeds with cumulative bytes_through.
        let r2 = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                seq: 2,
                data: b"world!".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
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
                kind: OutputChunkKind::Chunk,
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
                seq: 1,
                data: b"stale".to_vec(),
                codec_root: CodecRoot::task_run(wrong_gen.task_run_id),
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(res, AppendOutputOutcome::AttemptNotRunning);

        // Transition attempt to state 5 (stop requested): body may still flush trailing output.
        sql::query(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 5, stop_cause = 3, stop_requested_at = greatest(horsies.horsies_now(), begun_at) \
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
                seq: 1,
                data: b"final-flush".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            state5_res,
            AppendOutputOutcome::Appended { seq: 1, .. }
        ));

        // End the task run via horsies_end_task_run.
        let end_status: String = sql::query_scalar(
            "SELECT write_status FROM horsies.horsies_end_task_run( \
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
                seq: 2,
                data: b"too-late".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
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
                seq: 1,
                data: vec![b'z'; max_plain_len + 1],
                codec_root: CodecRoot::task_run(fence.task_run_id),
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
                    seq,
                    data: full_chunk.clone(),
                    codec_root: CodecRoot::task_run(fence.task_run_id),
                },
                None,
            )
            .await
            .unwrap();
            match outcome {
                AppendOutputOutcome::Appended {
                    seq: got_seq,
                    bytes_through,
                    kind,
                    ..
                } => {
                    assert_eq!(got_seq, seq);
                    assert_eq!(kind, OutputChunkKind::Chunk);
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

        // Also test explicit end marker + post-end refusal.
        let end_res = append_output_end_marker(
            &fx.core,
            StatementLog::Off,
            &AppendOutputEndRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                seq: 261,
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            end_res,
            AppendOutputOutcome::Appended {
                seq: 261,
                bytes_through: 17_039_620,
                kind: OutputChunkKind::EndMarker,
                ..
            }
        ));

        let after_marker = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                seq: 262,
                data: b"after-end".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(after_marker, AppendOutputOutcome::OutputEnded);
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
                seq: 1,
                data: b"ghost".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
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
