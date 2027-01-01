//! The adapter between the caller's own driver connection ([`CallerConnection`]) and the statement contract of the core
//! ([`perennial_core::operations::caller::CallerTransaction`]): statements go out as text with `$n` parameters, rows come
//! back as cells of text and are read by the column types that the core states.

use std::borrow::Cow;

use chrono::{DateTime, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use perennial_core::operations::caller::{
    BoundedRows, CallerResult, CallerRow, CallerStatement,
    CallerTransaction as CoreCallerTransaction, CallerType, RowShape, SqlStateOf, StatementValue,
};
use uuid::Uuid;

use crate::client::{CallerConnection, CallerStatementError, DriverFailureCause};

#[derive(Debug)]
pub(crate) struct DriverError(CallerStatementError);

impl std::fmt::Display for DriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.message)
    }
}

impl std::error::Error for DriverError {}

pub(crate) struct ConnectionAdapter<'c, C: CallerConnection>(pub(crate) &'c mut C);

impl<'c, C: CallerConnection> CoreCallerTransaction for ConnectionAdapter<'c, C> {
    type Error = DriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, Self::Error> {
        let (sql, owned_params) = prepare_sql_and_params(statement);
        let param_refs: Vec<&str> = owned_params.iter().map(|text| &**text).collect();
        match statement.shape() {
            RowShape::NoRows => {
                let count = self
                    .0
                    .execute(&sql, &param_refs)
                    .await
                    .map_err(DriverError)?;
                Ok(CallerResult::Affected(count))
            }
            RowShape::One => {
                let raw_rows = self.0.query(&sql, &param_refs).await.map_err(DriverError)?;
                if raw_rows.len() != 1 {
                    let bound = perennial_core::operations::caller::RowBound::new(1)
                        .unwrap_or_else(|_| {
                            crate::link::defect(
                                "caller_transaction".to_owned(),
                                "row bound of one refused".to_owned(),
                            )
                        });
                    let bounded = BoundedRows::new(statement.name(), bound, Vec::new())
                        .unwrap_or_else(|e| {
                            crate::link::defect("caller_transaction".to_owned(), e.to_string())
                        });
                    return Ok(CallerResult::Rows(bounded));
                }
                let mut parsed = parse_rows(statement, raw_rows).map_err(DriverError)?;
                let row = parsed.remove(0);
                Ok(CallerResult::One(row))
            }
            RowShape::AtMost(bound) => {
                let raw_rows = self.0.query(&sql, &param_refs).await.map_err(DriverError)?;
                let parsed = parse_rows(statement, raw_rows).map_err(DriverError)?;
                let bounded = BoundedRows::new(statement.name(), bound, parsed).map_err(|e| {
                    DriverError(CallerStatementError {
                        cause: DriverFailureCause::DriverFailed,
                        message: e.to_string(),
                    })
                })?;
                Ok(CallerResult::Rows(bounded))
            }
        }
    }

    fn sql_state(error: &Self::Error) -> SqlStateOf {
        match error.0.cause {
            DriverFailureCause::RefusedByDatabase { sqlstate } => {
                SqlStateOf::Database(sqlstate.code())
            }
            DriverFailureCause::ConnectionLost => SqlStateOf::ConnectionLost,
            DriverFailureCause::DriverFailed => SqlStateOf::NotADatabaseError,
        }
    }
}

/// Rewrites any `StatementValue::Null` placeholders `$k` in `statement.sql()`
/// into `NULL` (outside quoted literals and identifiers), renumbers remaining
/// placeholders, and formats non-null parameter values as PostgreSQL text. A
/// statement with no null value, and a text value, are borrowed.
fn prepare_sql_and_params(statement: &CallerStatement) -> (Cow<'_, str>, Vec<Cow<'_, str>>) {
    let params = statement.parameters();
    let mut new_index: Vec<Option<usize>> = Vec::with_capacity(params.len());
    let mut owned: Vec<Cow<'_, str>> = Vec::with_capacity(params.len());
    for value in params {
        if matches!(value, StatementValue::Null(_)) {
            new_index.push(None);
        } else {
            owned.push(format_pg_param(value));
            new_index.push(Some(owned.len()));
        }
    }
    if new_index.iter().all(Option::is_some) {
        return (Cow::Borrowed(statement.sql()), owned);
    }
    let sql = rewrite_sql_placeholders(statement.sql(), &new_index);
    (Cow::Owned(sql), owned)
}

fn rewrite_sql_placeholders(sql: &str, new_index: &[Option<usize>]) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = sql.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if in_single {
            out.push(ch);
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        if in_double {
            out.push(ch);
            if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if ch == '\'' {
            in_single = true;
            out.push(ch);
            continue;
        }
        if ch == '"' {
            in_double = true;
            out.push(ch);
            continue;
        }
        if ch == '$' {
            let start = idx + 1;
            let mut end = start;
            while let Some(&(at, digit)) = chars.peek() {
                if !digit.is_ascii_digit() {
                    break;
                }
                end = at + 1;
                let _ = chars.next();
            }
            if end > start {
                let slot = sql[start..end]
                    .parse::<usize>()
                    .ok()
                    .and_then(|pos| pos.checked_sub(1))
                    .and_then(|index| new_index.get(index));
                if let Some(slot) = slot {
                    match slot {
                        Some(mapped) => {
                            out.push('$');
                            out.push_str(&mapped.to_string());
                        }
                        None => out.push_str("NULL"),
                    }
                    continue;
                }
                out.push('$');
                out.push_str(&sql[start..end]);
                continue;
            }
        }
        out.push(ch);
    }
    out
}

/// The text of a statement that the server refused, as each driver adapter gives it: the message of the server, then
/// its detail and its hint, each on a line of its own.
#[cfg(any(feature = "tokio-postgres", feature = "sqlx"))]
pub(crate) fn server_error_text(message: &str, detail: Option<&str>, hint: Option<&str>) -> String {
    let mut text = message.to_owned();
    if let Some(detail) = detail {
        text.push_str("\nDETAIL: ");
        text.push_str(detail);
    }
    if let Some(hint) = hint {
        text.push_str("\nHINT: ");
        text.push_str(hint);
    }
    text
}

/// Writes the lowercase hex digits of `bytes` at the end of `out`.
fn push_hex(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
}

/// The PostgreSQL text of the `bytea` value `bytes`, in one allocation.
pub(crate) fn pg_bytea_text(bytes: &[u8]) -> String {
    const PREFIX: &str = "\\x";
    let mut out = String::with_capacity(PREFIX.len() + bytes.len() * 2);
    out.push_str(PREFIX);
    push_hex(&mut out, bytes);
    out
}

/// The PostgreSQL text of the `bytea[]` value `items`, in one allocation.
pub(crate) fn pg_bytea_array_text<B: AsRef<[u8]>>(items: &[B]) -> String {
    // An element is quoted, so the backslash of its prefix is escaped.
    const ITEM_START: &str = "\"\\\\x";
    const ITEM_END: &str = "\"";
    let braces_and_commas = 2 + items.len().saturating_sub(1);
    let of_items: usize = items
        .iter()
        .map(|item| ITEM_START.len() + item.as_ref().len() * 2 + ITEM_END.len())
        .sum();
    let mut out = String::with_capacity(braces_and_commas + of_items);
    out.push('{');
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(ITEM_START);
        push_hex(&mut out, item.as_ref());
        out.push_str(ITEM_END);
    }
    out.push('}');
    out
}

/// The PostgreSQL text of the instant `at`, cut to the microseconds that the server stores: the server rounds a text
/// with more digits.
fn pg_timestamptz_text(at: &DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, false)
}

pub(crate) fn hex_decode(hex: &str) -> Result<Vec<u8>, String> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(format!(
            "odd-length hex bytea literal ({} chars)",
            bytes.len()
        ));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        other => Err(format!("invalid hex character byte 0x{other:02x}")),
    }
}

pub(crate) fn format_pg_array_text_elem(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        if ch == '\\' || ch == '"' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

fn format_pg_param(value: &StatementValue) -> Cow<'_, str> {
    let text = match value {
        StatementValue::Text(s) => return Cow::Borrowed(s),
        StatementValue::Bool(b) => if *b { "true" } else { "false" }.to_owned(),
        StatementValue::Int2(v) => v.to_string(),
        StatementValue::Int4(v) => v.to_string(),
        StatementValue::Int8(v) => v.to_string(),
        StatementValue::Bytea(b) => pg_bytea_text(b),
        StatementValue::Uuid(u) => u.hyphenated().to_string(),
        StatementValue::Timestamptz(t) => pg_timestamptz_text(t),
        StatementValue::Int2Array(vs) => format_plain_array(vs.iter().map(i16::to_string)),
        StatementValue::Int4Array(vs) => format_plain_array(vs.iter().map(i32::to_string)),
        StatementValue::Int8Array(vs) => format_plain_array(vs.iter().map(i64::to_string)),
        StatementValue::UuidArray(vs) => {
            format_plain_array(vs.iter().map(|u| u.hyphenated().to_string()))
        }
        StatementValue::TextArray(vs) => {
            format_plain_array(vs.iter().map(|s| format_pg_array_text_elem(s)))
        }
        StatementValue::ByteaArray(vs) => pg_bytea_array_text(vs),
        StatementValue::TimestamptzArray(vs) => format_plain_array(
            vs.iter()
                .map(|t| format_pg_array_text_elem(&pg_timestamptz_text(t))),
        ),
        StatementValue::Null(_) => String::new(),
    };
    Cow::Owned(text)
}

fn format_plain_array(items: impl Iterator<Item = String>) -> String {
    let mut out = String::from("{");
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&item);
    }
    out.push('}');
    out
}

fn parse_rows(
    statement: &CallerStatement,
    raw_rows: Vec<Vec<Option<String>>>,
) -> Result<Vec<CallerRow>, CallerStatementError> {
    let columns = statement.columns();
    let mut rows = Vec::with_capacity(raw_rows.len());
    for raw_row in raw_rows {
        let mut values = Vec::with_capacity(raw_row.len());
        for (i, cell) in raw_row.into_iter().enumerate() {
            let Some(col) = columns.get(i) else {
                return Err(CallerStatementError {
                    cause: DriverFailureCause::DriverFailed,
                    message: format!(
                        "statement `{}` returned more than {} columns",
                        statement.name(),
                        columns.len()
                    ),
                });
            };
            let parsed = parse_cell(col.value_type, cell).map_err(|msg| CallerStatementError {
                cause: DriverFailureCause::DriverFailed,
                message: format!(
                    "statement `{}` column `{}` decode error: {msg}",
                    statement.name(),
                    col.name
                ),
            })?;
            values.push(parsed);
        }
        rows.push(CallerRow::new(values));
    }
    Ok(rows)
}

fn parse_cell(ty: CallerType, cell: Option<String>) -> Result<StatementValue, String> {
    let Some(text) = cell else {
        return Ok(StatementValue::Null(ty));
    };
    match ty {
        CallerType::Bool => parse_pg_bool(&text).map(StatementValue::Bool),
        CallerType::Int2 => text
            .parse::<i16>()
            .map(StatementValue::Int2)
            .map_err(|e| e.to_string()),
        CallerType::Int4 => text
            .parse::<i32>()
            .map(StatementValue::Int4)
            .map_err(|e| e.to_string()),
        CallerType::Int8 => text
            .parse::<i64>()
            .map(StatementValue::Int8)
            .map_err(|e| e.to_string()),
        CallerType::Text => Ok(StatementValue::Text(text)),
        CallerType::Bytea => parse_pg_bytea(&text).map(StatementValue::Bytea),
        CallerType::Uuid => Uuid::parse_str(&text)
            .map(StatementValue::Uuid)
            .map_err(|e| e.to_string()),
        CallerType::Timestamptz => parse_pg_timestamptz(&text).map(StatementValue::Timestamptz),
        CallerType::Int2Array => parse_pg_array(&text)?
            .into_iter()
            .map(|s| s.parse::<i16>().map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::Int2Array),
        CallerType::Int4Array => parse_pg_array(&text)?
            .into_iter()
            .map(|s| s.parse::<i32>().map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::Int4Array),
        CallerType::Int8Array => parse_pg_array(&text)?
            .into_iter()
            .map(|s| s.parse::<i64>().map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::Int8Array),
        CallerType::TextArray => parse_pg_array(&text).map(StatementValue::TextArray),
        CallerType::ByteaArray => parse_pg_array(&text)?
            .into_iter()
            .map(|s| parse_pg_bytea(&s))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::ByteaArray),
        CallerType::UuidArray => parse_pg_array(&text)?
            .into_iter()
            .map(|s| Uuid::parse_str(&s).map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::UuidArray),
        CallerType::TimestamptzArray => parse_pg_array(&text)?
            .into_iter()
            .map(|s| parse_pg_timestamptz(&s))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::TimestamptzArray),
    }
}

pub(crate) fn parse_pg_bool(text: &str) -> Result<bool, String> {
    match text {
        "t" | "true" | "TRUE" | "1" => Ok(true),
        "f" | "false" | "FALSE" | "0" => Ok(false),
        other => Err(format!("invalid boolean text {other:?}")),
    }
}

pub(crate) fn parse_pg_bytea(text: &str) -> Result<Vec<u8>, String> {
    if let Some(hex) = text
        .strip_prefix("\\x")
        .or_else(|| text.strip_prefix("\\X"))
    {
        return hex_decode(hex);
    }
    let mut out = Vec::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                out.push(b'\\');
                i += 2;
                continue;
            }
            if i + 3 < bytes.len()
                && bytes[i + 1].is_ascii_digit()
                && bytes[i + 2].is_ascii_digit()
                && bytes[i + 3].is_ascii_digit()
            {
                let oct = std::str::from_utf8(&bytes[i + 1..i + 4]).map_err(|e| e.to_string())?;
                let val = u8::from_str_radix(oct, 8).map_err(|e| e.to_string())?;
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    Ok(out)
}

pub(crate) fn parse_pg_timestamptz(text: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return Ok(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(text, fmt) {
            return Ok(dt.with_timezone(&Utc));
        }
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(Utc.from_utc_datetime(&naive));
    }
    Err(format!("invalid timestamptz text {text:?}"))
}

pub(crate) fn parse_pg_array(text: &str) -> Result<Vec<String>, String> {
    let inner = text
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| format!("array literal missing braces: {text:?}"))?;
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    let mut chars = inner.chars().peekable();
    while chars.peek().is_some() {
        if chars.peek() == Some(&'"') {
            let _ = chars.next();
            let mut item = String::new();
            let mut closed = false;
            while let Some(ch) = chars.next() {
                if ch == '\\' {
                    if let Some(escaped) = chars.next() {
                        item.push(escaped);
                    }
                } else if ch == '"' {
                    closed = true;
                    break;
                } else {
                    item.push(ch);
                }
            }
            if !closed {
                return Err(format!("unterminated quoted array element in {text:?}"));
            }
            items.push(item);
            if chars.peek() == Some(&',') {
                let _ = chars.next();
            }
        } else {
            let mut item = String::new();
            while let Some(&ch) = chars.peek() {
                if ch == ',' {
                    let _ = chars.next();
                    break;
                }
                item.push(ch);
                let _ = chars.next();
            }
            items.push(item);
        }
    }
    Ok(items)
}

#[cfg(all(test, any(feature = "tokio-postgres", feature = "sqlx")))]
mod tests {
    use super::server_error_text;

    #[test]
    fn a_server_error_text_keeps_message_detail_and_hint() {
        assert_eq!(
            server_error_text(
                "could not serialize access due to read/write dependencies",
                Some("Reason code: Canceled on identification as a pivot"),
                Some("Retry the transaction"),
            ),
            "could not serialize access due to read/write dependencies\n\
             DETAIL: Reason code: Canceled on identification as a pivot\n\
             HINT: Retry the transaction",
        );
    }

    #[test]
    fn a_server_error_text_without_detail_or_hint_is_the_message() {
        assert_eq!(
            server_error_text("could not serialize access", None, None),
            "could not serialize access",
        );
    }
}

#[cfg(test)]
mod cost_tests;
#[cfg(test)]
mod row_shape_tests;
