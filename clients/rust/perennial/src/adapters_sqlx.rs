//! Feature-gated `sqlx` PostgreSQL adapter implementing [`crate::CallerConnection`].

use chrono::{DateTime, Utc};
use sqlx::postgres::{PgArguments, PgConnection, PgDatabaseError, PgRow, PgTypeInfo};
use sqlx::{
    Arguments, AssertSqlSafe, Column, Either, Executor, Postgres, Row, SqlSafeStr, Statement,
    Transaction, TypeInfo,
};
use uuid::Uuid;

use crate::caller_adapter::{
    format_pg_array_text_elem, parse_pg_array, parse_pg_bool, parse_pg_bytea, parse_pg_timestamptz,
    pg_bytea_array_text, pg_bytea_text, server_error_text,
};
use crate::client::{CallerConnection, CallerStatementError, DriverFailureCause, SqlState};

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the errors are the set of the sqlx crate, which can grow: an error that is no server answer and no lost connection is a failure of the driver"
)]
fn sqlx_err(err: sqlx::Error) -> CallerStatementError {
    let cause = match &err {
        sqlx::Error::Database(db) => match db.code().and_then(|code| SqlState::parse(&code).ok()) {
            Some(sqlstate) => DriverFailureCause::RefusedByDatabase { sqlstate },
            None => DriverFailureCause::DriverFailed,
        },
        sqlx::Error::Io(_) | sqlx::Error::PoolClosed | sqlx::Error::PoolTimedOut => {
            DriverFailureCause::ConnectionLost
        }
        _ => DriverFailureCause::DriverFailed,
    };
    let server_error = err
        .as_database_error()
        .and_then(|error| error.try_downcast_ref::<PgDatabaseError>());
    let message = match server_error {
        Some(server) => server_error_text(server.message(), server.detail(), server.hint()),
        None => err.to_string(),
    };
    CallerStatementError { cause, message }
}

fn bind_arg(
    args: &mut PgArguments,
    ty: Option<&PgTypeInfo>,
    text: &str,
) -> Result<(), CallerStatementError> {
    let type_name = ty.map(TypeInfo::name).unwrap_or("TEXT");
    let parse_err = |msg: String| CallerStatementError {
        cause: DriverFailureCause::DriverFailed,
        message: format!("sqlx adapter failed to bind {type_name} parameter: {msg}"),
    };
    let add_err = |err: Box<dyn std::error::Error + Send + Sync>| CallerStatementError {
        cause: DriverFailureCause::DriverFailed,
        message: format!("sqlx adapter failed to encode {type_name} parameter: {err}"),
    };
    match type_name {
        "BOOL" => args
            .add(parse_pg_bool(text).map_err(parse_err)?)
            .map_err(add_err),
        "INT2" => args
            .add(text.parse::<i16>().map_err(|e| parse_err(e.to_string()))?)
            .map_err(add_err),
        "INT4" => args
            .add(text.parse::<i32>().map_err(|e| parse_err(e.to_string()))?)
            .map_err(add_err),
        "INT8" => args
            .add(text.parse::<i64>().map_err(|e| parse_err(e.to_string()))?)
            .map_err(add_err),
        "BYTEA" => args
            .add(parse_pg_bytea(text).map_err(parse_err)?)
            .map_err(add_err),
        "UUID" => args
            .add(Uuid::parse_str(text).map_err(|e| parse_err(e.to_string()))?)
            .map_err(add_err),
        "TIMESTAMPTZ" => args
            .add(parse_pg_timestamptz(text).map_err(parse_err)?)
            .map_err(add_err),
        "INT2[]" => {
            let items: Vec<i16> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| s.parse::<i16>().map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            args.add(items).map_err(add_err)
        }
        "INT4[]" => {
            let items: Vec<i32> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| s.parse::<i32>().map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            args.add(items).map_err(add_err)
        }
        "INT8[]" => {
            let items: Vec<i64> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| s.parse::<i64>().map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            args.add(items).map_err(add_err)
        }
        "TEXT[]" | "VARCHAR[]" => {
            let items = parse_pg_array(text).map_err(parse_err)?;
            args.add(items).map_err(add_err)
        }
        "BYTEA[]" => {
            let items: Vec<Vec<u8>> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| parse_pg_bytea(&s).map_err(parse_err))
                .collect::<Result<_, _>>()?;
            args.add(items).map_err(add_err)
        }
        "UUID[]" => {
            let items: Vec<Uuid> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| Uuid::parse_str(&s).map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            args.add(items).map_err(add_err)
        }
        "TIMESTAMPTZ[]" => {
            let items: Vec<DateTime<Utc>> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| parse_pg_timestamptz(&s).map_err(parse_err))
                .collect::<Result<_, _>>()?;
            args.add(items).map_err(add_err)
        }
        _ => args.add(text.to_owned()).map_err(add_err),
    }
}

fn format_array(items: impl Iterator<Item = String>) -> String {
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

fn read_cell(
    row: &PgRow,
    idx: usize,
    type_name: &str,
) -> Result<Option<String>, CallerStatementError> {
    let val = match type_name {
        "BOOL" => row
            .try_get::<Option<bool>, _>(idx)
            .map_err(sqlx_err)?
            .map(|b| if b { "true" } else { "false" }.to_owned()),
        "INT2" => row
            .try_get::<Option<i16>, _>(idx)
            .map_err(sqlx_err)?
            .map(|v| v.to_string()),
        "INT4" => row
            .try_get::<Option<i32>, _>(idx)
            .map_err(sqlx_err)?
            .map(|v| v.to_string()),
        "INT8" => row
            .try_get::<Option<i64>, _>(idx)
            .map_err(sqlx_err)?
            .map(|v| v.to_string()),
        "BYTEA" => row
            .try_get::<Option<&[u8]>, _>(idx)
            .map_err(sqlx_err)?
            .map(pg_bytea_text),
        "UUID" => row
            .try_get::<Option<Uuid>, _>(idx)
            .map_err(sqlx_err)?
            .map(|u| u.hyphenated().to_string()),
        "TIMESTAMPTZ" => row
            .try_get::<Option<DateTime<Utc>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|t| t.to_rfc3339()),
        "INT2[]" => row
            .try_get::<Option<Vec<i16>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| format_array(vs.iter().map(i16::to_string))),
        "INT4[]" => row
            .try_get::<Option<Vec<i32>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| format_array(vs.iter().map(i32::to_string))),
        "INT8[]" => row
            .try_get::<Option<Vec<i64>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| format_array(vs.iter().map(i64::to_string))),
        "TEXT[]" | "VARCHAR[]" => row
            .try_get::<Option<Vec<String>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| format_array(vs.iter().map(|s| format_pg_array_text_elem(s)))),
        "BYTEA[]" => row
            .try_get::<Option<Vec<Vec<u8>>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| pg_bytea_array_text(&vs)),
        "UUID[]" => row
            .try_get::<Option<Vec<Uuid>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| format_array(vs.iter().map(|u| u.hyphenated().to_string()))),
        "TIMESTAMPTZ[]" => row
            .try_get::<Option<Vec<DateTime<Utc>>>, _>(idx)
            .map_err(sqlx_err)?
            .map(|vs| {
                format_array(
                    vs.iter()
                        .map(|t| format_pg_array_text_elem(&t.to_rfc3339())),
                )
            }),
        _ => row.try_get::<Option<String>, _>(idx).map_err(sqlx_err)?,
    };
    Ok(val)
}

async fn build_args(
    conn: &mut PgConnection,
    statement: &str,
    params: &[&str],
) -> Result<PgArguments, CallerStatementError> {
    let mut args = PgArguments::default();
    if params.is_empty() {
        return Ok(args);
    }
    let prepared = Executor::prepare(
        &mut *conn,
        AssertSqlSafe(statement.to_owned()).into_sql_str(),
    )
    .await
    .map_err(sqlx_err)?;
    let types = match prepared.parameters() {
        Some(Either::Left(types)) => types,
        _ => &[],
    };
    for (idx, text) in params.iter().enumerate() {
        bind_arg(&mut args, types.get(idx), text)?;
    }
    Ok(args)
}

impl CallerConnection for Transaction<'_, Postgres> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        let args = build_args(self, statement, params).await?;
        let done = sqlx::query_with(AssertSqlSafe(statement.to_owned()), args)
            .execute(&mut **self)
            .await
            .map_err(sqlx_err)?;
        Ok(done.rows_affected())
    }

    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        let args = build_args(self, statement, params).await?;
        let rows = sqlx::query_with(AssertSqlSafe(statement.to_owned()), args)
            .fetch_all(&mut **self)
            .await
            .map_err(sqlx_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let cols = row.columns();
            let mut cells = Vec::with_capacity(cols.len());
            for (idx, col) in cols.iter().enumerate() {
                cells.push(read_cell(row, idx, col.type_info().name())?);
            }
            out.push(cells);
        }
        Ok(out)
    }
}
