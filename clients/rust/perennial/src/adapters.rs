//! Feature-gated driver adapters implementing [`crate::CallerConnection`].

use chrono::{DateTime, Utc};
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};
use uuid::Uuid;

use crate::caller_adapter::{
    format_pg_array_text_elem, pg_bytea_array_text, pg_bytea_text, server_error_text,
};
use crate::client::{CallerConnection, CallerStatementError, DriverFailureCause, SqlState};

fn pg_err(err: tokio_postgres::Error) -> CallerStatementError {
    let answered = err
        .code()
        .and_then(|code| SqlState::parse(code.code()).ok());
    let cause = match answered {
        Some(sqlstate) => DriverFailureCause::RefusedByDatabase { sqlstate },
        // The driver gives each error of its socket to the task of the connection, and this one to the statement.
        None if err.is_closed() => DriverFailureCause::ConnectionLost,
        None => DriverFailureCause::DriverFailed,
    };
    let message = match err.as_db_error() {
        Some(server) => server_error_text(server.message(), server.detail(), server.hint()),
        None => err.to_string(),
    };
    CallerStatementError { cause, message }
}

/// A parameter as its PostgreSQL text. The server reads the text by the type that the statement gives the parameter.
#[derive(Debug)]
struct TextParameter<'a>(&'a str);

impl ToSql for TextParameter<'_> {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
}

/// `params`, each with the type `unknown`: the server takes the type from the statement. So a statement needs no prepare,
/// and it runs in one round trip.
fn typed_by_the_server<'a>(params: &'a [TextParameter<'a>]) -> Vec<(&'a (dyn ToSql + Sync), Type)> {
    params
        .iter()
        .map(|param| (param as &(dyn ToSql + Sync), Type::UNKNOWN))
        .collect()
}

fn text_parameters<'a>(params: &[&'a str]) -> Vec<TextParameter<'a>> {
    params.iter().map(|text| TextParameter(text)).collect()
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
    row: &tokio_postgres::Row,
    idx: usize,
    ty: &Type,
) -> Result<Option<String>, CallerStatementError> {
    let val = match *ty {
        Type::BOOL => row
            .try_get::<_, Option<bool>>(idx)
            .map_err(pg_err)?
            .map(|b| if b { "true" } else { "false" }.to_owned()),
        Type::INT2 => row
            .try_get::<_, Option<i16>>(idx)
            .map_err(pg_err)?
            .map(|v| v.to_string()),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(idx)
            .map_err(pg_err)?
            .map(|v| v.to_string()),
        Type::INT8 => row
            .try_get::<_, Option<i64>>(idx)
            .map_err(pg_err)?
            .map(|v| v.to_string()),
        Type::BYTEA => row
            .try_get::<_, Option<&[u8]>>(idx)
            .map_err(pg_err)?
            .map(pg_bytea_text),
        Type::UUID => row
            .try_get::<_, Option<Uuid>>(idx)
            .map_err(pg_err)?
            .map(|u| u.hyphenated().to_string()),
        Type::TIMESTAMPTZ => row
            .try_get::<_, Option<DateTime<Utc>>>(idx)
            .map_err(pg_err)?
            .map(|t| t.to_rfc3339()),
        Type::INT2_ARRAY => row
            .try_get::<_, Option<Vec<i16>>>(idx)
            .map_err(pg_err)?
            .map(|vs| format_array(vs.iter().map(i16::to_string))),
        Type::INT4_ARRAY => row
            .try_get::<_, Option<Vec<i32>>>(idx)
            .map_err(pg_err)?
            .map(|vs| format_array(vs.iter().map(i32::to_string))),
        Type::INT8_ARRAY => row
            .try_get::<_, Option<Vec<i64>>>(idx)
            .map_err(pg_err)?
            .map(|vs| format_array(vs.iter().map(i64::to_string))),
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY => row
            .try_get::<_, Option<Vec<String>>>(idx)
            .map_err(pg_err)?
            .map(|vs| format_array(vs.iter().map(|s| format_pg_array_text_elem(s)))),
        Type::BYTEA_ARRAY => row
            .try_get::<_, Option<Vec<&[u8]>>>(idx)
            .map_err(pg_err)?
            .map(|vs| pg_bytea_array_text(&vs)),
        Type::UUID_ARRAY => row
            .try_get::<_, Option<Vec<Uuid>>>(idx)
            .map_err(pg_err)?
            .map(|vs| format_array(vs.iter().map(|u| u.hyphenated().to_string()))),
        Type::TIMESTAMPTZ_ARRAY => row
            .try_get::<_, Option<Vec<DateTime<Utc>>>>(idx)
            .map_err(pg_err)?
            .map(|vs| {
                format_array(
                    vs.iter()
                        .map(|t| format_pg_array_text_elem(&t.to_rfc3339())),
                )
            }),
        _ => row.try_get::<_, Option<String>>(idx).map_err(pg_err)?,
    };
    Ok(val)
}

impl CallerConnection for tokio_postgres::Transaction<'_> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        let texts = text_parameters(params);
        self.execute_typed(statement, &typed_by_the_server(&texts))
            .await
            .map_err(pg_err)
    }

    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        let texts = text_parameters(params);
        let rows = self
            .query_typed(statement, &typed_by_the_server(&texts))
            .await
            .map_err(pg_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let cols = row.columns();
            let mut cells = Vec::with_capacity(cols.len());
            for (idx, col) in cols.iter().enumerate() {
                cells.push(read_cell(row, idx, col.type_())?);
            }
            out.push(cells);
        }
        Ok(out)
    }
}
