//! Feature-gated driver adapters implementing [`crate::CallerConnection`].

use chrono::{DateTime, Utc};
use tokio_postgres::types::{ToSql, Type};
use uuid::Uuid;

use crate::caller_adapter::{
    format_pg_array_text_elem, hex_encode, parse_pg_array, parse_pg_bool, parse_pg_bytea,
    parse_pg_timestamptz,
};
use crate::client::{CallerConnection, CallerStatementError};

fn server_error_text(message: &str, detail: Option<&str>, hint: Option<&str>) -> String {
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

fn pg_err(err: tokio_postgres::Error) -> CallerStatementError {
    let sqlstate = err.code().map(|c| c.code().to_owned()).unwrap_or_else(|| {
        if err.is_closed() {
            "08006".to_owned()
        } else {
            String::new()
        }
    });
    let message = match err.as_db_error() {
        Some(server) => server_error_text(server.message(), server.detail(), server.hint()),
        None => err.to_string(),
    };
    CallerStatementError { sqlstate, message }
}

fn bind_param(ty: &Type, text: &str) -> Result<Box<dyn ToSql + Sync + Send>, CallerStatementError> {
    let parse_err = |msg: String| CallerStatementError {
        sqlstate: String::new(),
        message: format!("tokio-postgres adapter failed to bind {ty} parameter: {msg}"),
    };
    let boxed: Box<dyn ToSql + Sync + Send> = match *ty {
        Type::BOOL => Box::new(parse_pg_bool(text).map_err(parse_err)?),
        Type::INT2 => Box::new(text.parse::<i16>().map_err(|e| parse_err(e.to_string()))?),
        Type::INT4 => Box::new(text.parse::<i32>().map_err(|e| parse_err(e.to_string()))?),
        Type::INT8 => Box::new(text.parse::<i64>().map_err(|e| parse_err(e.to_string()))?),
        Type::BYTEA => Box::new(parse_pg_bytea(text).map_err(parse_err)?),
        Type::UUID => Box::new(Uuid::parse_str(text).map_err(|e| parse_err(e.to_string()))?),
        Type::TIMESTAMPTZ => Box::new(parse_pg_timestamptz(text).map_err(parse_err)?),
        Type::INT2_ARRAY => {
            let items: Vec<i16> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| s.parse::<i16>().map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            Box::new(items)
        }
        Type::INT4_ARRAY => {
            let items: Vec<i32> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| s.parse::<i32>().map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            Box::new(items)
        }
        Type::INT8_ARRAY => {
            let items: Vec<i64> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| s.parse::<i64>().map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            Box::new(items)
        }
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY => {
            Box::new(parse_pg_array(text).map_err(parse_err)?)
        }
        Type::BYTEA_ARRAY => {
            let items: Vec<Vec<u8>> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| parse_pg_bytea(&s).map_err(parse_err))
                .collect::<Result<_, _>>()?;
            Box::new(items)
        }
        Type::UUID_ARRAY => {
            let items: Vec<Uuid> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| Uuid::parse_str(&s).map_err(|e| parse_err(e.to_string())))
                .collect::<Result<_, _>>()?;
            Box::new(items)
        }
        Type::TIMESTAMPTZ_ARRAY => {
            let items: Vec<DateTime<Utc>> = parse_pg_array(text)
                .map_err(parse_err)?
                .into_iter()
                .map(|s| parse_pg_timestamptz(&s).map_err(parse_err))
                .collect::<Result<_, _>>()?;
            Box::new(items)
        }
        _ => Box::new(text.to_owned()),
    };
    Ok(boxed)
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
            .try_get::<_, Option<Vec<u8>>>(idx)
            .map_err(pg_err)?
            .map(|b| format!("\\x{}", hex_encode(&b))),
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
            .try_get::<_, Option<Vec<Vec<u8>>>>(idx)
            .map_err(pg_err)?
            .map(|vs| {
                format_array(
                    vs.iter()
                        .map(|b| format_pg_array_text_elem(&format!("\\x{}", hex_encode(b)))),
                )
            }),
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
        let stmt = self.prepare(statement).await.map_err(pg_err)?;
        let bound: Vec<Box<dyn ToSql + Sync + Send>> = stmt
            .params()
            .iter()
            .zip(params.iter())
            .map(|(ty, text)| bind_param(ty, text))
            .collect::<Result<_, _>>()?;
        let refs: Vec<&(dyn ToSql + Sync)> =
            bound.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();
        tokio_postgres::Transaction::execute(self, &stmt, &refs)
            .await
            .map_err(pg_err)
    }

    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        let stmt = self.prepare(statement).await.map_err(pg_err)?;
        let bound: Vec<Box<dyn ToSql + Sync + Send>> = stmt
            .params()
            .iter()
            .zip(params.iter())
            .map(|(ty, text)| bind_param(ty, text))
            .collect::<Result<_, _>>()?;
        let refs: Vec<&(dyn ToSql + Sync)> =
            bound.iter().map(|b| &**b as &(dyn ToSql + Sync)).collect();
        let rows = tokio_postgres::Transaction::query(self, &stmt, &refs)
            .await
            .map_err(pg_err)?;
        let cols = stmt.columns();
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let mut cells = Vec::with_capacity(cols.len());
            for (idx, col) in cols.iter().enumerate() {
                cells.push(read_cell(row, idx, col.type_())?);
            }
            out.push(cells);
        }
        Ok(out)
    }
}

#[cfg(test)]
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
