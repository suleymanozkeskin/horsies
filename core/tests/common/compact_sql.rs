//! SQL texts in one form, for the scans that look for a statement in them.

/// Remove `-- ...` SQL single-line comments while preserving newlines.
pub fn strip_sql_line_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    for line in sql.lines() {
        let code = match line.find("--") {
            Some(idx) => &line[..idx],
            None => line,
        };
        out.push_str(code);
        out.push('\n');
    }
    out
}

/// Normalize whitespace, ASCII case and the schema qualifier `perennial.` so SQL
/// pattern checks cannot be bypassed by line breaks, extra spaces, casing, or
/// a name with or without its schema.
pub fn compact_sql(sql: &str) -> String {
    strip_sql_line_comments(sql)
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect::<String>()
        .to_ascii_uppercase()
        .replace("PERENNIAL.PERENNIAL_", "PERENNIAL_")
}
