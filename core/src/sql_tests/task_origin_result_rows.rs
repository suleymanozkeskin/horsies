//! The `task_origin` column of every function result after the migration
//! chain is text (migration 1032): no row of a function body gives a boolean
//! there.
//!
//! - The test reads each live function whose result has a `task_origin`
//!   column (`pg_proc`, after the chain and the reader publication) and
//!   finds the select lists of its body that give a result row.
//! - A result row is a select list with one item per result column, or a
//!   list with a `format` placeholder (`%<n>$s`) before the origin item,
//!   which is read from the end. A list that ends at `INTO` fills variables
//!   and is not a result row; a list of one `*` item gives the rows of
//!   another function or table.
//! - The origin item of a result row must not be `NULL::boolean`, `TRUE`,
//!   `FALSE` or a `::boolean` cast. A PL/pgSQL body is checked at run time
//!   only, so a boolean there is a refusal (SQLSTATE 42804) of the branch
//!   that returns the row.

use super::harness::{describe, BaselineDatabase};

/// Publishes the history readers: the staged readers return the origin too.
const PUBLISH_READERS_SQL: &str = "SELECT outcome FROM horsies_publish_history_readers()";

/// Each function of the current schema whose result has a `task_origin`
/// column: its name, its result column names in order, and its body.
const ORIGIN_FUNCTIONS_SQL: &str = "
    SELECT p.proname::text, c.names, p.prosrc
    FROM pg_proc AS p
    JOIN pg_namespace AS n ON n.oid = p.pronamespace AND n.nspname = current_schema()
    CROSS JOIN LATERAL (
        SELECT array_agg(a.name ORDER BY a.position) AS names
        FROM unnest(p.proargnames, p.proargmodes::text[]) WITH ORDINALITY AS a(name, mode, position)
        WHERE a.mode = 't'
    ) AS c
    WHERE 'task_origin' = ANY (c.names)
    ORDER BY p.proname
";

/// The column whose result rows the test reads.
const ORIGIN_COLUMN: &str = "task_origin";

/// The keywords that end a select list at its own level.
const LIST_ENDS: [&str; 11] = [
    "FROM",
    "INTO",
    "WHERE",
    "UNION",
    "ORDER",
    "GROUP",
    "LIMIT",
    "HAVING",
    "EXCEPT",
    "INTERSECT",
    "WINDOW",
];

/// How a select list ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListEnd {
    /// At `INTO`: the list fills variables.
    Into,
    /// At another keyword, a `;`, a closing bracket, a dollar quote or the end
    /// of the body.
    Other,
}

/// One select list of a function body: its items at its own level.
#[derive(Debug)]
struct SelectList {
    items: Vec<String>,
    end: ListEnd,
}

/// What a select list of a function is, for its origin column.
#[derive(Debug, PartialEq, Eq)]
enum ListRole<'list> {
    /// A result row; the item at the origin column.
    ResultRow(&'list str),
    /// One `*` item: the rows of another function or table.
    RowsOfAnotherSource,
    /// Not a result row of this function.
    Other,
}

/// A function of the chain whose result has a `task_origin` column.
struct OriginFunction {
    name: String,
    result_columns: Vec<String>,
    body: String,
}

/// Whether `character` can be part of an identifier or a keyword.
fn is_word_character(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

/// The keyword or identifier that starts at `index`, in upper case, or
/// `None` when a word character or a `.` comes before `index` (a column of a
/// row, as `t.limit`, is not a keyword).
fn word_at(text: &[char], index: usize) -> Option<String> {
    if index > 0 && (is_word_character(text[index - 1]) || text[index - 1] == '.') {
        return None;
    }
    let word: String = text[index..]
        .iter()
        .take_while(|character| is_word_character(**character))
        .map(char::to_ascii_uppercase)
        .collect();
    (!word.is_empty()).then_some(word)
}

/// Whether a dollar quote (`$$` or `$tag$`) starts at `index`.
fn dollar_quote_at(text: &[char], index: usize) -> bool {
    let tag_length = text[index + 1..]
        .iter()
        .take_while(|character| character.is_ascii_alphabetic() || **character == '_')
        .count();
    text.get(index + 1 + tag_length) == Some(&'$')
}

/// The select list that starts at `start` (after the `SELECT` keyword).
fn read_list(text: &[char], start: usize) -> SelectList {
    let mut items = Vec::new();
    let mut current = String::new();
    let mut depth: usize = 0;
    let mut quoted = false;
    let mut end = ListEnd::Other;
    for index in start..text.len() {
        let character = text[index];
        if quoted {
            current.push(character);
            quoted = character != '\'';
            continue;
        }
        match character {
            '\'' => quoted = true,
            '(' | '[' => depth += 1,
            ')' | ']' if depth == 0 => break,
            ')' | ']' => depth -= 1,
            ';' if depth == 0 => break,
            '$' if depth == 0 && dollar_quote_at(text, index) => break,
            ',' if depth == 0 => {
                items.push(current.trim().to_owned());
                current.clear();
                continue;
            }
            _ if depth == 0 => match word_at(text, index) {
                Some(word) if word == "INTO" => {
                    end = ListEnd::Into;
                    break;
                }
                Some(word) if LIST_ENDS.contains(&word.as_str()) => break,
                Some(_) | None => {}
            },
            _ => {}
        }
        current.push(character);
    }
    items.push(current.trim().to_owned());
    SelectList { items, end }
}

/// Every select list of `body`, in order. Line comments are left out.
fn select_lists(body: &str) -> Vec<SelectList> {
    let text: Vec<char> = body
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n")
        .chars()
        .collect();
    (0..text.len())
        .filter(|index| word_at(&text, *index).as_deref() == Some("SELECT"))
        .map(|index| read_list(&text, index + "SELECT".len()))
        .collect()
}

/// Whether `item` holds a `format` placeholder (`%<n>$s`).
fn has_placeholder(item: &str) -> bool {
    item.match_indices('%').any(|(index, _)| {
        let rest = &item[index + 1..];
        let digits = rest.chars().take_while(char::is_ascii_digit).count();
        digits > 0 && rest[digits..].starts_with("$s")
    })
}

/// What `list` is for a result of `column_count` columns whose origin is at
/// `origin_index`.
fn list_role(list: &SelectList, column_count: usize, origin_index: usize) -> ListRole<'_> {
    let from_the_end = column_count - origin_index;
    match (list.end, list.items.as_slice()) {
        (ListEnd::Into, _) => ListRole::Other,
        (ListEnd::Other, [only]) if only.ends_with('*') => ListRole::RowsOfAnotherSource,
        (ListEnd::Other, items) if items.len() == column_count => {
            ListRole::ResultRow(&items[origin_index])
        }
        (ListEnd::Other, items)
            if items.len() >= from_the_end
                && items[..items.len() - from_the_end]
                    .iter()
                    .any(|item| has_placeholder(item)) =>
        {
            ListRole::ResultRow(&items[items.len() - from_the_end])
        }
        (ListEnd::Other, _) => ListRole::Other,
    }
}

/// Whether `item` gives a boolean: `NULL::boolean`, `TRUE`, `FALSE` or a
/// `::boolean` cast, with or without an `AS` alias.
fn gives_a_boolean(item: &str) -> bool {
    let upper = item.trim().to_ascii_uppercase();
    let value = match upper.rsplit_once(" AS ") {
        Some((value, alias)) if alias.chars().all(is_word_character) => value.trim(),
        Some(_) | None => upper.as_str(),
    };
    value == "TRUE" || value == "FALSE" || value.ends_with("::BOOLEAN")
}

/// The functions of the chain whose result has a `task_origin` column.
async fn origin_functions() -> Vec<OriginFunction> {
    let database = BaselineDatabase::create(&[PUBLISH_READERS_SQL]).await;
    let session = database.session().await;
    session
        .client()
        .query(ORIGIN_FUNCTIONS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the origin functions: {}", describe(&error)))
        .iter()
        .map(|row| OriginFunction {
            name: row.get(0),
            result_columns: row.get(1),
            body: row.get(2),
        })
        .collect()
}

/// A body with each kind of select list, for a result of four columns whose
/// origin is the third: a list into variables, a result row, an inner query,
/// a row with a `format` placeholder, the rows of another function and a
/// result row with a text origin. The comment holds a select list too.
const SCAN_BODY: &str = "
DECLARE v_row record;
BEGIN
    SELECT t.id, t.task_name, t.task_origin, t.status INTO v_row FROM horsies_tasks AS t; -- SELECT a, b, TRUE, d
    RETURN QUERY SELECT 'A'::text, 1, NULL::boolean, (SELECT count(*) FROM x)::integer;
    RETURN QUERY EXECUTE format($q$SELECT %1$s, TRUE AS task_origin, 3$q$, 'x');
    RETURN QUERY SELECT * FROM other_function();
    RETURN QUERY SELECT 'B'::text, 2, NULL::text, 4;
END
";

#[test]
fn the_scan_reads_each_kind_of_select_list() {
    let lists = select_lists(SCAN_BODY);
    let roles: Vec<ListRole<'_>> = lists.iter().map(|list| list_role(list, 4, 2)).collect();
    assert_eq!(
        roles,
        [
            ListRole::Other,
            ListRole::ResultRow("NULL::boolean"),
            ListRole::Other,
            ListRole::ResultRow("TRUE AS task_origin"),
            ListRole::RowsOfAnotherSource,
            ListRole::ResultRow("NULL::text"),
        ]
    );
    let booleans: Vec<bool> = [
        "NULL::boolean",
        "TRUE AS task_origin",
        "NULL::text",
        "p.task_origin",
        "x::boolean",
    ]
    .into_iter()
    .map(gives_a_boolean)
    .collect();
    assert_eq!(booleans, [true, true, false, false, true]);
}

#[tokio::test]
async fn no_result_row_of_a_function_gives_a_boolean_task_origin() {
    let functions = origin_functions().await;
    assert!(!functions.is_empty(), "no function returns {ORIGIN_COLUMN}");
    let mut refused = Vec::new();
    for function in &functions {
        let column_count = function.result_columns.len();
        let origin_index = function
            .result_columns
            .iter()
            .position(|column| column == ORIGIN_COLUMN)
            .expect("the query reads only functions with an origin column");
        let lists = select_lists(&function.body);
        let roles: Vec<ListRole<'_>> = lists
            .iter()
            .map(|list| list_role(list, column_count, origin_index))
            .collect();
        assert!(
            roles
                .iter()
                .any(|role| matches!(role, ListRole::ResultRow(_) | ListRole::RowsOfAnotherSource)),
            "the scan finds no result row in {}",
            function.name,
        );
        refused.extend(roles.iter().filter_map(|role| match role {
            ListRole::ResultRow(item) if gives_a_boolean(item) => Some(format!(
                "{}: a result row gives {item} at {ORIGIN_COLUMN} (column {} of {column_count})",
                function.name,
                origin_index + 1,
            )),
            ListRole::ResultRow(_) | ListRole::RowsOfAnotherSource | ListRole::Other => None,
        }));
    }
    assert!(refused.is_empty(), "{refused:#?}");
}
