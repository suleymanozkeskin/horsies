//! No function or operator that another schema can take over runs in a body or a statement without a bound path.
//!
//! PostgreSQL looks in `pg_catalog` first, but a function or an operator of another schema of the search path wins when
//! its argument types fit better: `nextval(text)` for a text literal, `unnest(uuid[])`, `numeric * integer`. A role that
//! can create in such a schema could then run its code as the role of Perennial. Three places run with a path that
//! Perennial does not set: a function with no `SET search_path`, a statement on the connection of an app, and each
//! statement behind a transaction pooler.
//!
//! The server decides, not a list:
//!
//! 1. Every SQL text of the production source ([`sql_of_the_source`]) and every expression of a function that binds no
//!    path becomes the body of a function `BEGIN ATOMIC`. PostgreSQL parses it and runs nothing. The stored form names
//!    each function, each operator and each type of the text.
//! 2. The schema `trap` gets a function or an operator for each of these names, with every combination of the types that
//!    stand in one text with it, where `pg_catalog` has no form with exactly these types. So a new statement or a new
//!    release of PostgreSQL brings its own traps.
//! 3. Each text is parsed again with the path `trap, public`. A trap that PostgreSQL picks is a dependency of the
//!    function (`pg_depend`), or the text does not parse any more: the traps answer `boolean`.
//!
//! A function that takes any type is also checked by its name ([`BUILT_INS_TO_QUALIFY`]). That scan needs no server.

use std::collections::{BTreeMap, BTreeSet};

use tokio_postgres::Client;

use crate::sql_of_source::{sql_of_the_source, ParameterTypes, SqlOfSource, OPEN_TABLE};

/// The first words of a statement that PostgreSQL can store in a function `BEGIN ATOMIC`.
const QUERY_WORDS: [&str; 5] = ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE"];

/// The first words of a text that is no query. None of them calls a function, but for `CREATE` and `DO`, whose texts
/// are in [`CHECKED_BY_HAND`].
const OTHER_WORDS: [&str; 9] = [
    "SAVEPOINT",
    "RELEASE",
    "ROLLBACK",
    "COMMIT",
    "SET",
    "RESET",
    "BEGIN",
    "LISTEN",
    "UNLISTEN",
];

/// The beginning of each text that PostgreSQL cannot store and that calls functions, with the reason that no trap
/// takes one over.
const CHECKED_BY_HAND: [(&str, &str); 4] = [
    (
        "DO $wait$ DECLARE v_held integer[]",
        "each function has its schema, and each operator has its exact types",
    ),
    ("CREATE SCHEMA perennial", "it calls nothing"),
    (
        "CREATE TABLE IF NOT EXISTS \"public\".perennial_app_outbox",
        "now() and octet_length(bytea) have their exact types",
    ),
    (
        "CREATE INDEX IF NOT EXISTS perennial_app_outbox_queued",
        "it calls nothing",
    ),
];

/// The beginning and the end of each text that is only the first part of a statement. The whole statement is judged.
const FIRST_PARTS: [(&str, &str); 2] = [
    (
        "WITH leaves_in_drop_order AS (",
        "WITH leaves_in_drop_order AS (",
    ),
    ("WITH lock_acq AS MATERIALIZED (", "RETURNING command_id )"),
];

/// The texts whose parameter types neither the source nor PostgreSQL gives: the file, the beginning, and the types.
const TYPES_BY_HAND: [(&str, &str, &str); 2] = [
    ("broker/output_chunks.rs", "WITH fence AS ( SELECT 1 FROM", "uuid,int4,int8,int2,int2,bytea,int8"),
    (
        "durable/frontier/step_batch_rows.rs",
        "INSERT INTO",
        "uuid,int2,timestamptz,int4,bytea,int2,int2,int4[],uuid[],uuid[],int4[],text[],int8,int4[],bytea[]",
    ),
];

/// The built-ins that a text names with `pg_catalog`, because another schema can have a form that fits better: they take
/// a value of any type, or the name of a relation. The test with a server compares the list with what the texts use.
const BUILT_INS_TO_QUALIFY: [&str; 16] = [
    "array_agg",
    "array_lower",
    "array_ndims",
    "array_position",
    "array_positions",
    "array_to_string",
    "cardinality",
    "count",
    "jsonb_agg",
    "jsonb_build_object",
    "nextval",
    "num_nonnulls",
    "num_nulls",
    "pg_relation_size",
    "to_jsonb",
    "unnest",
];

/// How many combinations of fact tables one text with open tables may try. Three open tables of 14 give 2,744.
const TABLE_TRIES: usize = 3_000;

/// How many objects one transaction makes. Each holds locks to its end, and the server is shared.
const OBJECTS_OF_A_TRANSACTION: usize = 200;

/// The function that holds the text under test, in a transaction that is rolled back.
const PROBE: &str = "public.built_ins_probe";

/// One text with the types and the names of its parameters.
struct Text {
    place: String,
    sql: String,
    /// The list between the brackets of `CREATE FUNCTION`.
    parameters: String,
}

/// What the stored form of one text names, by object id.
#[derive(Default)]
struct Names {
    functions: BTreeSet<u32>,
    operators: BTreeSet<u32>,
    types: BTreeSet<u32>,
}

/// The first line of an error of the server, or of the driver.
fn reason(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(server) => server.message().to_owned(),
        None => error.to_string(),
    }
}

fn spaced(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The length of the quoted part at the start of `text`: `'..'`, `".."` or `$tag$..$tag$`.
fn quoted_length(text: &str) -> Option<usize> {
    let first = text.chars().next()?;
    match first {
        '\'' | '"' => Some(text[1..].find(first)? + 2),
        '$' => {
            let tag = &text[..text[1..].find('$')? + 2];
            let is_tag = tag[1..tag.len() - 1]
                .chars()
                .all(|c| c.is_ascii_alphabetic() || c == '_');
            is_tag.then(|| text[tag.len()..].find(tag).map(|end| end + 2 * tag.len()))?
        }
        _ => None,
    }
}

/// The statements of `script`, cut at each `;` outside quotes.
fn statements(script: &str) -> Vec<String> {
    let mut found = vec![String::new()];
    let mut at = 0;
    while let Some(c) = script[at..].chars().next() {
        let length = quoted_length(&script[at..]).unwrap_or(c.len_utf8());
        match c {
            ';' => found.push(String::new()),
            _ => found
                .last_mut()
                .expect("one statement")
                .push_str(&script[at..at + length]),
        }
        at += length;
    }
    found
        .iter()
        .map(|one| spaced(one))
        .filter(|one| !one.is_empty())
        .collect()
}

/// `true`: PostgreSQL can store the statement, so the server judges it.
///
/// Panics: a statement of no known kind.
fn is_judged(place: &str, statement: &str) -> bool {
    let by_hand = CHECKED_BY_HAND
        .iter()
        .any(|(beginning, _)| statement.starts_with(beginning));
    let is_part = FIRST_PARTS
        .iter()
        .any(|(beginning, end)| statement.starts_with(beginning) && statement.ends_with(end));
    if by_hand || is_part {
        return false;
    }
    let first = statement.split(' ').next().unwrap_or_default();
    if QUERY_WORDS.contains(&first) {
        return true;
    }
    assert!(
        OTHER_WORDS.contains(&first),
        "{place}: is a text that begins with {first} free of functions? {statement}"
    );
    false
}

/// The types of the parameters of `sql` as the server finds them; the error says why it does not parse.
async fn parameter_types(client: &Client, sql: &str, declared: &str) -> Result<String, String> {
    let list = if declared.is_empty() {
        String::new()
    } else {
        format!("({declared})")
    };
    client
        .batch_execute(&format!("PREPARE probe{list} AS {sql}"))
        .await
        .map_err(|error| reason(&error))?;
    let types = client
        .query_one(
            "SELECT array_to_string(parameter_types::text[], ',') FROM pg_prepared_statements WHERE name = 'probe'",
            &[],
        )
        .await
        .expect("read the types of the parameters")
        .get(0);
    client
        .batch_execute("DEALLOCATE probe")
        .await
        .expect("drop the prepared text");
    Ok(types)
}

/// The names of the open tables of `sql`, in order, each once.
fn open_tables(sql: &str) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    for part in sql.split(OPEN_TABLE[0]).skip(1) {
        let name = part
            .split(OPEN_TABLE[1])
            .next()
            .unwrap_or_default()
            .to_owned();
        if !found.contains(&name) {
            found.push(name);
        }
    }
    found
}

/// `tables`, the ones whose name has the most words of `open` first.
fn by_likeness<'tables>(open: &str, tables: &'tables [String]) -> Vec<&'tables str> {
    let words: Vec<&str> = open
        .split(|c: char| !c.is_ascii_alphabetic())
        .filter(|word| word.len() > 2)
        .collect();
    let mut ordered: Vec<&str> = tables.iter().map(String::as_str).collect();
    ordered.sort_by_key(|table| {
        std::cmp::Reverse(words.iter().filter(|word| table.contains(*word)).count())
    });
    ordered
}

/// `sql` with a table for each open one, so that PostgreSQL parses it, and the types of its parameters.
async fn closed(
    client: &Client,
    sql: &str,
    declared: &str,
    tables: &[String],
) -> Result<(String, String), String> {
    let open = open_tables(sql);
    let choices: Vec<Vec<&str>> = open.iter().map(|name| by_likeness(name, tables)).collect();
    let combinations: usize = choices.iter().map(Vec::len).product();
    let mut first_reason = None;
    for combination in 0..combinations.min(TABLE_TRIES) {
        let mut rest = combination;
        let mut text = sql.to_owned();
        for (name, tables) in open.iter().zip(&choices) {
            text = text.replace(
                &format!("{}{name}{}", OPEN_TABLE[0], OPEN_TABLE[1]),
                tables[rest % tables.len()],
            );
            rest /= tables.len();
        }
        match parameter_types(client, &text, declared).await {
            Ok(types) => return Ok((text, types)),
            Err(reason) => first_reason = first_reason.or(Some(reason)),
        }
    }
    Err(first_reason.unwrap_or_default())
}

/// The SQL names of the declared types: `Int4Array` is `int4[]`.
fn sql_types(declared: &[String]) -> String {
    let one = |name: &String| match name.strip_suffix("Array") {
        Some(element) => format!("{}[]", element.to_lowercase()),
        None => name.to_lowercase(),
    };
    declared.iter().map(one).collect::<Vec<_>>().join(",")
}

/// The texts of the source that the server judges.
async fn texts_of_the_source(client: &Client, tables: &[String]) -> Vec<Text> {
    let mut texts = Vec::new();
    let mut failed = Vec::new();
    for SqlOfSource {
        place,
        sql,
        parameters,
    } in sql_of_the_source()
    {
        for statement in statements(&sql) {
            if !is_judged(&place, &statement) {
                continue;
            }
            let by_hand = TYPES_BY_HAND.iter().find(|(file, beginning, _)| {
                place.starts_with(file) && statement.starts_with(beginning)
            });
            let declared = match (&parameters, by_hand) {
                (ParameterTypes::Declared(types), _) => sql_types(types),
                (ParameterTypes::NotDeclared, Some((_, _, types))) => (*types).to_owned(),
                (ParameterTypes::NotDeclared, None) => String::new(),
            };
            match closed(client, &statement, &declared, tables).await {
                Ok((sql, parameters)) => texts.push(Text {
                    place: place.clone(),
                    sql,
                    parameters,
                }),
                Err(reason) => failed.push(format!("{place}: {reason}\n    {statement}")),
            }
        }
    }
    assert!(
        failed.is_empty(),
        "texts that PostgreSQL does not parse:\n{}",
        failed.join("\n")
    );
    texts
}

/// `text` cut at the ` THEN ` that ends its condition: one inside brackets belongs to a `CASE`.
fn condition_and_rest(text: &str) -> Option<(&str, &str)> {
    let mut depth = 0_i32;
    for (at, c) in text.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ' ' if depth == 0 && text[at..].starts_with(" THEN ") => {
                return Some((&text[..at], &text[at + 6..]))
            }
            _ => {}
        }
    }
    None
}

/// The queries of a PL/pgSQL body: each condition, each assigned value, each answer and each statement.
fn queries_of_body(body: &str) -> Vec<String> {
    const LEADING: [&str; 6] = ["BEGIN ", "ELSE ", "THEN ", "LOOP ", "DECLARE ", "END "];
    let without_comments: String = body
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n");
    let mut found = Vec::new();
    for part in statements(&without_comments) {
        let mut rest = part.as_str();
        loop {
            let begin = rest;
            for word in LEADING {
                rest = rest.strip_prefix(word).unwrap_or(rest);
            }
            for word in ["IF ", "ELSIF ", "WHEN "] {
                let after = rest.strip_prefix("EXCEPTION ").unwrap_or(rest);
                if let Some((condition, after)) =
                    after.strip_prefix(word).and_then(condition_and_rest)
                {
                    if word != "WHEN " {
                        found.push(format!("SELECT {condition}"));
                    }
                    rest = after;
                }
            }
            if rest == begin {
                break;
            }
        }
        if let Some((_, value)) = rest
            .split_once(" := ")
            .filter(|(name, _)| !name.contains(['(', '\'']))
        {
            found.push(format!("SELECT {value}"));
        } else if let Some(query) = rest
            .strip_prefix("PERFORM ")
            .or_else(|| rest.strip_prefix("RETURN "))
        {
            found.push(format!("SELECT {query}"));
        } else if QUERY_WORDS.iter().any(|word| rest.starts_with(word)) {
            found.push(without_targets(rest));
        }
    }
    found
}

/// `SELECT a INTO v FROM t` without `INTO v`.
fn without_targets(query: &str) -> String {
    match (query.starts_with("SELECT "), query.split_once(" INTO ")) {
        (true, Some((columns, rest))) => match rest.split_once(" FROM ") {
            Some((_, tables)) => format!("{columns} FROM {tables}"),
            None => columns.to_owned(),
        },
        (true, None) | (false, _) => query.to_owned(),
    }
}

/// The local names of a PL/pgSQL body with their types, as more parameters. Each body has the name `FOUND`.
fn local_names(body: &str) -> Vec<String> {
    let declared = body
        .split_once("DECLARE")
        .and_then(|(_, rest)| rest.split_once("BEGIN"))
        .map_or("", |(names, _)| names);
    let of_the_body = statements(declared);
    let names = of_the_body.iter().map(|one| {
        one.split(" := ")
            .next()
            .unwrap_or_default()
            .replace(" CONSTANT ", " ")
    });
    names.chain(["found boolean".to_owned()]).collect()
}

/// The texts of the functions that bind no search path. Each body gives one text or more.
async fn texts_of_unbound_functions(client: &Client) -> (usize, Vec<Text>) {
    let rows = client
        .query(
            "SELECT p.proname::text, l.lanname::text, p.prosrc, pg_get_function_arguments(p.oid) \
             FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang \
             WHERE p.pronamespace = 'perennial'::regnamespace \
               AND NOT coalesce('search_path=perennial, pg_temp' = ANY(p.proconfig), false) \
             ORDER BY 1",
            &[],
        )
        .await
        .expect("read the functions that bind no path");
    let mut texts = Vec::new();
    for row in &rows {
        let (name, language, body): (String, String, String) = (row.get(0), row.get(1), row.get(2));
        let mut parameters: Vec<String> = Some(row.get::<_, String>(3))
            .filter(|list| !list.is_empty())
            .into_iter()
            .collect();
        let queries = match language.as_str() {
            "sql" => statements(&body),
            "plpgsql" => {
                parameters.extend(local_names(&body));
                queries_of_body(&body)
            }
            other => panic!("{name}: no reader for the language {other}"),
        };
        assert!(
            !queries.is_empty(),
            "{name}: the reader finds no query in the body"
        );
        let parameters = parameters.join(", ");
        texts.extend(queries.into_iter().map(|sql| Text {
            place: name.clone(),
            sql,
            parameters: parameters.clone(),
        }));
    }
    (rows.len(), texts)
}

/// Stores `text` under the search path `path` and gives what `read` reads of it. Nothing stays.
async fn stored(
    client: &Client,
    text: &Text,
    path: &str,
    read: &str,
) -> Result<Vec<tokio_postgres::Row>, String> {
    let script = format!(
        "BEGIN; SET LOCAL search_path = {path}; \
         CREATE FUNCTION {PROBE}({}) RETURNS void LANGUAGE sql BEGIN ATOMIC {}; END; \
         SET LOCAL search_path = pg_catalog",
        text.parameters, text.sql
    );
    let made = client
        .batch_execute(&script)
        .await
        .map_err(|error| reason(&error));
    let rows = match made {
        Ok(()) => Ok(client.query(read, &[]).await.expect("read the stored text")),
        Err(reason) => Err(reason),
    };
    client
        .batch_execute("ROLLBACK")
        .await
        .expect("drop the stored text");
    rows
}

/// The object ids after the fields `names` of a stored form.
fn ids(form: &str, names: &[&str]) -> BTreeSet<u32> {
    let words: Vec<&str> = form.split_whitespace().collect();
    words
        .windows(2)
        .filter(|pair| {
            pair[0]
                .strip_prefix(':')
                .is_some_and(|field| names.contains(&field))
        })
        .filter_map(|pair| pair[1].parse().ok())
        .filter(|id| *id != 0)
        .collect()
}

/// What each text names, and the texts that do not parse without a trap.
async fn names_of(client: &Client, texts: &[Text]) -> Vec<Names> {
    let mut found = Vec::new();
    let mut failed = Vec::new();
    for text in texts {
        let read = format!("SELECT prosqlbody::text FROM pg_proc WHERE oid = '{PROBE}'::regproc");
        match stored(client, text, "public", &read).await {
            Ok(rows) => {
                let form: String = rows[0].get(0);
                found.push(Names {
                    functions: ids(&form, &["funcid", "aggfnoid", "winfnoid"]),
                    operators: ids(&form, &["opno"]),
                    types: ids(
                        &form,
                        &[
                            "consttype",
                            "vartype",
                            "paramtype",
                            "funcresulttype",
                            "opresulttype",
                            "aggtype",
                            "wintype",
                            "resulttype",
                            "coalescetype",
                            "minmaxtype",
                            "casetype",
                            "array_typeid",
                            "element_typeid",
                        ],
                    ),
                });
            }
            Err(reason) => failed.push(format!("{}: {reason}\n    {}", text.place, text.sql)),
        }
    }
    assert!(
        failed.is_empty(),
        "texts that PostgreSQL does not store:\n{}",
        failed.join("\n")
    );
    found
}

/// The statements that make the traps for one set of names: one row for each trap that `pg_catalog` has no exact form
/// of. `$1` functions, `$2` operators, `$3` types. An array stands with its element, and an operator with one and with
/// two arguments. The types that take any value are no types of a value, so they are left out.
const TRAPS_SQL: &str = "\
WITH kinds AS ( \
    SELECT DISTINCT format_type(t.oid, NULL) AS name, t.oid \
    FROM pg_type given \
    JOIN pg_type t ON t.oid IN (given.oid, given.typelem) \
    WHERE given.oid = ANY($3::oid[]) AND t.typtype <> 'p' \
), used AS ( \
    SELECT DISTINCT p.proname, p.pronargs, p.proargtypes::oid[] AS declared, p.provariadic <> 0 AS any_count \
    FROM pg_proc p WHERE p.oid = ANY($1::oid[]) AND p.pronamespace = 'pg_catalog'::regnamespace \
), lists AS ( \
    SELECT u.proname, ARRAY[a.oid] AS types, ARRAY[a.name] AS names FROM used u, kinds a \
    WHERE u.pronargs = 1 OR u.any_count \
    UNION \
    SELECT u.proname, ARRAY[a.oid, b.oid], ARRAY[a.name, b.name] FROM used u, kinds a, kinds b \
    WHERE u.pronargs = 2 OR u.any_count \
    UNION \
    SELECT u.proname, r.types, ARRAY(SELECT format_type(one, NULL) FROM unnest(r.types) WITH ORDINALITY AS o(one, at) ORDER BY at) \
    FROM used u, kinds a, generate_series(1, u.pronargs) AS place, \
         LATERAL (SELECT ARRAY(SELECT CASE WHEN at = place THEN a.oid ELSE one END \
                               FROM unnest(u.declared) WITH ORDINALITY AS o(one, at) ORDER BY at) AS types) AS r \
    WHERE u.pronargs > 2 AND NOT u.any_count \
), signs AS ( \
    SELECT DISTINCT o.oprname FROM pg_operator o \
    WHERE o.oid = ANY($2::oid[]) AND o.oprnamespace = 'pg_catalog'::regnamespace \
) \
SELECT format('CREATE FUNCTION trap.%I(%s) RETURNS boolean LANGUAGE plpgsql AS %L', l.proname, array_to_string(l.names, ', '), \
              'BEGIN RAISE EXCEPTION ''a trap ran''; END') AS make \
FROM lists l \
WHERE NOT EXISTS (SELECT 1 FROM pg_proc p WHERE p.proname = l.proname AND p.pronamespace = 'pg_catalog'::regnamespace \
                                            AND p.proargtypes::oid[] = l.types) \
UNION \
SELECT format('CREATE FUNCTION trap.operator_trap(%s, %s) RETURNS boolean LANGUAGE plpgsql AS %L', a.name, b.name, \
              'BEGIN RAISE EXCEPTION ''a trap ran''; END') \
FROM kinds a, kinds b WHERE EXISTS (SELECT 1 FROM signs) \
UNION \
SELECT format('CREATE OPERATOR trap.%s (FUNCTION = trap.operator_trap, LEFTARG = %s, RIGHTARG = %s)', s.oprname, a.name, b.name) \
FROM signs s, kinds a, kinds b \
WHERE NOT EXISTS (SELECT 1 FROM pg_operator o WHERE o.oprname = s.oprname AND o.oprnamespace = 'pg_catalog'::regnamespace \
                                                AND o.oprleft = a.oid AND o.oprright = b.oid)";

/// Makes the traps for what the texts name. Gives their count.
async fn set_the_traps(client: &Client, names: &[Names]) -> usize {
    client
        .batch_execute("CREATE SCHEMA trap")
        .await
        .expect("make the schema of the traps");
    let mut functions = BTreeSet::new();
    let mut operators = BTreeSet::new();
    let list = |ids: &BTreeSet<u32>| ids.iter().copied().collect::<Vec<u32>>();
    for one in names {
        let given = [list(&one.functions), list(&one.operators), list(&one.types)];
        let rows = client
            .query(TRAPS_SQL, &[&given[0], &given[1], &given[2]])
            .await
            .expect("choose the traps");
        for make in rows.iter().map(|row| row.get::<_, String>(0)) {
            let kind = if make.starts_with("CREATE OPERATOR") {
                &mut operators
            } else {
                &mut functions
            };
            let _is_new = kind.insert(make);
        }
    }
    // An operator needs its function, so all functions come first.
    let all: Vec<String> = functions.into_iter().chain(operators).collect();
    for some in all.chunks(OBJECTS_OF_A_TRANSACTION) {
        client
            .batch_execute(&some.join("; "))
            .await
            .expect("make some traps");
    }
    all.len()
}

/// The traps that PostgreSQL picks for a text, by name.
const PICKED_SQL: &str = "\
SELECT DISTINCT pg_describe_object(d.refclassid, d.refobjid, 0) FROM pg_depend d \
WHERE d.classid = 'pg_proc'::regclass AND d.objid = 'public.built_ins_probe'::regproc \
  AND (d.refobjid IN (SELECT oid FROM pg_proc WHERE pronamespace = 'trap'::regnamespace) \
       OR d.refobjid IN (SELECT oid FROM pg_operator WHERE oprnamespace = 'trap'::regnamespace))";

/// One line for each text in which a trap takes a place.
async fn taken_over(client: &Client, texts: &[Text]) -> Vec<String> {
    let mut found = Vec::new();
    for text in texts {
        let how = match stored(client, text, "trap, public", PICKED_SQL).await {
            Ok(rows) if rows.is_empty() => continue,
            Ok(rows) => rows
                .iter()
                .map(|row| row.get::<_, String>(0))
                .collect::<Vec<_>>()
                .join(", "),
            Err(reason) => format!("it parses with no trap only: {reason}"),
        };
        found.push(format!("{}: {how}\n    {}", text.place, text.sql));
    }
    found
}

/// The built-ins that the texts use and that take a value of any type or the name of a relation, by name.
async fn built_ins_to_qualify(client: &Client, names: &[Names]) -> BTreeSet<String> {
    let functions: BTreeSet<u32> = names
        .iter()
        .flat_map(|one| one.functions.iter().copied())
        .collect();
    client
        .query(
            "SELECT DISTINCT p.proname::text FROM pg_proc p, unnest(p.proargtypes::oid[]) AS a(type) \
             JOIN pg_type t ON t.oid = a.type \
             WHERE p.oid = ANY($1::oid[]) AND p.pronamespace = 'pg_catalog'::regnamespace \
               AND (t.typtype = 'p' OR t.oid = 'regclass'::regtype)",
            &[&functions.into_iter().collect::<Vec<u32>>()],
        )
        .await
        .expect("read the built-ins to qualify")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The calls of `names` in `sql` without a schema. `unnest` of two arrays or more is no such call: PostgreSQL gives the
/// name its schema itself, and only when the text has none. `count(*)` has no argument, so its exact form is in
/// `pg_catalog`.
fn calls_without_schema(sql: &str, names: &BTreeSet<String>) -> Vec<String> {
    let mut found = Vec::new();
    for (at, _) in sql.match_indices('(') {
        let name_at = sql[..at]
            .rfind(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .map_or(0, |place| place + 1);
        let name = &sql[name_at..at];
        if !names.contains(&name.to_lowercase()) || sql[..name_at].ends_with('.') {
            continue;
        }
        let mut depth = 0_usize;
        let mut commas = 0_usize;
        for c in sql[at..].chars() {
            match c {
                '(' | '[' => depth += 1,
                ')' | ']' => depth -= 1,
                ',' if depth == 1 => commas += 1,
                _ => {}
            }
            if depth == 0 {
                break;
            }
        }
        let has_its_schema = name == "unnest" && commas > 0;
        let has_no_argument = sql[at..].starts_with("(*)");
        if !has_its_schema && !has_no_argument {
            found.push(sql[name_at..].chars().take(60).collect());
        }
    }
    found
}

/// One line for each call of a [`BUILT_INS_TO_QUALIFY`] in `sql` that has no schema.
fn without_schema(place: &str, sql: &str) -> Vec<String> {
    let names = BUILT_INS_TO_QUALIFY.map(str::to_owned).into();
    calls_without_schema(sql, &names)
        .iter()
        .map(|call| format!("{place}: write pg_catalog. before {call}"))
        .collect()
}

async fn fact_tables(client: &Client) -> Vec<String> {
    client
        .query(
            "SELECT relname::text FROM pg_class WHERE relnamespace = 'perennial'::regnamespace AND relkind IN ('p', 'r') \
             AND NOT relispartition ORDER BY relkind, relname",
            &[],
        )
        .await
        .expect("read the tables")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The objects that a statement names and that the install does not make: the outbox of an app, and the test clock.
async fn make_the_other_objects(client: &Client, source: &[SqlOfSource]) {
    for text in source
        .iter()
        .filter(|text| text.sql.starts_with("CREATE TABLE IF NOT EXISTS"))
    {
        client
            .batch_execute(&text.sql)
            .await
            .expect("make a table of the outbox");
    }
    client
        .batch_execute(perennial_core_store::broker::test_clock::INSTALL_TEST_CLOCK_SQL)
        .await
        .expect("install the test clock");
}

/// The part of the check that needs no server: a call of a built-in that takes any type has its schema.
#[test]
fn each_call_of_a_built_in_that_takes_any_type_names_pg_catalog() {
    let faults: Vec<String> = sql_of_the_source()
        .iter()
        .flat_map(|text| without_schema(&text.place, &text.sql))
        .collect();
    assert!(
        faults.is_empty(),
        "another schema can take over a built-in:\n{}",
        faults.join("\n")
    );
}

/// Every function that binds no path, and every statement of the source, names the built-ins so that no other schema of
/// the search path takes one over.
#[tokio::test]
async fn no_other_schema_takes_over_a_built_in_of_a_text_without_a_bound_path() {
    let database = crate::installed_database::installed_database().await;
    let client = database.client();
    make_the_other_objects(client, &sql_of_the_source()).await;
    client
        .batch_execute("SET search_path = public")
        .await
        .expect("the path of an app");
    let tables = fact_tables(client).await;

    let (functions, mut texts) = texts_of_unbound_functions(client).await;
    let of_functions = texts.len();
    texts.extend(texts_of_the_source(client, &tables).await);
    let names = names_of(client, &texts).await;
    let to_qualify = built_ins_to_qualify(client, &names).await;
    assert_eq!(
        to_qualify.iter().collect::<Vec<_>>(),
        BUILT_INS_TO_QUALIFY.iter().collect::<Vec<_>>(),
        "the list BUILT_INS_TO_QUALIFY, left: what the texts use"
    );
    let mut faults: Vec<String> = texts
        .iter()
        .flat_map(|text| without_schema(&text.place, &text.sql))
        .collect();
    let traps = set_the_traps(client, &names).await;
    faults.extend(taken_over(client, &texts).await);
    eprintln!(
        "{functions} functions with {of_functions} texts, {} texts of the source, {traps} traps, {} faults",
        texts.len() - of_functions,
        faults.len()
    );
    assert!(
        faults.is_empty(),
        "another schema can take over a built-in:\n{}",
        faults.join("\n")
    );
    database.drop().await;
}

/// Each of `calls` as a text with the types of its parameters.
async fn texts_of_kinds(client: &Client, calls: Vec<&str>) -> Vec<Text> {
    let mut texts = Vec::new();
    for sql in calls {
        texts.push(Text {
            place: "a kind".to_owned(),
            sql: sql.to_owned(),
            parameters: parameter_types(client, sql, "")
                .await
                .expect("the text parses"),
        });
    }
    texts
}

/// The check finds each kind of call that another schema can take over, and passes the repaired form of each.
#[tokio::test]
async fn the_traps_catch_each_kind_of_call_and_pass_its_repaired_form() {
    let database = crate::installed_database::installed_database().await;
    let client = database.client();
    let kinds: BTreeMap<&str, &str> = BTreeMap::from([
        (
            "SELECT nextval('perennial.perennial_feed_pending_seq')",
            "SELECT pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass)",
        ),
        (
            "SELECT u FROM unnest($1::uuid[]) AS u",
            "SELECT u FROM pg_catalog.unnest($1::uuid[]) AS u",
        ),
        (
            "SELECT cardinality($1::int4[])",
            "SELECT pg_catalog.cardinality($1::int4[])",
        ),
        (
            "SELECT num_nulls($1::int4, $2::int4)",
            "SELECT pg_catalog.num_nulls($1::int4, $2::int4)",
        ),
        (
            "SELECT to_char($1::date, 'YYYY')",
            "SELECT pg_catalog.to_char($1::date, 'YYYY')",
        ),
        (
            "SELECT convert_to($1::text, 'UTF8')",
            "SELECT pg_catalog.convert_to($1::text, 'UTF8')",
        ),
        (
            "SELECT $1::int8 * interval '1 second'",
            "SELECT $1::int8::float8 * interval '1 second'",
        ),
        ("SELECT 'a_' || $1::int4", "SELECT 'a_' || $1::int4::text"),
        (
            "SELECT $1::int4[] @> $2::int4[]",
            "SELECT $1::int4[] OPERATOR(pg_catalog.@>) $2::int4[]",
        ),
    ]);
    let open = texts_of_kinds(client, kinds.keys().copied().collect()).await;
    let repaired = texts_of_kinds(client, kinds.values().copied().collect()).await;
    let mut names = names_of(client, &open).await;
    names.extend(names_of(client, &repaired).await);
    let _traps = set_the_traps(client, &names).await;
    assert_eq!(taken_over(client, &open).await.len(), kinds.len());
    assert_eq!(taken_over(client, &repaired).await, Vec::<String>::new());
    database.drop().await;
}
