//! Tests of the contract rules on fixture snapshots, and of the guards that
//! need no database.

use super::*;

const BASE_TEXT: &str = "\
attribute perennial_outcome.1 status text
column perennial_tasks.id text NOT NULL NO DEFAULT
column perennial_tasks.note text NULL NO DEFAULT
constraint perennial_tasks.perennial_tasks_pkey PRIMARY KEY (id)
function perennial_claim(p_queue text) -> SETOF perennial_tasks
protocol input_envelope version 1
";

/// The files of the embedded baseline chain of this build, with its version.
fn migration_sql_file_texts() -> Vec<(i64, &'static str, &'static str)> {
    perennial_core::BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, text)| (1, *name, *text))
        .collect()
}

/// The empty payload of the gap notice of every channel.
const GAP_NOTICE_PAYLOAD: &str = "";

fn snapshot(text: &str) -> Snapshot {
    Snapshot::parse(text).expect("a canonical fixture")
}

fn items_of(text: &str) -> Vec<ContractItem> {
    snapshot(text).items().to_vec()
}

/// The base fixture with `extra` lines added, in canonical order.
fn base_with(extra: &[&str]) -> Snapshot {
    let mut items = items_of(BASE_TEXT);
    for text in extra {
        items.push(ContractItem::parse(text).expect("a fixture line"));
    }
    Snapshot::new(items).expect("a valid fixture")
}

/// The base fixture without the lines that start with `prefix`.
fn base_without(prefix: &str) -> Snapshot {
    let items = items_of(BASE_TEXT)
        .into_iter()
        .filter(|item| !item.render().starts_with(prefix))
        .collect();
    Snapshot::new(items).expect("a valid fixture")
}

fn input(computed: Snapshot, scope: CheckScope) -> ContractCheckInput {
    ContractCheckInput {
        committed: computed.clone(),
        computed,
        scope,
    }
}

/// The scope of the patch release 0.9.1 after a release with the base fixture.
fn patch_release() -> CheckScope {
    CheckScope::PatchRelease {
        version: ReleaseVersion::parse("0.9.1").expect("a version"),
        previous: snapshot(BASE_TEXT),
    }
}

/// Whether a change is the one that a case expects.
type ChangeMatcher = fn(&ContractChange) -> bool;

fn violations(result: Result<(), ContractViolations>) -> Vec<ContractViolation> {
    result.expect_err("the check fails").violations().to_vec()
}

// ---- release line and version ----

#[test]
fn a_release_version_is_minor_or_patch_by_its_last_number() {
    assert_eq!(
        ReleaseVersion::parse("0.9.0").expect("minor").kind(),
        ReleaseKind::Minor
    );
    assert_eq!(
        ReleaseVersion::parse("v0.8.2").expect("patch").kind(),
        ReleaseKind::Patch
    );
    for refused in ["0.8", "0.8.2.1", "0.8.x", "0.8.2-rc1", "", "v"] {
        assert!(ReleaseVersion::parse(refused).is_err(), "{refused:?}");
    }
}

// ---- snapshot text ----

#[test]
fn a_snapshot_renders_the_text_that_it_parses() {
    let parsed = snapshot(BASE_TEXT);
    assert_eq!(parsed.render(), BASE_TEXT);
    assert_eq!(parsed.items().len(), 6);
}

#[test]
fn an_unsorted_snapshot_text_is_not_canonical() {
    let unsorted = "protocol input_envelope version 1\ncolumn t.a text NULL NO DEFAULT\n";
    assert_eq!(Snapshot::parse(unsorted), Err(SnapshotError::NotCanonical));
}

#[test]
fn a_snapshot_text_without_a_final_newline_is_not_canonical() {
    assert_eq!(
        Snapshot::parse("column t.a text NULL NO DEFAULT"),
        Err(SnapshotError::NotCanonical)
    );
}

#[test]
fn a_line_that_is_no_item_is_refused_with_its_number() {
    let text = "column t.a text NULL NO DEFAULT\nnonsense\n";
    assert_eq!(
        Snapshot::parse(text),
        Err(SnapshotError::LineNotAnItem {
            line_number: 2,
            text: "nonsense".to_owned()
        })
    );
}

#[test]
fn a_repeated_item_is_refused() {
    let text = "column t.a text NULL NO DEFAULT\ncolumn t.a text NULL NO DEFAULT\n";
    assert!(matches!(
        Snapshot::parse(text),
        Err(SnapshotError::DuplicateItem { .. })
    ));
}

#[test]
fn each_kind_of_item_parses_from_its_line() {
    for text in [
        "function perennial_f(a integer, b text) -> TABLE(x integer, y text)",
        "function perennial_g() -> void",
        "column t.a timestamp with time zone NOT NULL DEFAULT",
        "constraint t.c CHECK ((a > 0))",
        "constraint t.u UNIQUE (a, b)",
        "constraint t.p PRIMARY KEY (a)",
        "constraint t.f FOREIGN KEY (a) REFERENCES u(id)",
        "protocol notify x payload task_id",
        "unique_index t.t_a_key CREATE UNIQUE INDEX t_a_key ON public.t USING btree (a)",
        "trigger t.t_notify CREATE TRIGGER t_notify AFTER INSERT ON public.t FOR EACH ROW EXECUTE FUNCTION f()",
        "attribute perennial_outcome.2 code integer",
        "function perennial_p(a integer DEFAULT 1) -> PROCEDURE",
    ] {
        let item = ContractItem::parse(text).expect(text);
        assert_eq!(item.render(), text);
    }
}

// ---- rule 1 ----

#[test]
fn rule_1_a_stale_snapshot_fails_with_the_difference() {
    let mut check = input(snapshot(BASE_TEXT), CheckScope::Branch);
    check.committed = base_without("protocol");
    let failed = violations(check_contract(&check));
    assert_eq!(failed.len(), 1);
    match &failed[0] {
        ContractViolation::SnapshotStale {
            only_in_computed,
            only_in_committed,
        } => {
            assert_eq!(only_in_computed.len(), 1);
            assert!(only_in_committed.is_empty());
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn rule_1_a_fresh_snapshot_passes() {
    assert_eq!(
        check_contract(&input(snapshot(BASE_TEXT), CheckScope::Branch)),
        Ok(())
    );
}

// ---- rule 2 ----

#[test]
fn each_change_of_the_contract_is_found() {
    let base = snapshot(BASE_TEXT);
    let table_constraint =
        "constraint perennial_tasks.perennial_tasks_note_check CHECK ((note <> ''::text))";
    let required_column = "column perennial_tasks.owner text NOT NULL NO DEFAULT";
    let cases: [(Snapshot, ChangeMatcher); 9] = [
        (base_without("function"), |change| {
            matches!(
                change,
                ContractChange::ItemRemoved(ContractItem::Function(_))
            )
        }),
        (base_with(&[table_constraint]), |change| {
            matches!(change, ContractChange::ConstraintAddedToExistingTable(_))
        }),
        (base_with(&[required_column]), |change| {
            matches!(
                change,
                ContractChange::RequiredColumnAddedToExistingTable(_)
            )
        }),
        (
            base_with(&["protocol notify x payload task_id"]),
            |change| matches!(change, ContractChange::ProtocolItemAdded(_)),
        ),
        (
            base_with(&["constraint perennial_tasks.perennial_tasks_second_pkey PRIMARY KEY (note)"]),
            |change| matches!(change, ContractChange::ConstraintAddedToExistingTable(_)),
        ),
        (
            base_with(&[
                "unique_index perennial_tasks.perennial_tasks_note_idx CREATE UNIQUE INDEX perennial_tasks_note_idx ON public.perennial_tasks USING btree (note)",
            ]),
            |change| matches!(change, ContractChange::UniqueIndexAddedToExistingTable(_)),
        ),
        (
            base_with(&[
                "trigger perennial_tasks.perennial_tasks_notify CREATE TRIGGER perennial_tasks_notify AFTER INSERT ON public.perennial_tasks FOR EACH ROW EXECUTE FUNCTION f()",
            ]),
            |change| matches!(change, ContractChange::TriggerAdded(_)),
        ),
        (
            base_with(&["attribute perennial_outcome.2 code integer"]),
            |change| matches!(change, ContractChange::AttributeAddedToExistingType(_)),
        ),
        (
            base_with(&["constraint perennial_tasks.perennial_tasks_id_key UNIQUE (id)"]),
            |change| matches!(change, ContractChange::ConstraintAddedToExistingTable(_)),
        ),
    ];
    for (computed, expected) in cases {
        let changes = contract_changes(&base, &computed);
        assert_eq!(changes.len(), 1, "{changes:?}");
        assert!(expected(&changes[0]), "{changes:?}");
    }
}

#[test]
fn a_changed_item_is_a_removal_and_an_addition() {
    let mut items = items_of(BASE_TEXT);
    items.retain(|item| !item.render().starts_with("protocol"));
    items.push(ContractItem::parse("protocol input_envelope version 2").expect("item"));
    let changes = contract_changes(&snapshot(BASE_TEXT), &Snapshot::new(items).expect("valid"));
    assert_eq!(changes.len(), 2);
}

#[test]
fn a_change_that_older_builds_do_not_read_is_no_contract_change() {
    let base = snapshot(BASE_TEXT);
    let computed = base_with(&[
        "function perennial_new(p integer) -> integer",
        "column perennial_tasks.extra text NULL NO DEFAULT",
        "column perennial_tasks.counter integer NOT NULL DEFAULT",
        "column perennial_new_table.id text NOT NULL NO DEFAULT",
        "constraint perennial_new_table.perennial_new_table_pkey PRIMARY KEY (id)",
        "constraint perennial_new_table.perennial_new_table_id_check CHECK ((id <> ''::text))",
        "unique_index perennial_new_table.perennial_new_table_id_idx CREATE UNIQUE INDEX perennial_new_table_id_idx ON public.perennial_new_table USING btree (id)",
        "attribute perennial_new_outcome.1 status text",
    ]);
    assert_eq!(contract_changes(&base, &computed), Vec::new());
}

#[test]
fn a_patch_release_keeps_the_contract_of_the_previous_release() {
    assert_eq!(
        check_contract(&input(snapshot(BASE_TEXT), patch_release())),
        Ok(())
    );
    let harmless = base_with(&["column perennial_tasks.extra text NULL NO DEFAULT"]);
    assert_eq!(check_contract(&input(harmless, patch_release())), Ok(()));
    let changed = base_with(&["protocol notify x payload task_id"]);
    let failed = violations(check_contract(&input(changed, patch_release())));
    assert!(matches!(
        failed.as_slice(),
        [ContractViolation::PatchReleaseChangedContract { changes, .. }] if changes.len() == 1
    ));
}

#[test]
fn a_branch_and_a_minor_release_may_change_the_contract() {
    let changed = base_with(&["protocol notify x payload task_id"]);
    for scope in [CheckScope::Branch, CheckScope::MinorRelease] {
        assert_eq!(check_contract(&input(changed.clone(), scope)), Ok(()));
    }
}

#[test]
fn every_failed_rule_is_reported() {
    let changed = base_with(&["protocol notify x payload task_id"]);
    let mut check = input(changed, patch_release());
    check.committed = base_without("protocol");
    assert_eq!(violations(check_contract(&check)).len(), 2);
}

// ---- the cross-build protocol ----

/// The calls that name a notification channel: `pg_notify` sends the notice
/// at the commit of its transaction, and `perennial_owe_notice` owes it to the drain, which sends it after the commit.
const NOTICE_CALLS: [&str; 2] = ["pg_notify(", "perennial_owe_notice("];

/// The `pg_notify` call of the drain `perennial_send_owed_notices` that sends the gap notice of each overflowed channel.
const DRAIN_GAP_SEND: &str = "pg_notify(v_gap.channel,";

/// The `pg_notify` calls of the drain `perennial_send_owed_notices`. They send again the channels of the owed rows and of the
/// overflowed channels, so they name no channel of their own.
const DRAIN_SENDS: [&str; 2] = ["pg_notify(v_notice.channel,", DRAIN_GAP_SEND];

/// The first notice call in `text`: its position and the call.
fn next_notice_call(text: &str) -> Option<(usize, &'static str)> {
    NOTICE_CALLS
        .iter()
        .filter_map(|call| text.find(call).map(|position| (position, *call)))
        .min_by_key(|(position, _)| *position)
}

/// The channel of each notice call ([`NOTICE_CALLS`]) in `sql`, with
/// comments removed. A channel built as `'prefix' || ...` is a queue
/// prefix. A definition of `perennial_owe_notice` (`FUNCTION
/// perennial_owe_notice(`) and the two sends of the drain ([`DRAIN_SENDS`])
/// name no channel.
fn notify_channels(sql: &str) -> Vec<NotifyChannel> {
    let code: String = sql
        .lines()
        .map(|line| line.split("--").next().unwrap_or(""))
        .collect::<Vec<&str>>()
        .join("\n");
    let mut channels = Vec::new();
    let mut rest = code.as_str();
    while let Some((position, call)) = next_notice_call(rest) {
        let names_no_channel = rest[..position].ends_with("FUNCTION ")
            || DRAIN_SENDS
                .iter()
                .any(|send| rest[position..].starts_with(send));
        rest = rest[position + call.len()..].trim_start();
        if names_no_channel {
            continue;
        }
        let literal_body = rest
            .strip_prefix('\'')
            .unwrap_or_else(|| panic!("a notice channel that is not a literal: {rest:.60}"));
        let end = literal_body.find('\'').expect("a closed literal");
        let name = &literal_body[..end];
        let after = literal_body[end + 1..].trim_start();
        let channel = match after.starts_with("||") {
            true => NotifyChannel::RoutePrefix(Box::leak(name.to_owned().into_boxed_str())),
            false => NotifyChannel::Exact(Box::leak(name.to_owned().into_boxed_str())),
        };
        channels.push(channel);
        rest = after;
    }
    channels
}

/// One line of a chain file, as the function scan reads it.
enum FunctionLine<'a> {
    /// `CREATE [OR REPLACE] FUNCTION <name>(`: a statement through the end of
    /// its dollar-quoted body. `replace` is whether the statement replaces a
    /// function of the same name and argument types.
    Create {
        name: &'a str,
        replace: CreateKind,
    },
    /// `DROP FUNCTION [IF EXISTS] <name>(<argument types>)`.
    Drop {
        name: &'a str,
        absent: DropOfAbsent,
    },
    /// `ALTER FUNCTION <old> RENAME TO <new>;`.
    Rename {
        old: &'a str,
        new: &'a str,
    },
    /// `ALTER TABLE <old> RENAME TO <new>;`: the row type of the table takes
    /// the new name, in the argument types of every function in force.
    TableRename {
        old: &'a str,
        new: &'a str,
    },
    Other,
}

/// Whether a `CREATE` statement may meet a function of the same identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CreateKind {
    /// `CREATE FUNCTION`: the identity is not in force.
    New,
    /// `CREATE OR REPLACE FUNCTION`: it replaces the text of the identity in
    /// force, or adds it.
    OrReplace,
}

/// What a `DROP FUNCTION` of an identity that is not in force means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DropOfAbsent {
    /// `DROP FUNCTION`: the database refuses it, so the scan panics.
    Refused,
    /// `DROP FUNCTION IF EXISTS`: nothing.
    Ignored,
}

/// The identity of a function, as `DROP FUNCTION` names it: its name and
/// its argument types (each parameter less its name; `OUT` parameters are
/// not part of it), each with its whitespace collapsed to one space.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FunctionKey {
    name: String,
    argument_types: Vec<String>,
}

/// The function name at the start of `text`: lowercase ASCII letters, digits
/// and `_`.
fn leading_name(text: &str) -> &str {
    let end = text
        .find(|character: char| {
            !(character.is_ascii_lowercase() || character.is_ascii_digit() || character == '_')
        })
        .unwrap_or(text.len());
    &text[..end]
}

fn function_line(line: &str) -> FunctionLine<'_> {
    let create = match (
        line.strip_prefix("CREATE OR REPLACE FUNCTION "),
        line.strip_prefix("CREATE FUNCTION "),
    ) {
        (Some(rest), _) => Some((rest, CreateKind::OrReplace)),
        (None, Some(rest)) => Some((rest, CreateKind::New)),
        (None, None) => None,
    };
    let drop = match (
        line.strip_prefix("DROP FUNCTION IF EXISTS "),
        line.strip_prefix("DROP FUNCTION "),
    ) {
        (Some(rest), _) => Some((rest, DropOfAbsent::Ignored)),
        (None, Some(rest)) => Some((rest, DropOfAbsent::Refused)),
        (None, None) => None,
    };
    let renamed_pair = |prefix: &str| {
        line.strip_prefix(prefix)
            .and_then(|rest| rest.trim_end().strip_suffix(';'))
            .and_then(|rest| rest.split_once(" RENAME TO "))
    };
    match (
        create,
        drop,
        renamed_pair("ALTER FUNCTION "),
        renamed_pair("ALTER TABLE "),
    ) {
        (Some((rest, replace)), _, _, _) => FunctionLine::Create {
            name: leading_name(rest),
            replace,
        },
        (None, Some((rest, absent)), _, _) => FunctionLine::Drop {
            name: leading_name(rest),
            absent,
        },
        (None, None, Some((old, new)), _) => FunctionLine::Rename { old, new },
        (None, None, None, Some((old, new))) => FunctionLine::TableRename { old, new },
        (None, None, None, None) => FunctionLine::Other,
    }
}

/// The parameter declarations of the list whose `(` is the first one at or
/// after `start` in `text`, split at the commas outside parentheses, each
/// with its whitespace collapsed to one space.
fn parameter_declarations(text: &str, start: usize, file: &str) -> Vec<String> {
    let open = start
        + text[start..]
            .find('(')
            .unwrap_or_else(|| panic!("{file}: a function at byte {start} has no parameter list"));
    let mut depth = 0_usize;
    let mut pieces = Vec::new();
    let mut piece_start = open + 1;
    for (offset, character) in text[open + 1..].char_indices() {
        let index = open + 1 + offset;
        match (character, depth) {
            ('(', _) => depth += 1,
            (')', 0) => {
                pieces.push(&text[piece_start..index]);
                return pieces
                    .iter()
                    .map(|piece| piece.split_whitespace().collect::<Vec<_>>().join(" "))
                    .filter(|declaration| !declaration.is_empty())
                    .collect();
            }
            (')', _) => depth -= 1,
            (',', 0) => {
                pieces.push(&text[piece_start..index]);
                piece_start = index + 1;
            }
            _ => {}
        }
    }
    panic!("{file}: the parameter list at byte {open} does not close")
}

/// The argument types of the parameter declarations of a `CREATE`: each
/// declaration less its parameter name, `OUT` parameters left out.
fn argument_types(declarations: &[String], file: &str) -> Vec<String> {
    declarations
        .iter()
        .filter_map(|declaration| match declaration.split_once(' ') {
            Some(("OUT", _)) => None,
            Some((_, declared_type)) => Some(declared_type.to_owned()),
            None => panic!("{file}: parameter {declaration:?} has no name and type"),
        })
        .collect()
}

/// The end (exclusive) of the function statement that starts at `start` in
/// `text`: the end of the line that closes its body. The body is quoted with
/// the first dollar tag (`$$`, `$body$`) after `start`.
fn function_statement_end(text: &str, start: usize, file: &str) -> usize {
    let open = start
        + text[start..].find('$').unwrap_or_else(|| {
            panic!("{file}: a function at byte {start} has no dollar-quoted body")
        });
    let tag_length = text[open + 1..]
        .find('$')
        .unwrap_or_else(|| panic!("{file}: an open dollar tag at byte {open}"))
        + 2;
    let tag = &text[open..open + tag_length];
    let close = open
        + tag_length
        + text[open + tag_length..]
            .find(tag)
            .unwrap_or_else(|| panic!("{file}: the body that opens at byte {open} does not close"));
    text[close..]
        .find('\n')
        .map_or(text.len(), |end| close + end + 1)
}

/// The text of each function that the chain leaves in force, by its identity
/// ([`FunctionKey`]): its newest `CREATE [OR REPLACE] FUNCTION` statement.
/// - A `CREATE FUNCTION` of an identity in force panics; a
///   `CREATE OR REPLACE` replaces its text or adds it.
/// - A `DROP FUNCTION` removes its identity; a drop of an identity that is
///   not in force panics, unless the drop is `IF EXISTS`.
/// - A rename line moves the text of the one function of the old name to the
///   new name (the body is the old one until a later CREATE of the new
///   name); a name with no function or with more than one overload panics,
///   as the database refuses an ambiguous rename.
/// - A table rename renames the row type in the argument types, so a later
///   `CREATE OR REPLACE` that names the new type replaces the same function.
fn live_function_texts(
    files: &[(i64, &'static str, &'static str)],
) -> std::collections::BTreeMap<FunctionKey, &'static str> {
    let mut live = std::collections::BTreeMap::new();
    for (_, file, text) in files {
        let mut position = 0;
        while position < text.len() {
            let line_end = text[position..]
                .find('\n')
                .map_or(text.len(), |end| position + end + 1);
            match function_line(&text[position..line_end]) {
                FunctionLine::Create { name, replace } => {
                    let declarations = parameter_declarations(text, position, file);
                    let key = FunctionKey {
                        name: name.to_owned(),
                        argument_types: argument_types(&declarations, file),
                    };
                    let end = function_statement_end(text, position, file);
                    let replaced = live.insert(key.clone(), &text[position..end]);
                    match (replace, replaced) {
                        (CreateKind::New, Some(_)) => panic!("{file}: creates {key:?} twice"),
                        (CreateKind::New, None) | (CreateKind::OrReplace, _) => {}
                    }
                    position = end;
                    continue;
                }
                FunctionLine::Drop { name, absent } => {
                    let key = FunctionKey {
                        name: name.to_owned(),
                        argument_types: parameter_declarations(text, position, file),
                    };
                    match (live.remove(&key), absent) {
                        (Some(_), _) | (None, DropOfAbsent::Ignored) => {}
                        (None, DropOfAbsent::Refused) => {
                            panic!("{file}: drops {key:?}, which is not in force")
                        }
                    }
                }
                FunctionLine::Rename { old, new } => {
                    let overloads: Vec<FunctionKey> =
                        live.keys().filter(|key| key.name == old).cloned().collect();
                    let [key] = overloads.as_slice() else {
                        panic!(
                            "{file}: renames {old}, which has {} overloads in force",
                            overloads.len()
                        )
                    };
                    let body = live.remove(key).expect("the key was read from the map");
                    let renamed = FunctionKey {
                        name: new.to_owned(),
                        argument_types: key.argument_types.clone(),
                    };
                    let _replaced = live.insert(renamed, body);
                }
                FunctionLine::TableRename { old, new } => {
                    let array_old = format!("{old}[]");
                    let array_new = format!("{new}[]");
                    live = live
                        .into_iter()
                        .map(|(key, body)| {
                            let argument_types = key
                                .argument_types
                                .into_iter()
                                .map(|argument| match (argument == old, argument == array_old) {
                                    (true, _) => new.to_owned(),
                                    (false, true) => array_new.clone(),
                                    (false, false) => argument,
                                })
                                .collect();
                            (
                                FunctionKey {
                                    name: key.name,
                                    argument_types,
                                },
                                body,
                            )
                        })
                        .collect();
                }
                FunctionLine::Other => {}
            }
            position = line_end;
        }
    }
    live
}

/// The text in force of the one function named `name` in `live`.
fn only_overload<'a>(
    live: &std::collections::BTreeMap<FunctionKey, &'a str>,
    name: &str,
) -> &'a str {
    let texts: Vec<&str> = live
        .iter()
        .filter(|(key, _)| key.name == name)
        .map(|(_, text)| *text)
        .collect();
    let [text] = texts.as_slice() else {
        panic!("{name} has {} overloads in force", texts.len())
    };
    text
}

/// A CREATE adds a function, a rename moves its text to the new name, a
/// later CREATE of the new name replaces that text, and a DROP removes it.
#[test]
fn the_function_scan_follows_creates_renames_and_drops() {
    let files = [
        (
            1,
            "a.sql",
            "CREATE FUNCTION f() RETURNS void AS $$ SELECT pg_notify('old', ''); $$;\n\
             CREATE FUNCTION k() RETURNS void AS $$ SELECT pg_notify('kept', ''); $$;\n\
             CREATE FUNCTION g() RETURNS void AS $body$ SELECT 1; $body$;\n",
        ),
        (
            2,
            "b.sql",
            "ALTER FUNCTION f RENAME TO h;\n\
             ALTER FUNCTION k RENAME TO m;\n\
             DROP FUNCTION IF EXISTS g();\n\
             CREATE OR REPLACE FUNCTION h() RETURNS void AS $$\n\
             SELECT pg_notify('new', '');\n$$;\n",
        ),
    ];
    let live = live_function_texts(&files);
    assert_eq!(
        live.keys().map(|key| key.name.as_str()).collect::<Vec<_>>(),
        vec!["h", "m"]
    );
    assert_eq!(
        notify_channels(only_overload(&live, "h")),
        vec![NotifyChannel::Exact("new")]
    );
    assert_eq!(
        notify_channels(only_overload(&live, "m")),
        vec![NotifyChannel::Exact("kept")]
    );
}

/// Two overloads of one name are two functions: a CREATE OR REPLACE of one
/// keeps the text of the other, and a DROP with the argument types removes
/// only its own. After a table rename, a CREATE OR REPLACE that names the
/// new row type replaces the function that took the old one.
#[test]
fn the_function_scan_keys_each_overload_by_its_argument_types() {
    let files = [
        (
            1,
            "a.sql",
            "CREATE FUNCTION f(p_id uuid) RETURNS void AS $$ SELECT pg_notify('one', ''); $$;\n\
             CREATE FUNCTION f(p_id uuid, p_note text) RETURNS void AS $$\n\
             SELECT pg_notify('two', '');\n$$;\n\
             CREATE FUNCTION r(p_row old_rows) RETURNS void AS $$ SELECT pg_notify('row', ''); $$;\n",
        ),
        (
            2,
            "b.sql",
            "CREATE OR REPLACE FUNCTION f(p_id uuid) RETURNS void AS $$ SELECT pg_notify('three', ''); $$;\n\
             ALTER TABLE old_rows RENAME TO new_rows;\n\
             CREATE OR REPLACE FUNCTION r(p_row new_rows) RETURNS void AS $$\n\
             SELECT pg_notify('row_again', '');\n$$;\n",
        ),
    ];
    let live = live_function_texts(&files);
    let mut channels: Vec<NotifyChannel> = live
        .values()
        .flat_map(|text| notify_channels(text))
        .collect();
    channels.sort_by_key(|channel| format!("{channel:?}"));
    assert_eq!(
        channels,
        vec![
            NotifyChannel::Exact("row_again"),
            NotifyChannel::Exact("three"),
            NotifyChannel::Exact("two"),
        ]
    );
    let dropped = [(3, "c.sql", "DROP FUNCTION f(\n    uuid, text\n);\n")];
    let after_drop = live_function_texts(&[files[0], files[1], dropped[0]]);
    assert_eq!(
        notify_channels(only_overload(&after_drop, "f")),
        vec![NotifyChannel::Exact("three")]
    );
}

/// The source folder of each crate of the core.
fn core_source_folders() -> Vec<std::path::PathBuf> {
    let repository = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let list = std::fs::read_to_string(repository.join("core/tests/fixtures/crates.toml"))
        .expect("the list of the crates of the core");
    let list: toml::Table = list.parse().expect("the list of the crates is TOML");
    list["crate"]
        .as_array()
        .expect("a list of crates")
        .iter()
        .map(|entry| {
            let folder = entry["folder"].as_str().expect("the folder of a crate");
            repository.join(folder).join("src")
        })
        .collect()
}

/// The files of the core without its tests.
fn core_sources() -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut folders = core_source_folders();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).expect("a folder of the core") {
            let path = entry.expect("an entry of the folder").path();
            let name = path.display().to_string();
            let is_test = ["test_support", "sql_tests", "tests.rs", "_tests", "/tests"];
            if is_test.iter().any(|part| name.contains(part)) {
                continue;
            }
            if path.is_dir() {
                folders.push(path);
            } else if name.ends_with(".rs") {
                let text = std::fs::read_to_string(&path).expect("a source file of the core");
                found.push((name, text));
            }
        }
    }
    found
}

/// The constants of the core whose name ends with `ending`: the name and the text
/// of the value.
fn constants_of_the_core(ending: &str) -> Vec<(String, String)> {
    let mut found: Vec<(String, String)> = core_sources()
        .iter()
        .flat_map(|(_, text)| text.lines())
        .filter_map(|line| {
            let (_, declared) = line.split_once("const ")?;
            let (name, rest) = declared.split_once(':')?;
            let (_, value) = rest.split_once('=')?;
            let value = value.trim().strip_suffix(';')?;
            name.ends_with(ending)
                .then(|| (name.to_owned(), value.trim_matches('"').to_owned()))
        })
        .collect();
    found.sort();
    found.dedup();
    found
}

/// The channels on which a build notifies only itself.
const CHANNELS_OF_ONE_PROCESS: [(&str, &str); 1] = [(
    "perennial_check_",
    "the session check of a worker boot listens to its own notice",
)];

/// The declared list holds the channels that the functions of the schema send,
/// and the channels that the core names.
#[test]
fn every_notice_channel_of_the_schema_and_of_the_core_is_listed() {
    let files = migration_sql_file_texts();
    for send in DRAIN_SENDS {
        assert_eq!(
            files
                .iter()
                .map(|(_, _, text)| text.matches(send).count())
                .sum::<usize>(),
            1,
            "the schema has one drain send {send}"
        );
    }
    let mut found: Vec<String> = live_function_texts(&files)
        .values()
        .flat_map(|text| notify_channels(text))
        .map(|channel| match channel {
            NotifyChannel::Exact(name)
            | NotifyChannel::RoutePrefix(name)
            | NotifyChannel::QueuePrefix(name)
            | NotifyChannel::WorkerPrefix(name) => name.to_owned(),
        })
        .collect();
    for ending in ["CHANNEL", "CHANNEL_PREFIX", "DOORBELL_PREFIX"] {
        found.extend(
            constants_of_the_core(ending)
                .into_iter()
                .map(|(_, value)| value),
        );
    }
    found.retain(|channel| {
        !CHANNELS_OF_ONE_PROCESS
            .iter()
            .any(|(own, _)| own == channel)
    });
    found.sort();
    found.dedup();
    let mut listed: Vec<String> = NOTIFY_DECLARATIONS
        .iter()
        .map(|declaration| match declaration.channel {
            NotifyChannel::Exact(name)
            | NotifyChannel::RoutePrefix(name)
            | NotifyChannel::QueuePrefix(name)
            | NotifyChannel::WorkerPrefix(name) => name.to_owned(),
        })
        .collect();
    listed.sort();
    assert_eq!(found, listed);
}

/// The version constants of the core that name no stored form of the database,
/// each with its reason.
const VERSIONS_OF_NO_STORED_FORM: [(&str, &str); 14] = [
    (
        "PRODUCER_MANIFEST_VERSION",
        "a client and the core of one build",
    ),
    (
        "SCHEDULER_MANIFEST_VERSION",
        "a client and the core of one build",
    ),
    (
        "WORKER_MANIFEST_VERSION",
        "a client and the core of one build",
    ),
    (
        "PROTOCOL_VERSION",
        "a worker and its child processes, of one build",
    ),
    (
        "EVENT_CONTRACT_VERSION",
        "a client and the core of one build",
    ),
    ("BASELINE_MIGRATION_VERSION", "the number of a migration"),
    (
        "BASELINE_MIN_COMPATIBLE_VERSION",
        "the number of a migration",
    ),
    ("MIN_WORKFLOW_VERSION", "the lowest version of a workflow"),
    (
        "WORKFLOW_LIST_CURSOR_VERSION",
        "a page cursor, which a reader holds",
    ),
    (
        "SCHEDULE_CURSOR_VERSION",
        "a page cursor, which a reader holds",
    ),
    (
        "LIMIT_RUNS_CURSOR_VERSION",
        "a page cursor, which a reader holds",
    ),
    (
        "RUN_LIST_CURSOR_VERSION",
        "a page cursor, which a reader holds",
    ),
    (
        "TASK_LIST_CURSOR_VERSION",
        "a page cursor, which a reader holds",
    ),
    (
        "QUARANTINED_LIST_CURSOR_VERSION",
        "a page cursor, which a reader holds",
    ),
];

/// `stored_forms.txt` holds each version constant of the core that names a stored
/// form, with its value. A new constant is a stored form until the list above gives
/// a reason against it.
#[test]
fn the_stored_forms_are_the_version_constants_of_the_core() {
    let expected: Vec<String> = constants_of_the_core("_VERSION")
        .into_iter()
        .filter(|(_, value)| value.parse::<u32>().is_ok())
        .filter(|(name, _)| name != "CURSOR_VERSION")
        .filter(|(name, _)| {
            !VERSIONS_OF_NO_STORED_FORM
                .iter()
                .any(|(other, _)| other == name)
        })
        .map(|(name, value)| format!("{name} {value}"))
        .collect();
    let committed: Vec<String> = STORED_FORMS.lines().map(str::to_owned).collect();
    assert_eq!(committed, expected);
}

#[test]
fn the_scanner_reads_a_channel_on_the_next_line_and_a_prefixed_channel() {
    let sql = "PERFORM pg_notify(\n  'a_channel',\n  x::text);\n\
               PERFORM pg_notify('q_' || name, 'w');\n\
               -- PERFORM pg_notify('commented', 'x');\n";
    assert_eq!(
        notify_channels(sql),
        vec![
            NotifyChannel::Exact("a_channel"),
            NotifyChannel::RoutePrefix("q_")
        ]
    );
}

#[test]
fn the_scanner_reads_an_owed_notice_and_skips_the_definition_and_the_drain() {
    let sql = "CREATE FUNCTION perennial_owe_notice(p_channel text, p_payload text)\n\
               PERFORM pg_notify(v_notice.channel, v_notice.payload);\n\
               PERFORM pg_notify(v_gap.channel, '');\n\
               PERFORM perennial_owe_notice(\n  'b_channel',\n  x::text);\n\
               PERFORM perennial_owe_notice('r_' || name, 'w');\n";
    assert_eq!(
        notify_channels(sql),
        vec![
            NotifyChannel::Exact("b_channel"),
            NotifyChannel::RoutePrefix("r_")
        ]
    );
}

/// The gap notice item names the empty payload. The listener of the core
/// reads that payload as a gap (`GAP_NOTICE_PAYLOAD`), and the one gap send
/// of the drain ([`DRAIN_GAP_SEND`]) sends it as its payload literal.
#[test]
fn the_gap_notice_item_is_the_gap_payload_of_the_listener_and_of_the_drain() {
    assert!(GAP_NOTICE_PAYLOAD.is_empty());
    assert!(
        GAP_NOTICE_PROTOCOL.contains(" payload empty: "),
        "{GAP_NOTICE_PROTOCOL}"
    );
    let rendered: Vec<String> = protocol_items().iter().map(ContractItem::render).collect();
    assert!(rendered.contains(&format!("protocol {GAP_NOTICE_PROTOCOL}")));
    let payloads: Vec<&str> = migration_sql_file_texts()
        .into_iter()
        .flat_map(|(_, _, text)| {
            text.match_indices(DRAIN_GAP_SEND)
                .map(move |(at, send)| &text[at + send.len()..])
        })
        .map(|arguments| {
            let literal = arguments
                .trim_start()
                .strip_prefix('\'')
                .expect("the gap send has a literal payload");
            &literal[..literal.find('\'').expect("a closed literal")]
        })
        .collect();
    assert_eq!(payloads, vec![GAP_NOTICE_PAYLOAD]);
}

#[test]
fn the_protocol_items_hold_every_channel_and_stored_form() {
    let rendered: Vec<String> = protocol_items().iter().map(ContractItem::render).collect();
    // The channels, the gap notice of every channel, and the stored forms.
    assert_eq!(
        rendered.len(),
        NOTIFY_DECLARATIONS.len() + 1 + STORED_FORMS.lines().count()
    );
    assert!(rendered.contains(&"protocol notify task_done payload task_run_id".to_owned()));
    assert!(rendered.contains(&"protocol stored_form INPUT_ENVELOPE_VERSION 1".to_owned()));
}

// ---- the rules of a row rule function ----

fn row_rule(table: &str, rule: Option<(&str, &str)>, refusals: i64) -> RowRuleRow {
    RowRuleRow {
        table: table.to_owned(),
        name: rule.map(|(name, _)| name.to_owned()),
        text: rule.map(|(_, text)| text.to_owned()),
        refusals,
    }
}

#[test]
fn each_rule_of_a_row_rule_function_is_a_check_of_its_table() {
    let items = row_rule_items(vec![
        row_rule("t", Some(("t_kind_known", "kind IN (1, 2)")), 2),
        row_rule("t", Some(("t_state_known", "state  IN (1, 2)")), 2),
        row_rule("u", Some(("u_range", "n BETWEEN 1 AND 100")), 1),
    ])
    .expect("every refusal is read as a rule");
    let rendered: Vec<String> = items.iter().map(ContractItem::render).collect();
    assert_eq!(
        rendered,
        [
            "constraint t.t_kind_known CHECK (kind IN (1, 2))",
            "constraint t.t_state_known CHECK (state IN (1, 2))",
            "constraint u.u_range CHECK (n BETWEEN 1 AND 100)",
        ]
    );
    for item in &items {
        assert_eq!(ContractItem::parse(&item.render()).as_ref(), Some(item));
    }
}

#[test]
fn a_refusal_that_is_not_read_as_a_rule_fails_the_read() {
    let two_refusals_one_rule = row_rule_items(vec![
        row_rule("a", Some(("a_range", "n >= 1")), 1),
        row_rule("t", Some(("t_kind_known", "kind IN (1, 2)")), 2),
    ]);
    assert!(
        matches!(
            &two_refusals_one_rule,
            Err(ComputeSnapshotError::RowRulesUnread { table, refusals: 2, rules: 1 }) if table == "t"
        ),
        "{two_refusals_one_rule:?}"
    );
}

#[test]
fn a_row_rule_function_with_no_rule_fails_the_read() {
    for refusals in [0, 3] {
        let no_rule = row_rule_items(vec![row_rule("t", None, refusals)]);
        assert!(
            matches!(
                &no_rule,
                Err(ComputeSnapshotError::RowRulesUnread { table, rules: 0, .. }) if table == "t"
            ),
            "{no_rule:?}"
        );
    }
}

// ---- the committed files ----

#[test]
fn the_committed_snapshot_is_readable() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../core/contract");
    let snapshot_text =
        std::fs::read_to_string(directory.join("contract.snapshot")).expect("contract.snapshot");
    Snapshot::parse(&snapshot_text).expect("a canonical snapshot");
}

#[test]
fn the_committed_snapshot_holds_this_builds_protocol_items() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../core/contract");
    let text = std::fs::read_to_string(directory.join("contract.snapshot")).expect("snapshot");
    let committed = Snapshot::parse(&text).expect("a canonical snapshot");
    for item in protocol_items() {
        assert!(committed.items().contains(&item), "{}", item.render());
    }
}
