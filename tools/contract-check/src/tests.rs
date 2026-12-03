//! Tests of the contract rules on fixture snapshots, and of the guards that
//! need no database.

use super::*;

const BASE_TEXT: &str = "\
attribute horsies_outcome.1 status text
column horsies_tasks.id text NOT NULL NO DEFAULT
column horsies_tasks.note text NULL NO DEFAULT
constraint horsies_tasks.horsies_tasks_pkey PRIMARY KEY (id)
function horsies_claim(p_queue text) -> SETOF horsies_tasks
protocol input_envelope version 1
";

fn line(value: u16) -> ReleaseLine {
    ReleaseLine::parse(&value.to_string()).expect("a valid line")
}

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

fn input(computed: Snapshot, line: ReleaseLine, base_line: u16) -> ContractCheckInput {
    ContractCheckInput {
        committed: computed.clone(),
        computed,
        line,
        base: MergeBase::Committed {
            snapshot: snapshot(BASE_TEXT),
            line: self::line(base_line),
        },
        scope: CheckScope::Branch,
    }
}

/// Whether a change is the one that a case expects.
type ChangeMatcher = fn(&ContractChange) -> bool;

fn violations(result: Result<(), ContractViolations>) -> Vec<ContractViolation> {
    result.expect_err("the check fails").violations().to_vec()
}

// ---- release line and version ----

#[test]
fn a_release_line_is_one_integer_of_one_to_65535() {
    assert_eq!(ReleaseLine::parse("1\n").expect("1").get(), 1);
    assert_eq!(ReleaseLine::parse("65535").expect("max").get(), 65_535);
    for refused in [
        "", "\n", "0", "65536", "-1", "+1", " 1", "1 ", "1\n\n", "1.0", "one",
    ] {
        assert!(ReleaseLine::parse(refused).is_err(), "{refused:?}");
    }
    assert_eq!(line(65_535).successor(), None);
    assert_eq!(line(1).successor(), Some(line(2)));
}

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
        "function horsies_f(a integer, b text) -> TABLE(x integer, y text)",
        "function horsies_g() -> void",
        "column t.a timestamp with time zone NOT NULL DEFAULT",
        "constraint t.c CHECK ((a > 0))",
        "constraint t.u UNIQUE (a, b)",
        "constraint t.p PRIMARY KEY (a)",
        "constraint t.f FOREIGN KEY (a) REFERENCES u(id)",
        "migration 1010 EXCLUSIVE",
        "protocol notify x payload task_id",
        "unique_index t.t_a_key CREATE UNIQUE INDEX t_a_key ON public.t USING btree (a)",
        "trigger t.t_notify CREATE TRIGGER t_notify AFTER INSERT ON public.t FOR EACH ROW EXECUTE FUNCTION f()",
        "attribute horsies_outcome.2 code integer",
        "function horsies_p(a integer DEFAULT 1) -> PROCEDURE",
    ] {
        let item = ContractItem::parse(text).expect(text);
        assert_eq!(item.render(), text);
    }
}

// ---- rule 1 ----

#[test]
fn rule_1_a_stale_snapshot_fails_with_the_difference() {
    let mut check = input(snapshot(BASE_TEXT), line(1), 1);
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
        check_contract(&input(snapshot(BASE_TEXT), line(1), 1)),
        Ok(())
    );
}

// ---- rules 2 and 3 ----

#[test]
fn each_change_of_the_contract_is_found() {
    let base = snapshot(BASE_TEXT);
    let table_constraint =
        "constraint horsies_tasks.horsies_tasks_note_check CHECK ((note <> ''::text))";
    let required_column = "column horsies_tasks.owner text NOT NULL NO DEFAULT";
    let cases: [(Snapshot, ChangeMatcher); 10] = [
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
        (base_with(&["migration 1010 EXCLUSIVE"]), |change| {
            matches!(
                change,
                ContractChange::ExclusiveMigrationAdded { version: 1010 }
            )
        }),
        (
            base_with(&["protocol notify x payload task_id"]),
            |change| matches!(change, ContractChange::ProtocolItemAdded(_)),
        ),
        (
            base_with(&["constraint horsies_tasks.horsies_tasks_second_pkey PRIMARY KEY (note)"]),
            |change| matches!(change, ContractChange::ConstraintAddedToExistingTable(_)),
        ),
        (
            base_with(&[
                "unique_index horsies_tasks.horsies_tasks_note_idx CREATE UNIQUE INDEX horsies_tasks_note_idx ON public.horsies_tasks USING btree (note)",
            ]),
            |change| matches!(change, ContractChange::UniqueIndexAddedToExistingTable(_)),
        ),
        (
            base_with(&[
                "trigger horsies_tasks.horsies_tasks_notify CREATE TRIGGER horsies_tasks_notify AFTER INSERT ON public.horsies_tasks FOR EACH ROW EXECUTE FUNCTION f()",
            ]),
            |change| matches!(change, ContractChange::TriggerAdded(_)),
        ),
        (
            base_with(&["attribute horsies_outcome.2 code integer"]),
            |change| matches!(change, ContractChange::AttributeAddedToExistingType(_)),
        ),
        (
            base_with(&["constraint horsies_tasks.horsies_tasks_id_key UNIQUE (id)"]),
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
        "function horsies_new(p integer) -> integer",
        "column horsies_tasks.extra text NULL NO DEFAULT",
        "column horsies_tasks.counter integer NOT NULL DEFAULT",
        "column horsies_new_table.id text NOT NULL NO DEFAULT",
        "constraint horsies_new_table.horsies_new_table_pkey PRIMARY KEY (id)",
        "constraint horsies_new_table.horsies_new_table_id_check CHECK ((id <> ''::text))",
        "unique_index horsies_new_table.horsies_new_table_id_idx CREATE UNIQUE INDEX horsies_new_table_id_idx ON public.horsies_new_table USING btree (id)",
        "attribute horsies_new_outcome.1 status text",
    ]);
    assert_eq!(contract_changes(&base, &computed), Vec::new());
}

/// The `Online` migration of the fault harness build variant of the same
/// line (`FAULT_HARNESS_ONLINE_SQL` in `core/src/broker/migrations.rs`)
/// adds one nullable column with no default to `horsies_tasks`: no contract
/// change against the committed snapshot, so a release with it keeps the
/// line. A CHECK added to the table, the form the variant had before, is a
/// contract change.
#[test]
fn the_online_migration_of_the_same_line_fault_harness_variant_changes_no_contract() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let migrations = std::fs::read_to_string(root.join("core/src/broker/migrations.rs"))
        .expect("core/src/broker/migrations.rs");
    assert!(
        migrations.contains(
            "\"ALTER TABLE horsies_tasks ADD COLUMN horsies_fault_harness_note text;\\n\""
        ),
        "FAULT_HARNESS_ONLINE_SQL is not the column of this test"
    );
    let text = std::fs::read_to_string(root.join("core/contract/contract.snapshot"))
        .expect("core/contract/contract.snapshot");
    let base = Snapshot::parse(&text).expect("a canonical snapshot");
    assert!(base.table_names().contains("horsies_tasks"));
    let with_item = |line: &str| {
        let mut items = base.items().to_vec();
        items.push(ContractItem::parse(line).expect("a contract item line"));
        Snapshot::new(items).expect("a valid snapshot")
    };
    let column = with_item("column horsies_tasks.horsies_fault_harness_note text NULL NO DEFAULT");
    assert_eq!(contract_changes(&base, &column), Vec::new());
    let check = with_item(
        "constraint horsies_tasks.horsies_fault_harness_online CHECK ((id IS NOT NULL)) NOT VALID",
    );
    assert!(matches!(
        contract_changes(&base, &check).as_slice(),
        [ContractChange::ConstraintAddedToExistingTable(_)]
    ));
}

#[test]
fn rule_2_a_contract_change_needs_the_next_line() {
    let computed = base_with(&["protocol notify x payload task_id"]);
    assert_eq!(check_contract(&input(computed.clone(), line(2), 1)), Ok(()));
    for wrong in [1, 3] {
        let failed = violations(check_contract(&input(computed.clone(), line(wrong), 1)));
        assert!(matches!(
            failed.as_slice(),
            [ContractViolation::ContractChangedWithoutNextLine { .. }]
        ));
    }
}

#[test]
fn rule_2_at_the_last_line_has_no_next_line() {
    let computed = base_with(&["protocol notify x payload task_id"]);
    let failed = violations(check_contract(&input(computed, line(65_535), 65_535)));
    assert!(matches!(
        failed.as_slice(),
        [ContractViolation::ReleaseLineExhausted { .. }]
    ));
}

#[test]
fn rule_3_no_contract_change_keeps_the_line() {
    assert_eq!(
        check_contract(&input(snapshot(BASE_TEXT), line(4), 4)),
        Ok(())
    );
    let failed = violations(check_contract(&input(snapshot(BASE_TEXT), line(5), 4)));
    assert!(matches!(
        failed.as_slice(),
        [ContractViolation::LineChangedWithoutContractChange { .. }]
    ));
}

#[test]
fn a_base_without_contract_files_requires_the_first_line() {
    let mut check = input(snapshot(BASE_TEXT), FIRST_RELEASE_LINE, 1);
    check.base = MergeBase::NotCommittedYet;
    assert_eq!(check_contract(&check), Ok(()));
    check.line = line(2);
    let failed = violations(check_contract(&check));
    assert!(matches!(
        failed.as_slice(),
        [ContractViolation::FirstLineExpected { .. }]
    ));
}

// ---- rule 4 ----

fn release(version: &str, previous: PreviousReleaseLine) -> CheckScope {
    CheckScope::Release(ReleaseUnderCheck {
        version: ReleaseVersion::parse(version).expect("a version"),
        previous,
    })
}

#[test]
fn rule_4_a_patch_release_keeps_the_line_of_the_previous_tag() {
    let mut check = input(snapshot(BASE_TEXT), line(3), 3);
    check.scope = release("0.9.1", PreviousReleaseLine::Recorded(line(3)));
    assert_eq!(check_contract(&check), Ok(()));
    check.scope = release("0.9.1", PreviousReleaseLine::Recorded(line(2)));
    let failed = violations(check_contract(&check));
    assert!(matches!(
        failed.as_slice(),
        [ContractViolation::PatchReleaseChangedLine { .. }]
    ));
}

#[test]
fn rule_4_a_minor_release_may_change_the_line() {
    let mut check = input(snapshot(BASE_TEXT), line(3), 3);
    check.scope = release("0.10.0", PreviousReleaseLine::Recorded(line(2)));
    assert_eq!(check_contract(&check), Ok(()));
}

#[test]
fn rule_4_a_patch_after_a_release_before_the_check_passes() {
    let mut check = input(snapshot(BASE_TEXT), line(1), 1);
    check.scope = release("0.8.3", PreviousReleaseLine::BeforeContractCheck);
    assert_eq!(check_contract(&check), Ok(()));
}

#[test]
fn every_failed_rule_is_reported() {
    let mut check = input(snapshot(BASE_TEXT), line(9), 1);
    check.committed = base_without("protocol");
    check.scope = release("0.9.1", PreviousReleaseLine::Recorded(line(1)));
    assert_eq!(violations(check_contract(&check)).len(), 3);
}

// ---- the cross-build protocol ----

/// The calls that name a notification channel: `pg_notify` sends the notice
/// at the commit of its transaction, and `horsies_owe_notice` (migration
/// 1034) owes it to the drain, which sends it after the commit.
const NOTICE_CALLS: [&str; 2] = ["pg_notify(", "horsies_owe_notice("];

/// The `pg_notify` call of the drain `horsies_send_owed_notices` (migration
/// 1034) that sends the gap notice of each overflowed channel.
const DRAIN_GAP_SEND: &str = "pg_notify(v_gap.channel,";

/// The `pg_notify` calls of the drain `horsies_send_owed_notices` (migration
/// 1034). They send again the channels of the owed rows and of the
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
/// prefix. A definition of `horsies_owe_notice` (`FUNCTION
/// horsies_owe_notice(`) and the two sends of the drain ([`DRAIN_SENDS`])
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
            true => NotifyChannel::QueuePrefix(Box::leak(name.to_owned().into_boxed_str())),
            false => NotifyChannel::Exact(Box::leak(name.to_owned().into_boxed_str())),
        };
        channels.push(channel);
        rest = after;
    }
    channels
}

#[test]
fn every_pg_notify_channel_of_the_chain_is_listed() {
    let texts = horsies_core::migration_sql_file_texts();
    for send in DRAIN_SENDS {
        assert_eq!(
            texts
                .iter()
                .map(|(_, _, text)| text.matches(send).count())
                .sum::<usize>(),
            1,
            "the chain has one drain send {send}"
        );
    }
    let mut found: Vec<NotifyChannel> = texts
        .iter()
        .flat_map(|(_, _, text)| notify_channels(text))
        .collect();
    found.sort_by_key(|channel| format!("{channel:?}"));
    found.dedup();
    let mut listed: Vec<NotifyChannel> = NOTIFY_DECLARATIONS
        .iter()
        .map(|declaration| declaration.channel)
        .collect();
    listed.sort_by_key(|channel| format!("{channel:?}"));
    assert_eq!(found, listed);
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
            NotifyChannel::QueuePrefix("q_")
        ]
    );
}

#[test]
fn the_scanner_reads_an_owed_notice_and_skips_the_definition_and_the_drain() {
    let sql = "CREATE FUNCTION horsies_owe_notice(p_channel text, p_payload text)\n\
               PERFORM pg_notify(v_notice.channel, v_notice.payload);\n\
               PERFORM pg_notify(v_gap.channel, '');\n\
               PERFORM horsies_owe_notice(\n  'b_channel',\n  x::text);\n\
               PERFORM horsies_owe_notice('r_' || name, 'w');\n";
    assert_eq!(
        notify_channels(sql),
        vec![
            NotifyChannel::Exact("b_channel"),
            NotifyChannel::QueuePrefix("r_")
        ]
    );
}

/// The gap notice item names the empty payload. The listener of the core
/// reads that payload as a gap (`GAP_NOTICE_PAYLOAD`), and the one gap send
/// of the drain ([`DRAIN_GAP_SEND`]) sends it as its payload literal.
#[test]
fn the_gap_notice_item_is_the_gap_payload_of_the_listener_and_of_the_drain() {
    assert!(horsies_core::db::GAP_NOTICE_PAYLOAD.is_empty());
    assert!(
        GAP_NOTICE_PROTOCOL.contains(" payload empty: "),
        "{GAP_NOTICE_PROTOCOL}"
    );
    let rendered: Vec<String> = protocol_items().iter().map(ContractItem::render).collect();
    assert!(rendered.contains(&format!("protocol {GAP_NOTICE_PROTOCOL}")));
    let payloads: Vec<&str> = horsies_core::migration_sql_file_texts()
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
    assert_eq!(payloads, vec![horsies_core::db::GAP_NOTICE_PAYLOAD]);
}

#[test]
fn the_protocol_items_hold_every_channel_and_envelope() {
    let rendered: Vec<String> = protocol_items().iter().map(ContractItem::render).collect();
    // The channels, the gap notice of every channel, and the five envelopes.
    assert_eq!(rendered.len(), NOTIFY_DECLARATIONS.len() + 1 + 5);
    assert!(rendered.contains(
        &"protocol notify task_queue_<queue_name> payload one of capacity,class,new".to_owned()
    ));
    assert!(rendered.contains(&"protocol stored_envelope attempts versions 1,2".to_owned()));
    assert!(rendered.contains(&"protocol stored_envelope input_envelope versions 1".to_owned()));
}

// ---- the committed files ----

#[test]
fn the_committed_contract_files_are_readable() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../core/contract");
    let line_text = std::fs::read_to_string(directory.join("release_line")).expect("release_line");
    ReleaseLine::parse(&line_text).expect("a valid release line");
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

/// The committed snapshot lists exactly the Exclusive migrations of this
/// build's chain, one `migration <version> EXCLUSIVE` line each.
#[test]
fn the_committed_snapshot_holds_exactly_this_builds_exclusive_migrations() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../core/contract");
    let text = std::fs::read_to_string(directory.join("contract.snapshot")).expect("snapshot");
    let committed = Snapshot::parse(&text).expect("a canonical snapshot");
    let mut listed: Vec<ContractItem> = committed
        .items()
        .iter()
        .filter(|item| matches!(item, ContractItem::ExclusiveMigration { .. }))
        .cloned()
        .collect();
    listed.sort_by_key(ContractItem::render);
    let mut expected = exclusive_migration_items();
    expected.sort_by_key(ContractItem::render);
    assert!(
        !expected.is_empty(),
        "the chain declares Exclusive migrations"
    );
    assert_eq!(listed, expected);
}
