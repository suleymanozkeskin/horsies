//! The contract check of the repository (not part of any published crate).
//!
//! The cluster contract: what two builds of one cluster exchange through the
//! database, as a committed snapshot.
//!
//! Committed files (`core/contract/`):
//! - `contract.snapshot`: the contract as sorted text, one item per line
//!   ([`Snapshot::render`]).
//! - `stored_forms.txt`: the version of each form that a build stores in the
//!   database and another build reads. It is a part of the snapshot.
//!
//! The snapshot holds the items of [`ContractItem`]: the `perennial_` functions
//! (with parameter defaults) and procedures of the schema, the columns, the
//! attributes of the composite types, the CHECK, UNIQUE, PRIMARY KEY and
//! FOREIGN KEY constraints, the unique indexes that no constraint owns, the
//! triggers and the cross-build protocol ([`protocol_items`]).
//! [`compute_snapshot`] runs the whole install chain of this build in an empty
//! database, the baseline and each later migration, and reads the catalog.
//!
//! [`check_contract`] applies the two rules of the CI job `contract-check`
//! (the binary `perennial-contract-snapshot`):
//!
//! 1. The committed snapshot is the snapshot of this build.
//! 2. A patch release has no contract change against the previous release: the
//!    builds of one minor version work together in one cluster. A minor release
//!    may change the contract, and is compared with nothing.
//!
//! A change of the contract is [`ContractChange`]. An added function, table,
//! view, nullable column or column with a default is not one: an older build
//! does not read it. Function bodies and comments are not compared, with one
//! exception: a table that holds its CHECKs as the rules of a row rule
//! function (`<table>_row_rules`, `core/store/baseline/0002_row_rules.sql`) gives
//! one CHECK item for each rule, with the text of the rule in the function that
//! refuses a row (`<table>_refuse_row`).

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use tokio_postgres::Client;

use perennial_core::db::{
    open_connection, parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionEnvironment,
    DEFAULT_SOCKET_SETTINGS,
};

/// The most columns, constraints and functions that a schema of the chain may
/// have. A catalog read that returns more fails closed.
pub const MAX_CATALOG_ROWS: usize = 100_000;

/// A release version `X.Y.Z` (an optional leading `v`), digits only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReleaseVersion {
    major: u32,
    minor: u32,
    patch: u32,
}

/// Whether a release is a minor release or a patch release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseKind {
    /// `patch` is 0: a release that may change the contract.
    Minor,
    /// `patch` is not 0: a release that never changes the contract.
    Patch,
}

/// Why a text is not a [`ReleaseVersion`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReleaseVersionError {
    #[error("release version {text:?} is not X.Y.Z with digits only; pre-release versions are not supported")]
    NotThreeNumbers { text: String },
}

impl ReleaseVersion {
    /// Parses `X.Y.Z` or `vX.Y.Z`. A pre-release suffix is refused. Pure.
    pub fn parse(text: &str) -> Result<Self, ReleaseVersionError> {
        let refused = || ReleaseVersionError::NotThreeNumbers {
            text: text.to_owned(),
        };
        let numbers = text.strip_prefix('v').unwrap_or(text);
        let parts: Vec<&str> = numbers.split('.').collect();
        let [major, minor, patch] = parts.as_slice() else {
            return Err(refused());
        };
        let number = |part: &str| -> Result<u32, ReleaseVersionError> {
            if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(refused());
            }
            part.parse().map_err(|_| refused())
        };
        Ok(Self {
            major: number(major)?,
            minor: number(minor)?,
            patch: number(patch)?,
        })
    }

    /// The kind of the release. Pure.
    pub fn kind(self) -> ReleaseKind {
        match self.patch {
            0 => ReleaseKind::Minor,
            _ => ReleaseKind::Patch,
        }
    }
}

impl fmt::Display for ReleaseVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// Whether a column admits NULL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Nullability {
    Nullable,
    NotNull,
}

/// Whether a column has a default expression.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DefaultState {
    HasDefault,
    NoDefault,
}

/// The kinds of constraint that the snapshot holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConstraintKind {
    Check,
    Unique,
    PrimaryKey,
    ForeignKey,
}

/// The leading words of `pg_get_constraintdef` for each kind.
const CONSTRAINT_PREFIXES: [(&str, ConstraintKind); 4] = [
    ("CHECK", ConstraintKind::Check),
    ("UNIQUE", ConstraintKind::Unique),
    ("PRIMARY KEY", ConstraintKind::PrimaryKey),
    ("FOREIGN KEY", ConstraintKind::ForeignKey),
];

/// A `perennial_` function of the schema.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FunctionItem {
    pub name: String,
    pub arguments: String,
    pub result: String,
}

/// A column of a table or view.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnItem {
    pub table: String,
    pub column: String,
    pub data_type: String,
    pub nullability: Nullability,
    pub default: DefaultState,
}

/// A CHECK, UNIQUE, PRIMARY KEY or FOREIGN KEY constraint.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ConstraintItem {
    pub table: String,
    pub name: String,
    pub kind: ConstraintKind,
    pub definition: String,
}

/// A unique index that no UNIQUE or PRIMARY KEY constraint owns, or a
/// trigger: an object of a table, by name, with its definition text.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TableObjectItem {
    pub table: String,
    pub name: String,
    pub definition: String,
}

/// One attribute of a composite type (a row type that a function returns).
/// `position` is the attribute number, so an attribute added in the middle
/// changes the lines of the ones after it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TypeAttributeItem {
    pub type_name: String,
    pub position: i16,
    pub name: String,
    pub data_type: String,
}

/// One fact of the cross-build protocol, as one line of text. The facts are
/// compared as text: a changed or added fact is a contract change.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ProtocolItem(String);

/// One line of the snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ContractItem {
    Function(FunctionItem),
    Column(ColumnItem),
    Constraint(ConstraintItem),
    UniqueIndex(TableObjectItem),
    Trigger(TableObjectItem),
    TypeAttribute(TypeAttributeItem),
    Protocol(ProtocolItem),
}

/// Why a snapshot text is refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot line {line_number} is not a contract item: {text:?}")]
    LineNotAnItem { line_number: usize, text: String },
    #[error("snapshot holds the item twice: {text:?}")]
    DuplicateItem { text: String },
    #[error("snapshot text is not the canonical text (sorted items, one per line, final newline): run the generator")]
    NotCanonical,
    #[error("snapshot has {count} items, more than the bound of {MAX_CATALOG_ROWS}")]
    TooManyItems { count: usize },
}

impl ContractItem {
    /// The line of the item. Pure.
    pub fn render(&self) -> String {
        match self {
            Self::Function(item) => format!(
                "function {}({}) -> {}",
                item.name, item.arguments, item.result
            ),
            Self::Column(item) => format!(
                "column {}.{} {} {} {}",
                item.table,
                item.column,
                item.data_type,
                match item.nullability {
                    Nullability::Nullable => "NULL",
                    Nullability::NotNull => "NOT NULL",
                },
                match item.default {
                    DefaultState::HasDefault => "DEFAULT",
                    DefaultState::NoDefault => "NO DEFAULT",
                },
            ),
            Self::Constraint(item) => {
                format!(
                    "constraint {}.{} {}",
                    item.table, item.name, item.definition
                )
            }
            Self::UniqueIndex(item) => format!(
                "unique_index {}.{} {}",
                item.table, item.name, item.definition
            ),
            Self::Trigger(item) => {
                format!("trigger {}.{} {}", item.table, item.name, item.definition)
            }
            Self::TypeAttribute(item) => format!(
                "attribute {}.{} {} {}",
                item.type_name, item.position, item.name, item.data_type
            ),
            Self::Protocol(item) => format!("protocol {}", item.0),
        }
    }

    /// Reads one line. The inverse of [`ContractItem::render`]. Pure.
    fn parse(line: &str) -> Option<Self> {
        let (word, rest) = line.split_once(' ')?;
        match word {
            "function" => Self::parse_function(rest),
            "column" => Self::parse_column(rest),
            "constraint" => Self::parse_constraint(rest),
            "unique_index" => Self::parse_table_object(rest).map(Self::UniqueIndex),
            "trigger" => Self::parse_table_object(rest).map(Self::Trigger),
            "attribute" => Self::parse_attribute(rest),
            "protocol" if !rest.is_empty() => Some(Self::Protocol(ProtocolItem(rest.to_owned()))),
            _ => None,
        }
    }

    fn parse_table_object(rest: &str) -> Option<TableObjectItem> {
        let (key, definition) = rest.split_once(' ')?;
        let (table, name) = key.split_once('.')?;
        if table.is_empty() || name.is_empty() || definition.is_empty() {
            return None;
        }
        Some(TableObjectItem {
            table: table.to_owned(),
            name: name.to_owned(),
            definition: definition.to_owned(),
        })
    }

    fn parse_attribute(rest: &str) -> Option<Self> {
        let (key, after_key) = rest.split_once(' ')?;
        let (type_name, position) = key.split_once('.')?;
        let (name, data_type) = after_key.split_once(' ')?;
        if type_name.is_empty() || name.is_empty() || data_type.is_empty() {
            return None;
        }
        Some(Self::TypeAttribute(TypeAttributeItem {
            type_name: type_name.to_owned(),
            position: position.parse().ok()?,
            name: name.to_owned(),
            data_type: data_type.to_owned(),
        }))
    }

    fn parse_function(rest: &str) -> Option<Self> {
        let (name, after_name) = rest.split_once('(')?;
        let closing = after_name.rfind(") -> ")?;
        let arguments = &after_name[..closing];
        let result = &after_name[closing + ") -> ".len()..];
        if name.is_empty() || result.is_empty() {
            return None;
        }
        Some(Self::Function(FunctionItem {
            name: name.to_owned(),
            arguments: arguments.to_owned(),
            result: result.to_owned(),
        }))
    }

    fn parse_column(rest: &str) -> Option<Self> {
        let (key, after_key) = rest.split_once(' ')?;
        let (table, column) = key.split_once('.')?;
        let (after_nullability, default) = match after_key.strip_suffix(" NO DEFAULT") {
            Some(before) => (before, DefaultState::NoDefault),
            None => (
                after_key.strip_suffix(" DEFAULT")?,
                DefaultState::HasDefault,
            ),
        };
        let (data_type, nullability) = match after_nullability.strip_suffix(" NOT NULL") {
            Some(before) => (before, Nullability::NotNull),
            None => (
                after_nullability.strip_suffix(" NULL")?,
                Nullability::Nullable,
            ),
        };
        if table.is_empty() || column.is_empty() || data_type.is_empty() {
            return None;
        }
        Some(Self::Column(ColumnItem {
            table: table.to_owned(),
            column: column.to_owned(),
            data_type: data_type.to_owned(),
            nullability,
            default,
        }))
    }

    fn parse_constraint(rest: &str) -> Option<Self> {
        let (key, definition) = rest.split_once(' ')?;
        let (table, name) = key.split_once('.')?;
        let kind = CONSTRAINT_PREFIXES
            .iter()
            .find(|(prefix, _)| definition.starts_with(prefix))
            .map(|(_, kind)| *kind)?;
        if table.is_empty() || name.is_empty() {
            return None;
        }
        Some(Self::Constraint(ConstraintItem {
            table: table.to_owned(),
            name: name.to_owned(),
            kind,
            definition: definition.to_owned(),
        }))
    }
}

/// The contract as a set of items in canonical order: sorted by the text of
/// the line, bytewise, so the order does not depend on a database collation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    items: Vec<ContractItem>,
}

impl Snapshot {
    /// Builds a snapshot from items in any order. Refuses a repeated item or
    /// more than [`MAX_CATALOG_ROWS`] items. Pure.
    pub fn new(items: Vec<ContractItem>) -> Result<Self, SnapshotError> {
        if items.len() > MAX_CATALOG_ROWS {
            return Err(SnapshotError::TooManyItems { count: items.len() });
        }
        let mut lines: Vec<(String, ContractItem)> = items
            .into_iter()
            .map(|item| (item.render(), item))
            .collect();
        lines.sort_by(|left, right| left.0.cmp(&right.0));
        if let Some(pair) = lines.windows(2).find(|pair| pair[0].0 == pair[1].0) {
            return Err(SnapshotError::DuplicateItem {
                text: pair[0].0.clone(),
            });
        }
        Ok(Self {
            items: lines.into_iter().map(|(_, item)| item).collect(),
        })
    }

    /// Reads the canonical text of a snapshot file. Any other text is
    /// refused, so a hand edit that breaks the order is found. Pure.
    pub fn parse(text: &str) -> Result<Self, SnapshotError> {
        let mut items = Vec::new();
        for (index, line) in text.lines().enumerate() {
            let item = ContractItem::parse(line).ok_or_else(|| SnapshotError::LineNotAnItem {
                line_number: index + 1,
                text: line.to_owned(),
            })?;
            items.push(item);
            if items.len() > MAX_CATALOG_ROWS {
                return Err(SnapshotError::TooManyItems { count: items.len() });
            }
        }
        let snapshot = Self::new(items)?;
        match snapshot.render() == text {
            true => Ok(snapshot),
            false => Err(SnapshotError::NotCanonical),
        }
    }

    /// The text of the snapshot file: one line per item, each ended by a
    /// newline. Pure.
    pub fn render(&self) -> String {
        self.items
            .iter()
            .map(|item| item.render() + "\n")
            .collect::<String>()
    }

    /// The items, in canonical order.
    pub fn items(&self) -> &[ContractItem] {
        &self.items
    }

    /// The items of `self` that `other` lacks, in canonical order. Pure.
    fn items_missing_from(&self, other: &Self) -> Vec<ContractItem> {
        let held: HashSet<&ContractItem> = other.items.iter().collect();
        self.items
            .iter()
            .filter(|item| !held.contains(item))
            .cloned()
            .collect()
    }

    /// The names of the tables and views that hold a column. Pure.
    fn table_names(&self) -> HashSet<&str> {
        self.items
            .iter()
            .filter_map(|item| match item {
                ContractItem::Column(column) => Some(column.table.as_str()),
                ContractItem::Function(_)
                | ContractItem::Constraint(_)
                | ContractItem::UniqueIndex(_)
                | ContractItem::Trigger(_)
                | ContractItem::TypeAttribute(_)
                | ContractItem::Protocol(_) => None,
            })
            .collect()
    }

    /// The names of the composite types that hold an attribute. Pure.
    fn composite_type_names(&self) -> HashSet<&str> {
        self.items
            .iter()
            .filter_map(|item| match item {
                ContractItem::TypeAttribute(attribute) => Some(attribute.type_name.as_str()),
                ContractItem::Function(_)
                | ContractItem::Column(_)
                | ContractItem::Constraint(_)
                | ContractItem::UniqueIndex(_)
                | ContractItem::Trigger(_)
                | ContractItem::Protocol(_) => None,
            })
            .collect()
    }
}

/// One change of the contract between the snapshot of the previous release and
/// the computed snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContractChange {
    /// An item of the base is absent: removed, or changed (its changed form
    /// is also an added item).
    ItemRemoved(ContractItem),
    /// A CHECK, UNIQUE, PRIMARY KEY or FOREIGN KEY constraint on a table that
    /// existed.
    ConstraintAddedToExistingTable(ConstraintItem),
    /// A unique index on a table that existed.
    UniqueIndexAddedToExistingTable(TableObjectItem),
    /// A trigger: an older build's write may now fail in it or observe what
    /// it does, so no added trigger is known to be harmless.
    TriggerAdded(TableObjectItem),
    /// An attribute added to a composite type that existed.
    AttributeAddedToExistingType(TypeAttributeItem),
    /// A NOT NULL column with no default on a table that existed.
    RequiredColumnAddedToExistingTable(ColumnItem),
    ProtocolItemAdded(ProtocolItem),
}

impl fmt::Display for ContractChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ItemRemoved(item) => write!(formatter, "removed or changed: {}", item.render()),
            Self::ConstraintAddedToExistingTable(item) => write!(
                formatter,
                "constraint added to an existing table: {}",
                ContractItem::Constraint(item.clone()).render()
            ),
            Self::UniqueIndexAddedToExistingTable(item) => write!(
                formatter,
                "unique index added to an existing table: {}",
                ContractItem::UniqueIndex(item.clone()).render()
            ),
            Self::TriggerAdded(item) => write!(
                formatter,
                "trigger added: {}",
                ContractItem::Trigger(item.clone()).render()
            ),
            Self::AttributeAddedToExistingType(item) => write!(
                formatter,
                "attribute added to an existing composite type: {}",
                ContractItem::TypeAttribute(item.clone()).render()
            ),
            Self::RequiredColumnAddedToExistingTable(item) => write!(
                formatter,
                "NOT NULL column with no default added to an existing table: {}",
                ContractItem::Column(item.clone()).render()
            ),
            Self::ProtocolItemAdded(item) => {
                write!(formatter, "protocol item added: {}", item.0)
            }
        }
    }
}

/// The contract changes from `base` to `computed`. Empty when the contract
/// did not change. Pure.
pub fn contract_changes(base: &Snapshot, computed: &Snapshot) -> Vec<ContractChange> {
    let existing_tables = base.table_names();
    let existing_types = base.composite_type_names();
    let removed = base
        .items_missing_from(computed)
        .into_iter()
        .map(ContractChange::ItemRemoved);
    let added = computed
        .items_missing_from(base)
        .into_iter()
        .filter_map(|item| match item {
            ContractItem::Constraint(constraint)
                if existing_tables.contains(constraint.table.as_str()) =>
            {
                Some(ContractChange::ConstraintAddedToExistingTable(constraint))
            }
            ContractItem::UniqueIndex(index) if existing_tables.contains(index.table.as_str()) => {
                Some(ContractChange::UniqueIndexAddedToExistingTable(index))
            }
            ContractItem::TypeAttribute(attribute)
                if existing_types.contains(attribute.type_name.as_str()) =>
            {
                Some(ContractChange::AttributeAddedToExistingType(attribute))
            }
            ContractItem::Trigger(trigger) => Some(ContractChange::TriggerAdded(trigger)),
            // A new table, index or type: an older build does not
            // read it. A removed or changed one is found above.
            ContractItem::Constraint(_)
            | ContractItem::UniqueIndex(_)
            | ContractItem::TypeAttribute(_) => None,
            ContractItem::Column(column) => match (column.nullability, column.default) {
                (Nullability::NotNull, DefaultState::NoDefault)
                    if existing_tables.contains(column.table.as_str()) =>
                {
                    Some(ContractChange::RequiredColumnAddedToExistingTable(column))
                }
                (Nullability::NotNull, DefaultState::NoDefault)
                | (Nullability::NotNull, DefaultState::HasDefault)
                | (Nullability::Nullable, DefaultState::NoDefault)
                | (Nullability::Nullable, DefaultState::HasDefault) => None,
            },
            ContractItem::Protocol(protocol) => Some(ContractChange::ProtocolItemAdded(protocol)),
            ContractItem::Function(_) => None,
        });
    removed.chain(added).collect()
}

/// Where the check runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckScope {
    /// A pull request, or a push to a branch: rule 1 only.
    Branch,
    /// A minor release: rule 1 only, because it may change the contract.
    MinorRelease,
    /// A patch release: rule 2 compares it with `previous`, the snapshot at the
    /// previous release tag.
    PatchRelease {
        version: ReleaseVersion,
        previous: Snapshot,
    },
}

/// The inputs of [`check_contract`].
#[derive(Clone, Debug)]
pub struct ContractCheckInput {
    /// The snapshot of the schema that this build installs.
    pub computed: Snapshot,
    /// The committed `contract.snapshot`.
    pub committed: Snapshot,
    pub scope: CheckScope,
}

/// One rule that a check failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContractViolation {
    /// Rule 1.
    SnapshotStale {
        only_in_computed: Vec<ContractItem>,
        only_in_committed: Vec<ContractItem>,
    },
    /// Rule 2.
    PatchReleaseChangedContract {
        version: ReleaseVersion,
        changes: Vec<ContractChange>,
    },
}

/// The rules that a check failed: never empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContractViolations(Vec<ContractViolation>);

impl ContractViolations {
    /// The failed rules.
    pub fn violations(&self) -> &[ContractViolation] {
        &self.0
    }
}

fn write_items(
    formatter: &mut fmt::Formatter<'_>,
    heading: &str,
    items: &[ContractItem],
) -> fmt::Result {
    for item in items {
        writeln!(formatter, "  {heading}: {}", item.render())?;
    }
    Ok(())
}

impl fmt::Display for ContractViolation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SnapshotStale {
                only_in_computed,
                only_in_committed,
            } => {
                writeln!(
                    formatter,
                    "rule 1: contract.snapshot is stale: run the generator"
                )?;
                write_items(formatter, "only in the computed snapshot", only_in_computed)?;
                write_items(
                    formatter,
                    "only in the committed snapshot",
                    only_in_committed,
                )
            }
            Self::PatchReleaseChangedContract { version, changes } => {
                writeln!(
                    formatter,
                    "rule 2: release {version} is a patch release, so the contract must stay the one of the previous release; move the change to a minor release"
                )?;
                for change in changes {
                    writeln!(formatter, "  {change}")?;
                }
                Ok(())
            }
        }
    }
}

impl fmt::Display for ContractViolations {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .iter()
            .try_for_each(|violation| write!(formatter, "{violation}"))
    }
}

impl std::error::Error for ContractViolations {}

/// Rule 1 on the computed and the committed snapshot. Pure.
fn rule_snapshot_fresh(input: &ContractCheckInput) -> Option<ContractViolation> {
    match input.computed == input.committed {
        true => None,
        false => Some(ContractViolation::SnapshotStale {
            only_in_computed: input.computed.items_missing_from(&input.committed),
            only_in_committed: input.committed.items_missing_from(&input.computed),
        }),
    }
}

/// Rule 2. The change is read from the computed snapshot. Pure.
fn rule_patch_keeps_contract(input: &ContractCheckInput) -> Option<ContractViolation> {
    match &input.scope {
        CheckScope::Branch | CheckScope::MinorRelease => None,
        CheckScope::PatchRelease { version, previous } => {
            let changes = contract_changes(previous, &input.computed);
            match changes.is_empty() {
                true => None,
                false => Some(ContractViolation::PatchReleaseChangedContract {
                    version: *version,
                    changes,
                }),
            }
        }
    }
}

/// Applies rules 1 and 2 and returns every rule that fails. The result is
/// the same for the same inputs; it reads no file and no database. Pure.
pub fn check_contract(input: &ContractCheckInput) -> Result<(), ContractViolations> {
    let violations: Vec<ContractViolation> =
        [rule_snapshot_fresh(input), rule_patch_keeps_contract(input)]
            .into_iter()
            .flatten()
            .collect();
    match violations.is_empty() {
        true => Ok(()),
        false => Err(ContractViolations(violations)),
    }
}

// ---------------------------------------------------------------------------
// The cross-build protocol
// ---------------------------------------------------------------------------

/// The name of a notice channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotifyChannel {
    /// The channel is this name.
    Exact(&'static str),
    /// The channel is this prefix followed by the number of a claim route.
    RoutePrefix(&'static str),
    /// The channel is this prefix followed by the number of a queue.
    QueuePrefix(&'static str),
    /// The channel is this prefix followed by the number of a worker.
    WorkerPrefix(&'static str),
}

/// One notice channel of the database of Perennial, and its payload in words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotifyDeclaration {
    pub channel: NotifyChannel,
    pub payload: &'static str,
}

/// Every channel on which one build notifies another one: the notices of the
/// schema functions and of the core. A test compares the list with the functions
/// and with the channel names of the core. Each channel also carries the gap
/// notice ([`GAP_NOTICE_PROTOCOL`]).
pub const NOTIFY_DECLARATIONS: [NotifyDeclaration; 14] = [
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_app_outbox"),
        payload: "app_database_name",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_feed_sequenced"),
        payload: "last_feed_position",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_permits_cluster"),
        payload: "permit",
    },
    NotifyDeclaration {
        channel: NotifyChannel::QueuePrefix("perennial_permits_queue_"),
        payload: "permit",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_queue_pause"),
        payload: "queue_id:paused or queue_id:resumed",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_relay"),
        payload: "command",
    },
    NotifyDeclaration {
        channel: NotifyChannel::RoutePrefix("perennial_route_"),
        payload: "held:workflow_run_id, or a doorbell: send, start, queue_resumed, route_id, task_run_id, workflow_run_id",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_task_cancel"),
        payload: "task_run_id claim_generation stop_cause",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("perennial_waiting_runs"),
        payload: "arrival or change",
    },
    NotifyDeclaration {
        channel: NotifyChannel::WorkerPrefix("perennial_worker_"),
        payload: "declared_dead",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("run_change"),
        payload: "workflow_run_id",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("run_done"),
        payload: "workflow_run_id",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("run_reply"),
        payload: "workflow_run_id",
    },
    NotifyDeclaration {
        channel: NotifyChannel::Exact("task_done"),
        payload: "task_run_id",
    },
];

fn notify_item(declaration: &NotifyDeclaration) -> ProtocolItem {
    let channel = match declaration.channel {
        NotifyChannel::Exact(name) => name.to_owned(),
        NotifyChannel::RoutePrefix(prefix) => format!("{prefix}<route_id>"),
        NotifyChannel::QueuePrefix(prefix) => format!("{prefix}<queue_id>"),
        NotifyChannel::WorkerPrefix(prefix) => format!("{prefix}<worker_id>"),
    };
    ProtocolItem(format!("notify {channel} payload {}", declaration.payload))
}

/// The protocol text of the gap notice. Each channel of
/// [`NOTIFY_DECLARATIONS`] also carries the empty payload: the drain of the
/// owed notices (`perennial_send_owed_notices`) sends it once
/// on each channel whose owed notices overflowed the outbox, and every
/// reader of the channel reads it as a gap of the channel, whatever payload
/// the channel declares. A core test ties the text to the gap payload of the
/// listener and to the gap send of the drain.
pub const GAP_NOTICE_PROTOCOL: &str =
    "notify <every channel> payload empty: the gap notice of the channel";

/// The stored forms, committed in `core/contract/stored_forms.txt`: one line
/// `<name of the version constant> <version>` each. A test compares the file with
/// the constants of the core.
const STORED_FORMS: &str = include_str!("../../../core/contract/stored_forms.txt");

/// The protocol items of this build: the notice channels with their payloads
/// ([`NOTIFY_DECLARATIONS`]), the gap notice of every channel
/// ([`GAP_NOTICE_PROTOCOL`]) and the stored forms
/// ([`STORED_FORMS`]). Pure.
pub fn protocol_items() -> Vec<ContractItem> {
    let notifications = NOTIFY_DECLARATIONS.iter().map(notify_item);
    let gap_notice = std::iter::once(ProtocolItem(GAP_NOTICE_PROTOCOL.to_owned()));
    let stored_forms = STORED_FORMS
        .lines()
        .map(|text| ProtocolItem(format!("stored_form {text}")));
    notifications
        .chain(gap_notice)
        .chain(stored_forms)
        .map(ContractItem::Protocol)
        .collect()
}

// ---------------------------------------------------------------------------
// The catalog
// ---------------------------------------------------------------------------

/// Why the snapshot of this build cannot be computed. Each cause names the
/// step. The database that the step used is left as it is: a failed run may
/// leave an installed schema in it.
#[derive(Debug, thiserror::Error)]
pub enum ComputeSnapshotError {
    #[error("database URL refused: {cause}")]
    UrlRefused { cause: String },
    #[error("connecting to the database failed: {cause}")]
    Connect { cause: String },
    #[error("the database is not empty: its schema holds {objects} tables, views, sequences or functions; the chain must apply to an empty database")]
    DatabaseNotEmpty { objects: i64 },
    #[error("installing the schema failed at the text {text:?}: {cause}")]
    Migrate { text: &'static str, cause: String },
    #[error("reading the catalog failed ({subject}): {cause}")]
    Catalog {
        subject: &'static str,
        cause: tokio_postgres::Error,
    },
    #[error("the catalog read of {subject} returned more than {MAX_CATALOG_ROWS} rows")]
    CatalogTooLarge { subject: &'static str },
    #[error("the row rule function of the table {table} has {refusals} refusals and {rules} of them were read as rules: its text is not in the form that tools/row-rules/generate.py writes")]
    RowRulesUnread {
        table: String,
        refusals: i64,
        rules: i64,
    },
    #[error("the snapshot is invalid: {cause}")]
    Snapshot { cause: SnapshotError },
}

/// Objects of the current schema (tables, views, sequences, functions).
const SCHEMA_OBJECT_COUNT_SQL: &str = "SELECT (
        SELECT count(*) FROM pg_class AS c
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'S')
    ) + (
        SELECT count(*) FROM pg_proc AS p
        JOIN pg_namespace AS n ON n.oid = p.pronamespace
        WHERE n.nspname = current_schema()
    )";

/// The `perennial_` functions and procedures of the current schema, with the
/// parameter defaults (`pg_get_function_arguments`). A procedure has no
/// result type: it is recorded as `PROCEDURE`.
const FUNCTIONS_SQL: &str = "SELECT p.proname::text,
        pg_get_function_arguments(p.oid),
        coalesce(pg_get_function_result(p.oid), 'PROCEDURE')
    FROM pg_proc AS p
    JOIN pg_namespace AS n ON n.oid = p.pronamespace
    WHERE n.nspname = current_schema()
      AND starts_with(p.proname::text, 'perennial_')
      AND p.prokind IN ('f', 'p')
    LIMIT $1";

/// The columns of the tables and views of the current schema. A partition
/// has no row: its name is generated, and its columns are its parent's.
const COLUMNS_SQL: &str = "SELECT c.relname::text,
        a.attname::text,
        format_type(a.atttypid, a.atttypmod),
        a.attnotnull,
        a.atthasdef
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    JOIN pg_attribute AS a ON a.attrelid = c.oid
    WHERE n.nspname = current_schema()
      AND c.relkind IN ('r', 'p', 'v', 'm')
      AND NOT c.relispartition
      AND a.attnum > 0
      AND NOT a.attisdropped
    LIMIT $1";

/// The attributes of the composite types of the current schema, in order.
const TYPE_ATTRIBUTES_SQL: &str = "SELECT c.relname::text,
        a.attnum,
        a.attname::text,
        format_type(a.atttypid, a.atttypmod)
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    JOIN pg_attribute AS a ON a.attrelid = c.oid
    WHERE n.nspname = current_schema()
      AND c.relkind = 'c'
      AND a.attnum > 0
      AND NOT a.attisdropped
    LIMIT $1";

/// The unique indexes that no UNIQUE or PRIMARY KEY constraint owns, on the
/// tables of the current schema, except those of a partition.
const UNIQUE_INDEXES_SQL: &str = "SELECT t.relname::text,
        i.relname::text,
        pg_get_indexdef(x.indexrelid)
    FROM pg_index AS x
    JOIN pg_class AS i ON i.oid = x.indexrelid
    JOIN pg_class AS t ON t.oid = x.indrelid
    JOIN pg_namespace AS n ON n.oid = t.relnamespace
    WHERE n.nspname = current_schema()
      AND x.indisunique
      AND NOT i.relispartition
      AND NOT t.relispartition
      AND NOT EXISTS (
          SELECT 1 FROM pg_constraint AS k
          WHERE k.conindid = x.indexrelid
            AND k.conrelid = x.indrelid
            AND k.contype IN ('u', 'p')
      )
    LIMIT $1";

/// The triggers that the user created, on the tables of the current schema,
/// except those that a partition holds as a copy of its parent's.
const TRIGGERS_SQL: &str = "SELECT c.relname::text,
        g.tgname::text,
        pg_get_triggerdef(g.oid)
    FROM pg_trigger AS g
    JOIN pg_class AS c ON c.oid = g.tgrelid
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema()
      AND NOT g.tgisinternal
      AND NOT c.relispartition
    LIMIT $1";

/// The CHECK, UNIQUE, PRIMARY KEY and FOREIGN KEY constraints of the tables
/// of the current schema, except those of a partition.
const CONSTRAINTS_SQL: &str = "SELECT c.relname::text,
        k.conname::text,
        pg_get_constraintdef(k.oid)
    FROM pg_constraint AS k
    JOIN pg_class AS c ON c.oid = k.conrelid
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema()
      AND k.contype IN ('c', 'u', 'p', 'f')
      AND NOT c.relispartition
    LIMIT $1";

/// The rules of the row rule functions of the current schema
/// (`core/store/baseline/0002_row_rules.sql`): the table, the name of the
/// constraint that the refusal of the rule names, the text of the rule, and
/// the count of the refusals in the source of the function `<table>_refuse_row`.
///
/// A table with row rule functions holds its rules there and has one CHECK
/// that calls `<table>_row_rules`, so no constraint of the catalog carries the
/// text of a rule. A table from whose refusing function the read takes no rule,
/// and a table that has no such function, give one row with no name and no text.
const ROW_RULES_SQL: &str = r"SELECT c.relname::text,
        r.found[2],
        r.found[1],
        (SELECT count(*) FROM regexp_matches(p.prosrc, 'CONSTRAINT = ''[a-z0-9_]+''', 'g'))
    FROM pg_constraint AS k
    JOIN pg_class AS c ON c.oid = k.conrelid
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    LEFT JOIN pg_proc AS p ON p.pronamespace = n.oid AND p.proname = c.relname || '_refuse_row'
    LEFT JOIN LATERAL regexp_matches(
        p.prosrc,
        'IF NOT \((.*?)\) THEN\n\s+RAISE EXCEPTION USING ERRCODE = ''check_violation''[^\n]*\n\s+CONSTRAINT = ''([a-z0-9_]+)''',
        'g') AS r(found) ON true
    WHERE n.nspname = current_schema()
      AND k.contype = 'c'
      AND k.conname = c.relname || '_row_rules'
      AND NOT c.relispartition
    LIMIT $1";

/// One row of [`ROW_RULES_SQL`].
#[derive(Clone, Debug, PartialEq, Eq)]
struct RowRuleRow {
    table: String,
    /// The constraint name of the rule; `None` in the row of a function from
    /// which the read took no rule.
    name: Option<String>,
    /// The text of the rule; `None` with `name`.
    text: Option<String>,
    /// The refusals in the source of the row rule function of the table.
    refusals: i64,
}

/// The rules of `rows` as CHECK constraints of their tables: a row that
/// breaks a rule is refused under the name of the constraint of the rule, so
/// a changed rule is a changed line of the snapshot.
///
/// Fails closed with [`ComputeSnapshotError::RowRulesUnread`] for the first
/// table, by name, whose function has a refusal that the read did not take
/// as a rule. Pure.
fn row_rule_items(rows: Vec<RowRuleRow>) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    let mut items = Vec::new();
    // table -> (the refusals of its function, the rules read from it)
    let mut read: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for row in rows {
        let counts = read.entry(row.table.clone()).or_insert((row.refusals, 0));
        match (row.name, row.text) {
            (Some(name), Some(text)) => {
                counts.1 += 1;
                items.push(ContractItem::Constraint(ConstraintItem {
                    table: row.table,
                    name,
                    kind: ConstraintKind::Check,
                    definition: format!("CHECK ({})", single_line(&text)),
                }));
            }
            (None, _) | (Some(_), None) => {}
        }
    }
    let unread = read
        .into_iter()
        .find(|(_, (refusals, rules))| refusals != rules || *rules == 0);
    match unread {
        Some((table, (refusals, rules))) => Err(ComputeSnapshotError::RowRulesUnread {
            table,
            refusals,
            rules,
        }),
        None => Ok(items),
    }
}

/// One line of text: runs of white space become one space.
fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<&str>>().join(" ")
}

/// The row limit as the bind value of the catalog queries: one more than
/// the bound, so that a read over the bound is seen.
fn row_limit() -> i64 {
    i64::try_from(MAX_CATALOG_ROWS + 1).unwrap_or(i64::MAX)
}

async fn catalog_rows(
    client: &Client,
    subject: &'static str,
    sql: &str,
) -> Result<Vec<tokio_postgres::Row>, ComputeSnapshotError> {
    let rows = client
        .query(sql, &[&row_limit()])
        .await
        .map_err(|cause| ComputeSnapshotError::Catalog { subject, cause })?;
    match rows.len() > MAX_CATALOG_ROWS {
        true => Err(ComputeSnapshotError::CatalogTooLarge { subject }),
        false => Ok(rows),
    }
}

fn row_text(
    row: &tokio_postgres::Row,
    index: usize,
    subject: &'static str,
) -> Result<String, ComputeSnapshotError> {
    row.try_get::<_, String>(index)
        .map_err(|cause| ComputeSnapshotError::Catalog { subject, cause })
}

fn row_value<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a tokio_postgres::Row,
    index: usize,
    subject: &'static str,
) -> Result<T, ComputeSnapshotError> {
    row.try_get(index)
        .map_err(|cause| ComputeSnapshotError::Catalog { subject, cause })
}

async fn read_functions(client: &Client) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    const SUBJECT: &str = "functions";
    let mut items = Vec::new();
    for row in catalog_rows(client, SUBJECT, FUNCTIONS_SQL).await? {
        items.push(ContractItem::Function(FunctionItem {
            name: row_text(&row, 0, SUBJECT)?,
            arguments: single_line(&row_text(&row, 1, SUBJECT)?),
            result: single_line(&row_text(&row, 2, SUBJECT)?),
        }));
    }
    Ok(items)
}

async fn read_columns(client: &Client) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    const SUBJECT: &str = "columns";
    let mut items = Vec::new();
    for row in catalog_rows(client, SUBJECT, COLUMNS_SQL).await? {
        let not_null: bool = row_value(&row, 3, SUBJECT)?;
        let has_default: bool = row_value(&row, 4, SUBJECT)?;
        items.push(ContractItem::Column(ColumnItem {
            table: row_text(&row, 0, SUBJECT)?,
            column: row_text(&row, 1, SUBJECT)?,
            data_type: single_line(&row_text(&row, 2, SUBJECT)?),
            nullability: match not_null {
                true => Nullability::NotNull,
                false => Nullability::Nullable,
            },
            default: match has_default {
                true => DefaultState::HasDefault,
                false => DefaultState::NoDefault,
            },
        }));
    }
    Ok(items)
}

async fn read_constraints(client: &Client) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    const SUBJECT: &str = "constraints";
    let mut items = Vec::new();
    for row in catalog_rows(client, SUBJECT, CONSTRAINTS_SQL).await? {
        let definition = single_line(&row_text(&row, 2, SUBJECT)?);
        let kind = CONSTRAINT_PREFIXES
            .iter()
            .find(|(prefix, _)| definition.starts_with(prefix))
            .map(|(_, kind)| *kind);
        // The query admits the four contype letters, so every definition
        // starts with one of the four prefixes.
        let kind = kind.unwrap_or_else(|| {
            panic!("constraint definition starts with no known kind: {definition}")
        });
        items.push(ContractItem::Constraint(ConstraintItem {
            table: row_text(&row, 0, SUBJECT)?,
            name: row_text(&row, 1, SUBJECT)?,
            kind,
            definition,
        }));
    }
    Ok(items)
}

async fn read_row_rules(client: &Client) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    const SUBJECT: &str = "row rules";
    let mut rows = Vec::new();
    for row in catalog_rows(client, SUBJECT, ROW_RULES_SQL).await? {
        rows.push(RowRuleRow {
            table: row_text(&row, 0, SUBJECT)?,
            name: row_value(&row, 1, SUBJECT)?,
            text: row_value(&row, 2, SUBJECT)?,
            refusals: row_value(&row, 3, SUBJECT)?,
        });
    }
    row_rule_items(rows)
}

/// Reads the rows of `sql` (table, name, definition) as table objects.
async fn read_table_objects(
    client: &Client,
    subject: &'static str,
    sql: &str,
) -> Result<Vec<TableObjectItem>, ComputeSnapshotError> {
    let mut items = Vec::new();
    for row in catalog_rows(client, subject, sql).await? {
        items.push(TableObjectItem {
            table: row_text(&row, 0, subject)?,
            name: row_text(&row, 1, subject)?,
            definition: single_line(&row_text(&row, 2, subject)?),
        });
    }
    Ok(items)
}

async fn read_type_attributes(client: &Client) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    const SUBJECT: &str = "composite type attributes";
    let mut items = Vec::new();
    for row in catalog_rows(client, SUBJECT, TYPE_ATTRIBUTES_SQL).await? {
        items.push(ContractItem::TypeAttribute(TypeAttributeItem {
            type_name: row_text(&row, 0, SUBJECT)?,
            position: row_value(&row, 1, SUBJECT)?,
            name: row_text(&row, 2, SUBJECT)?,
            data_type: single_line(&row_text(&row, 3, SUBJECT)?),
        }));
    }
    Ok(items)
}

/// Reads the functions, columns, composite type attributes, constraints,
/// rules of the row rule functions, unique indexes and triggers of the
/// current schema of the connected database. It only reads.
pub async fn read_catalog_items(
    client: &Client,
) -> Result<Vec<ContractItem>, ComputeSnapshotError> {
    let mut items = read_functions(client).await?;
    items.extend(read_columns(client).await?);
    items.extend(read_type_attributes(client).await?);
    items.extend(read_constraints(client).await?);
    items.extend(read_row_rules(client).await?);
    let indexes = read_table_objects(client, "unique indexes", UNIQUE_INDEXES_SQL).await?;
    items.extend(indexes.into_iter().map(ContractItem::UniqueIndex));
    let triggers = read_table_objects(client, "triggers", TRIGGERS_SQL).await?;
    items.extend(triggers.into_iter().map(ContractItem::Trigger));
    Ok(items)
}

async fn open_catalog_client(url: &str) -> Result<Client, ComputeSnapshotError> {
    let environment =
        ConnectionEnvironment::capture().map_err(|cause| ComputeSnapshotError::UrlRefused {
            cause: cause.to_string(),
        })?;
    let settings = parse_connection_url(url, &environment).map_err(|cause| {
        ComputeSnapshotError::UrlRefused {
            cause: cause.to_string(),
        }
    })?;
    let plan = ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .map_err(|cause| ComputeSnapshotError::UrlRefused {
        cause: cause.to_string(),
    })?;
    let (client, connection) =
        open_connection(&plan)
            .await
            .map_err(|cause| ComputeSnapshotError::Connect {
                cause: cause.to_string(),
            })?;
    drop(tokio::spawn(async move {
        let _ended = connection.await;
    }));
    Ok(client)
}

async fn require_empty_schema(client: &Client) -> Result<(), ComputeSnapshotError> {
    let objects: i64 = client
        .query_one(SCHEMA_OBJECT_COUNT_SQL, &[])
        .await
        .and_then(|row| row.try_get(0))
        .map_err(|cause| ComputeSnapshotError::Catalog {
            subject: "schema objects",
            cause,
        })?;
    match objects {
        0 => Ok(()),
        objects => Err(ComputeSnapshotError::DatabaseNotEmpty { objects }),
    }
}

/// The snapshot of this build.
///
/// The database at `url` must be empty: it gets the schema that this build
/// installs, then the catalog is read. The install is left in the
/// database; the caller drops the database. Side effects: DDL on that
/// database. It does not commit to anything else.
pub async fn compute_snapshot(url: &str) -> Result<Snapshot, ComputeSnapshotError> {
    let client = open_catalog_client(url).await?;
    require_empty_schema(&client).await?;
    client
        .batch_execute(
            "CREATE SCHEMA IF NOT EXISTS perennial;\nSET search_path TO perennial, pg_temp;\n",
        )
        .await
        .map_err(|cause| ComputeSnapshotError::Migrate {
            text: "the schema",
            cause: cause.to_string(),
        })?;
    for text in perennial_core::install_chain_sql_texts() {
        client
            .batch_execute(text.sql)
            .await
            .map_err(|cause| ComputeSnapshotError::Migrate {
                text: text.name,
                cause: cause.to_string(),
            })?;
    }
    let mut items = read_catalog_items(&client).await?;
    items.extend(protocol_items());
    Snapshot::new(items).map_err(|cause| ComputeSnapshotError::Snapshot { cause })
}

#[cfg(test)]
mod tests;
