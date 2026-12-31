//! The derives that `perennial-core` uses for its own facts: the static data of
//! its closed code enums (`CodeCatalog`), the schema of its manifest types
//! (`ManifestSchema`), and the wire codec and schema of its event
//! types (`EventSchema`); and the form of an async function whose body is compiled
//! in one crate (`compiled_once`). The task and workflow macros of the Rust client
//! are in `perennial-derive`.

use proc_macro::TokenStream;
use syn::{parse_macro_input, DeriveInput, ImplItemFn};

mod code_catalog;
mod compiled_once;
mod event_schema;
mod manifest_schema;

/// Derive the static catalog data of a closed code enum of perennial-core:
/// its members, their names, their wire values and their docs.
/// `perennial-codegen` renders the enum types of each client from it.
///
/// ```ignore
/// /// Categorized broker operation failure codes.
/// #[derive(perennial_core_derive::CodeCatalog)]
/// #[code_catalog(module = "broker", values = "equal_text")]
/// pub enum DatabaseErrorCode {
///     /// Schema initialization failed.
///     SchemaInitFailed,
/// }
/// ```
///
/// Emits `impl perennial_core_model::catalog::CodeEnum for DatabaseErrorCode`.
///
/// The name of a member is the variant name in SCREAMING_SNAKE_CASE.
/// Its wire value is the same text, unless the variant sets
/// `#[code_catalog(value = "...")]` (a text of its own, such as `no-name`).
///
/// A lifecycle status marks its terminal variants with
/// `#[code_catalog(terminal)]` and names their constant with
/// `#[code_catalog(terminal_states = "...")]` on the enum.
#[proc_macro_derive(CodeCatalog, attributes(code_catalog))]
pub fn derive_code_catalog(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match code_catalog::derive_code_catalog(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Derive the schema of a manifest type, read by the code generators.
///
/// A struct of named fields is a record; an enum with a serde `tag` is one
/// record per variant and a union; an enum of unit variants is a set of
/// names. Each field type implements
/// `perennial_core_model::manifest_schema::ManifestValue`, or the field names its
/// integer bound with `#[manifest_schema(int_bound = <IntBound constant>)]`.
/// A generic type lists its uses with `#[manifest_schema(uses(A, B))]` and
/// is recorded once per use. See the `manifest_schema` module for the serde
/// attributes that the derive reads.
///
/// ```ignore
/// /// Where the session pool connects.
/// #[derive(serde::Deserialize, perennial_core_derive::ManifestSchema)]
/// #[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
/// pub enum SessionDatabase {
///     SameAsDatabaseUrl,
///     Separate { url: DatabaseUrl },
/// }
/// ```
///
/// Emits `impl perennial_core_model::manifest_schema::ManifestValue` and
/// `impl perennial_core_model::manifest_schema::ManifestItem` for the type.
#[proc_macro_derive(ManifestSchema, attributes(manifest_schema))]
pub fn derive_manifest_schema(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match manifest_schema::derive_manifest_schema(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Derive the wire codec and the schema of a type of the event
/// contract (`perennial_core_model::events`).
///
/// A struct of named fields is an event type: wire form `[tag, field, ...]`.
/// An enum of unit variants is a choice: wire form the variant name in
/// SCREAMING_SNAKE_CASE. An enum with a variant of named fields is a
/// variant type: wire form `[variant name, field, ...]`. Each field type
/// implements `perennial_core_model::events::EventValue`.
///
/// ```ignore
/// /// When the attempt started.
/// #[derive(perennial_core_derive::EventSchema)]
/// pub enum AttemptStart {
///     /// The child reported the time of its start write.
///     Reported { started_at: DateTime<Utc> },
///     /// The child reported no start time.
///     NotReported,
/// }
/// ```
///
/// Emits `impl perennial_core_model::events::EventRecord` for a struct, and
/// `impl perennial_core_model::events::EventValue` and
/// `impl perennial_core_model::events::EventNamedValue` for an enum. A field with
/// `#[event_schema(internal)]` is read only by the handler child.
#[proc_macro_derive(EventSchema, attributes(event_schema))]
pub fn derive_event_schema(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match event_schema::derive_event_schema(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// An async function whose body is compiled in the crate that has it, and in no crate that awaits it.
///
/// rustc compiles the body of an `async fn` again in each crate that awaits it, with the bodies of
/// all that it awaits. This attribute gives the function the form that
/// `perennial_core_model::compiled_once` describes: it allocates nothing, and each poll goes through a
/// pointer. A caller awaits the function as before.
///
/// ```ignore
/// #[compiled_once]
/// pub async fn read_run(tx: &mut Transaction<'_>, run: Uuid) -> Result<Run, BrokerError> { .. }
/// ```
///
/// Put it on a function that another crate awaits and whose body is large. It refuses a generic
/// function, because the crate that calls such a function compiles it. The same holds for a method
/// of a generic `impl` block, which the attribute cannot see.
///
/// The future is `Send`, and the function does not compile when it is not: a crate above takes that
/// as stated and does not look into the body.
///
/// In an `impl` block with a lifetime, the attribute names it: `#[compiled_once('conn)]` in
/// `impl<'conn> Transaction<'conn>`.
#[proc_macro_attribute]
pub fn compiled_once(attribute: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ImplItemFn);
    match compiled_once::compiled_once(attribute.into(), input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}
