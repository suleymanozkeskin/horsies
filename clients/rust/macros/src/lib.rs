use proc_macro::TokenStream;
use syn::{parse_macro_input, DeriveInput, ItemFn, LitStr};

mod codegen;
mod custom_error_code;
mod graph_builder;
mod parse;
mod workflow_input;

/// Define an async task.
///
/// ```ignore
/// #[horsies::task("validate_order", queue = "standard")]
/// async fn validate_order(order: Order) -> Result<ValidatedOrder, TaskError<OrderCode>> {
///     Ok(ValidatedOrder { ... })
/// }
/// ```
///
/// The function returns `Result<T, TaskError<E>>`: `T` is the output type
/// and `E` the code type of the task's own errors
/// (`#[derive(horsies::CustomErrorCode)]`, or `std::convert::Infallible`).
/// Its parameters form the input, stored as Python stores keyword
/// arguments: no parameter, or one parameter written `()`, is `()` (a send
/// stores `{}`); any other parameters are a generated `Input` struct with
/// one field per parameter, keyed by the parameter's name. A single
/// parameter is wrapped whatever its type: `fn double(x: i64)` stores
/// `{"x": 2}`, and `fn validate_order(order: Order)` stores `{"order":
/// {...}}`. A parameter whose value is stored needs a name: `_` is refused
/// for it. A first parameter of type `horsies::TaskRuntime` is not input:
/// the body gets the runtime of the app.
///
/// Attributes after the name:
/// - `queue = "name"`: a queue of `Custom` queue mode.
/// - `execution = isolated | shared_async`: the class of the task; the
///   default is `isolated`. `shared_async` needs `timeout_ms`.
/// - `timeout_ms = 1000..=4294967295`: the deadline of a run.
/// - `cancel_grace_ms = 100..=10000`: `shared_async`: the time from the
///   cancel signal (at the deadline, or at an operator cancel) to the drop
///   of the body; default 1,000. `isolated`: the time from an operator
///   cancel to the kill of the child when the run has not ended; with none,
///   an operator cancel kills nothing.
/// - `retry_policy = <RetryPolicy>` with `retry_for = ["CODE", ...]`:
///   both or neither. A code is a built-in code (`TASK_TIMEOUT`,
///   `WORKER_CRASHED`, ...) or a code of `E`; any other is a compile
///   error.
/// - `idempotency_key_horizon = <const expression>`: the key horizon of the
///   task's keyed sends, a `Result<KeyHorizon, KeyHorizonInvalid>` that the
///   compiler evaluates, such as `KeyHorizon::from_days(7)`. A value outside
///   1 microsecond to 1825 days is a compile error. Without it, the task
///   takes `AppConfig::idempotency_key_horizon`; a key can replace either
///   (`IdempotencyKey::with_horizon`). Registration refuses a horizon above
///   the retention period of the task's queue.
/// - `workflow_context`: the input gets the graph context (`GraphContext`).
///
/// The attribute generates a module of the same name. It holds no state:
/// each send names the app that it goes through, and a graph spec builder
/// resolves a node against its own app.
///
/// ```ignore
/// let validate = validate_order::register(&mut app)?;   // TaskFunction<validate_order::Input, ValidatedOrder, OrderCode>
/// let order_field = validate_order::fields::order();    // InputField<validate_order::Input, Order>
/// let handle = validate_order::send(&app, order).await?;
/// let options = TaskSendOptions::new().delay(WholeSeconds::from_secs(30));
/// let later = validate_order::with_options(options).send(&app, order).await?;
/// let node = validate_order::node();                    // TaskNode<ValidatedOrder, validate_order::Input>
/// let function = validate_order::function(&runtime)?;   // from a TaskRuntime
/// ```
///
/// A send through an app that does not register the task is
/// `VALIDATION_FAILED` and writes nothing.
#[proc_macro_attribute]
pub fn task(attr: TokenStream, item: TokenStream) -> TokenStream {
    let attrs = parse_macro_input!(attr as parse::TaskAttrs);
    let func = parse_macro_input!(item as ItemFn);

    match codegen::generate_task(attrs, func, codegen::BodyKind::Async) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Define a blocking task: a `fn` that runs on a thread of its worker
/// child.
///
/// The same attributes and generated module as `#[horsies::task]`, with
/// `execution = isolated | shared_thread`. `shared_thread` needs
/// `timeout_ms` and takes no `cancel_grace_ms`: a thread cannot be stopped.
/// An `isolated` blocking task takes `cancel_grace_ms` as an async one
/// does.
///
/// ```ignore
/// #[horsies::blocking_task("resize", execution = shared_thread, timeout_ms = 60_000)]
/// fn resize(input: ResizeInput) -> Result<String, TaskError<ImageCode>> {
///     Ok(format!("{} at {}px", input.path, input.width))
/// }
/// ```
#[proc_macro_attribute]
pub fn blocking_task(attr: TokenStream, item: TokenStream) -> TokenStream {
    let attrs = parse_macro_input!(attr as parse::TaskAttrs);
    let func = parse_macro_input!(item as ItemFn);

    match codegen::generate_task(attrs, func, codegen::BodyKind::Blocking) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Define a graph workflow builder: a function that builds the spec of a
/// graph from its input (Python `@app.graph_workflow_builder("name")`).
///
/// ```ignore
/// #[horsies::graph_workflow_builder("provision_workspace")]
/// fn provision_workspace(
///     mut g: GraphWorkflowSpecBuilder,
///     account_id: String,
/// ) -> Result<GraphWorkflowSpec<Workspace>, HorsiesError> {
///     let create = g.task(
///         create_workspace::node()
///             .node_id("create")
///             .set(create_workspace::fields::account_id(), account_id)?,
///     )?;
///     g.finish(create)
/// }
/// ```
///
/// The first parameter is the spec builder, taken by value: `finish(output)`
/// and `finish_without_output()` consume it, so it cannot be used after the
/// spec is made. The parameters after it form the input: none is `()`;
/// one or more are a generated `Input` struct with one field per parameter,
/// keyed by the parameter's name. The function returns
/// `Result<GraphWorkflowSpec<T>, HorsiesError>`; `T` is the output type.
/// The builder name identifies the graph: the registry, the child graph
/// nodes and the stored runs name the builder by it.
///
/// The attribute generates a module of the same name. It holds no state:
/// each helper that takes an app finds the builder in that app.
///
/// ```ignore
/// let builder = provision_workspace::register(&mut app)?;      // GraphWorkflowBuilder<provision_workspace::Input, Workspace>
/// provision_workspace::registration()
///     .add_check_case(provision_workspace::Input { account_id: "acc_1".to_owned() })
///     .register(&mut app)?;                                    // with a check case
/// let handle = provision_workspace::start(&app, account_id).await?;
/// let spec = provision_workspace::build(&app, account_id)?;    // GraphWorkflowSpec<Workspace>
/// let node = provision_workspace::node();                      // GraphWorkflowNode<provision_workspace::Input, Workspace>
/// let field = provision_workspace::fields::account_id();       // InputField<provision_workspace::Input, String>
/// let handle = provision_workspace::handle(&app, run_id);      // no I/O
/// let builder = provision_workspace::builder(&runtime)?;       // from a TaskRuntime
/// ```
///
/// A start through an app that does not register the builder is
/// `VALIDATION_FAILED` and writes nothing. For builders whose names are
/// computed, use `Horsies::register_graph_workflow_builder` with a closure.
#[proc_macro_attribute]
pub fn graph_workflow_builder(attr: TokenStream, item: TokenStream) -> TokenStream {
    let name = parse_macro_input!(attr as LitStr);
    let func = parse_macro_input!(item as ItemFn);
    match graph_builder::generate_graph_builder(name, func) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Derive typed field tokens for a named-field struct: the input type of a
/// graph workflow builder registered with a closure, which a child graph
/// node fills field by field. The input fields of a task or of a builder
/// attribute have their tokens in the generated module
/// (`name::fields::<name>()`).
///
/// Generates one associated function `field_<name>()` per field that serde
/// reads, with the key that serde reads: `rename`, `rename_all` and raw
/// identifiers (`r#type` is `type`) are applied. A field with
/// `#[serde(skip)]` or `#[serde(skip_deserializing)]` gets no token. A
/// `#[serde(flatten)]` field is a compile error: its keys are those of its
/// own type.
///
/// ```ignore
/// #[derive(Serialize, Deserialize, horsies::GraphWorkflowInput)]
/// struct RegionInput {
///     region: String,
/// }
///
/// regional.node().set(RegionInput::field_region(), "eu".to_owned())?;
/// ```
#[proc_macro_derive(GraphWorkflowInput)]
pub fn derive_graph_workflow_input(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match workflow_input::derive_graph_workflow_input(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Derive the code type of a task's own errors: `horsies::CustomErrorCode`.
///
/// The enum has unit variants only. Each variant's code is its name in
/// UPPER_SNAKE_CASE. A code with the name of a built-in or reserved code
/// (`TASK_TIMEOUT`, `WORKFLOW_STOPPED`, ...) is a compile error.
///
/// ```ignore
/// #[derive(Debug, Clone, PartialEq, horsies::CustomErrorCode)]
/// enum ChargeCode {
///     CardDeclined, // CARD_DECLINED
///     RateLimited,  // RATE_LIMITED
/// }
/// ```
#[proc_macro_derive(CustomErrorCode)]
pub fn derive_custom_error_code(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match custom_error_code::derive_custom_error_code(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}
