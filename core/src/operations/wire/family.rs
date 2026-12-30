//! The macro that declares one family of operations: its closed name set, its
//! schemas and its run function.

/// Declares a family of client operations.
///
/// Generates, in the invoking module: `Name` (one variant for each operation),
/// `Name::of_text`, `SCHEMAS`, and `run` and `refuse_large_values` (each the
/// exhaustive match of the names).
#[macro_export]
macro_rules! wire_family {
    ($( $op:ident ),* $(,)?) => {
        /// The operations of this family, by wire name.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum Name { $( $op ),* }

        impl Name {
            const TEXTS: &'static [(&'static str, Name)] = &[
                $( (<$op as $crate::operations::wire::operation::WireOperation>::NAME, Name::$op) ),*
            ];

            /// The operation of the wire name `text`, when this family has it.
            pub(crate) fn of_text(text: &str) -> Option<Self> {
                Self::TEXTS
                    .iter()
                    .find(|(name, _)| *name == text)
                    .map(|(_, operation)| *operation)
            }
        }

        /// The schema of every operation of this family.
        pub(crate) const SCHEMAS: &[$crate::operations::wire::schema::OperationSchema] = &[
            $( $crate::operations::wire::schema::OperationSchema::of_client::<$op>(stringify!($op)) ),*
        ];

        /// The rewrite of the request of every operation of this family, by
        /// wire name.
        #[cfg(any(test, feature = "test-support"))]
        pub(crate) const REWRITES: &[(
            &str,
            $crate::operations::wire::schema::Rewrite,
        )] = &[
            $( (
                <$op as $crate::operations::wire::operation::WireOperation>::NAME,
                $crate::operations::wire::schema::rewrite::<
                    <$op as $crate::operations::wire::operation::WireOperation>::Request,
                >,
            ) ),*
        ];

        /// The rewrite of the answer of every operation of this family, by
        /// wire name.
        #[cfg(any(test, feature = "test-support"))]
        pub(crate) const ANSWER_REWRITES: &[(&str, $crate::operations::wire::schema::Rewrite)] = &[
            $( (
                <$op as $crate::operations::wire::operation::WireOperation>::NAME,
                $crate::operations::wire::schema::rewrite::<
                    <$op as $crate::operations::CoreOperation>::Answer,
                >,
            ) ),*
        ];

        /// Runs the operation `name` for the call.
        pub(crate) async fn run(
            name: Name,
            call: $crate::operations::wire::run::WireRequest<'_>,
        ) -> Result<
            $crate::operations::wire::operation::WireAnswer,
            perennial_core_model::refusal::Refusal,
        > {
            match name {
                $( Name::$op => perennial_core_model::own_frame::in_own_frame(|| $crate::operations::wire::run::run_one::<$op>(call)).await ),*
            }
        }

        /// The refusal of a call of the operation `name` with the request
        /// `args`, whose values `values` are together too large
        /// (`wire::run::refuse_large_values`).
        pub(crate) fn refuse_large_values(
            name: Name,
            args: &serde_json::Value,
            values: &[u8],
        ) -> perennial_core_model::refusal::Refusal {
            match name {
                $( Name::$op => {
                    $crate::operations::wire::run::refuse_large_values::<$op>(args, values)
                } ),*
            }
        }
    };
}

/// Declares a family of operations in the caller's transaction.
#[macro_export]
macro_rules! wire_caller_family {
    ($( $op:ident ),* $(,)?) => {
        /// The operations of this family, by wire name.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum Name { $( $op ),* }

        impl Name {
            const TEXTS: &'static [(&'static str, Name)] = &[
                $( (<$op as $crate::operations::wire::operation::WireCallerOperation>::NAME, Name::$op) ),*
            ];

            /// The operation of the wire name `text`, when this family has it.
            pub(crate) fn of_text(text: &str) -> Option<Self> {
                Self::TEXTS
                    .iter()
                    .find(|(name, _)| *name == text)
                    .map(|(_, operation)| *operation)
            }
        }

        /// The schema of every operation of this family.
        pub(crate) const SCHEMAS: &[$crate::operations::wire::schema::OperationSchema] = &[
            $( $crate::operations::wire::schema::OperationSchema::of_caller::<$op>(stringify!($op)) ),*
        ];

        /// The rewrite of the request of every operation of this family, by
        /// wire name.
        #[cfg(any(test, feature = "test-support"))]
        pub(crate) const REWRITES: &[(
            &str,
            $crate::operations::wire::schema::Rewrite,
        )] = &[
            $( (
                <$op as $crate::operations::wire::operation::WireCallerOperation>::NAME,
                $crate::operations::wire::schema::rewrite::<
                    <$op as $crate::operations::wire::operation::WireCallerOperation>::Request,
                >,
            ) ),*
        ];

        /// The rewrite of the answer of every operation of this family, by
        /// wire name.
        #[cfg(any(test, feature = "test-support"))]
        pub(crate) const ANSWER_REWRITES: &[(&str, $crate::operations::wire::schema::Rewrite)] = &[
            $( (
                <$op as $crate::operations::wire::operation::WireCallerOperation>::NAME,
                $crate::operations::wire::schema::rewrite::<
                    <$op as $crate::operations::CallerOperation>::Answer,
                >,
            ) ),*
        ];

        /// Runs the operation `name` for the call, on the caller's
        /// transaction `caller`.
        pub(crate) async fn run<T: perennial_core_store::history::rerun::caller::CallerTransaction>(
            name: Name,
            call: $crate::operations::wire::run::CallerWireRequest<'_>,
            caller: &mut T,
        ) -> Result<
            $crate::operations::wire::operation::WireAnswer,
            perennial_core_model::refusal::Refusal,
        > {
            match name {
                $( Name::$op => perennial_core_model::own_frame::in_own_frame(|| $crate::operations::wire::run::run_one_caller::<$op, T>(call, caller)).await ),*
            }
        }

        /// Runs the operation `name` for the call `step` of a database step.
        pub(crate) async fn run_in_database_step(
            name: Name,
            args: &serde_json::Value,
            area: perennial_core_model::wire::read::ValueArea<'_>,
            step: $crate::operations::caller::step_call::StepCall<'_, '_>,
        ) -> Result<
            $crate::operations::wire::operation::WireAnswer,
            perennial_core_model::refusal::Refusal,
        > {
            match name {
                $( Name::$op => perennial_core_model::own_frame::in_own_frame(|| $crate::operations::wire::run::run_one_in_database_step::<$op>(args, area, step)).await ),*
            }
        }
    };
}
