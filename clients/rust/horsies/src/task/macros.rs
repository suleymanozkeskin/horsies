//! `async_task_fn!` and `blocking_task_fn!`: a `RegisteredTask` from a task
//! function, for registration by hand with `Horsies::register`.
//!
//! The function takes one input value and returns
//! `Result<T, TaskError<E>>`. The registered task decodes the input with
//! `decode_input`, runs the function, and stores what it returned with
//! `async_end_path` (async function) or `blocking_end_path` (blocking
//! function): the same adapters as the `#[horsies::task]` attribute.
//! The task records `module_path!()` of the call site, the `module` of the
//! exception record of a panic, and declares the codes of `E`
//! (`CustomErrorCode::CODES`), which the registration checks. Attach the
//! options (queue, retry, timeout, execution class) with
//! `RegisteredTask::with_task_options`.

/// The encode of a returned value, for `async_end_path` and
/// `blocking_end_path`. The expansion names the type of the value only
/// through method resolution: a [`PlainOutput`](crate::__private::PlainOutput)
/// type takes the plain encode, any other type the read-back encode. Not API.
#[doc(hidden)]
#[macro_export]
macro_rules! __horsies_end_output {
    () => {
        |__horsies_value, __horsies_end_path| {
            // Each expansion uses one of the two traits: the other one is the
            // trait that the type does not take.
            #[allow(unused_imports)]
            use $crate::__private::{EncodePlainOutput as _, EncodeReadBackOutput as _};
            (&$crate::__private::OutputProbe::new(__horsies_value)).encode_end(__horsies_end_path)
        }
    };
}

/// A `RegisteredTask` that runs the async function `$function` with an input
/// of type `$input`.
///
/// ```ignore
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct AddInput { a: i64, b: i64 }
///
/// async fn add(input: AddInput) -> Result<i64, horsies::TaskError<std::convert::Infallible>> {
///     Ok(input.a + input.b)
/// }
///
/// app.register("add", horsies::async_task_fn!(add, AddInput))?;
/// ```
#[macro_export]
macro_rules! async_task_fn {
    ($function:path, $input:ty) => {{
        struct __HorsiesAsyncBody;

        impl $crate::__private::AsyncTaskFn for __HorsiesAsyncBody {
            fn execute(
                &self,
                input: &[u8],
            ) -> ::std::pin::Pin<
                ::std::boxed::Box<
                    dyn ::std::future::Future<Output = $crate::__private::RawTaskResult>
                        + ::std::marker::Send
                        + '_,
                >,
            > {
                let input = input.to_vec();
                ::std::boxed::Box::pin(async move {
                    match $crate::__private::decode_input::<$input>(&input) {
                        ::std::result::Result::Ok(decoded) => $crate::__private::async_end_path(
                            $function(decoded).await,
                            $crate::__horsies_end_output!(),
                        ),
                        ::std::result::Result::Err(refused) => {
                            $crate::__private::RawTaskResult::Err(refused)
                        }
                    }
                })
            }

            fn validate_input(
                &self,
                input: &[u8],
            ) -> ::std::result::Result<(), $crate::__private::StoredTaskError> {
                $crate::__private::check_input::<$input>(input)
            }
        }

        $crate::__private::RegisteredTask::Async {
            task: ::std::sync::Arc::new(__HorsiesAsyncBody),
            metadata: $crate::__private::TaskMetadata::for_input::<$input>()
                .in_module(::std::module_path!())
                .with_error_codes($crate::__private::async_task_codes::<$input, _, _, _, _>(
                    &$function,
                )),
        }
    }};
}

/// A `RegisteredTask` that runs the blocking function `$function` with an
/// input of type `$input`, on a thread of its child.
///
/// ```ignore
/// fn resize(input: ResizeInput) -> Result<String, horsies::TaskError<ImageCode>> {
///     Ok(format!("{} at {}px", input.path, input.width))
/// }
///
/// app.register("resize", horsies::blocking_task_fn!(resize, ResizeInput))?;
/// ```
#[macro_export]
macro_rules! blocking_task_fn {
    ($function:path, $input:ty) => {{
        struct __HorsiesBlockingBody;

        impl $crate::__private::BlockingTaskFn for __HorsiesBlockingBody {
            fn execute(&self, input: &[u8]) -> $crate::__private::RawTaskResult {
                match $crate::__private::decode_input::<$input>(input) {
                    ::std::result::Result::Ok(decoded) => $crate::__private::blocking_end_path(
                        $function(decoded),
                        $crate::__horsies_end_output!(),
                    ),
                    ::std::result::Result::Err(refused) => {
                        $crate::__private::RawTaskResult::Err(refused)
                    }
                }
            }

            fn validate_input(
                &self,
                input: &[u8],
            ) -> ::std::result::Result<(), $crate::__private::StoredTaskError> {
                $crate::__private::check_input::<$input>(input)
            }
        }

        $crate::__private::RegisteredTask::Blocking {
            task: ::std::sync::Arc::new(__HorsiesBlockingBody),
            metadata: $crate::__private::TaskMetadata::for_input::<$input>()
                .in_module(::std::module_path!())
                .with_error_codes($crate::__private::blocking_task_codes::<$input, _, _, _>(
                    &$function,
                )),
        }
    }};
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use horsies_core::core::task::fn_trait::TaskModule;
    use horsies_core::{OperationalCode, RegisteredTask, TaskErrorCode, TaskResult};
    use serde::{Deserialize, Serialize};

    use crate::TaskError;

    #[derive(Debug, Serialize, Deserialize)]
    struct AddInput {
        a: i64,
        b: i64,
    }

    async fn add(input: AddInput) -> Result<i64, TaskError<Infallible>> {
        Ok(input.a + input.b)
    }

    #[allow(clippy::needless_pass_by_value)]
    fn multiply(input: AddInput) -> Result<i64, TaskError<Infallible>> {
        Ok(input.a * input.b)
    }

    fn input(a: i64, b: i64) -> Vec<u8> {
        serde_json::to_vec(&AddInput { a, b }).unwrap()
    }

    fn worker_serialization_error() -> TaskErrorCode {
        TaskErrorCode::from(OperationalCode::WorkerSerializationError)
    }

    #[tokio::test]
    async fn an_async_task_decodes_runs_and_encodes() {
        let RegisteredTask::Async { task, metadata } = crate::async_task_fn!(add, AddInput) else {
            panic!("async_task_fn! built a blocking task");
        };
        match crate::task::end_path::plain_result(task.execute(&input(2, 3)).await) {
            TaskResult::Ok(bytes) => assert_eq!(bytes, b"5"),
            TaskResult::Err(error) => panic!("the task failed: {error}"),
        }
        assert!(metadata.expects_input);
        assert_eq!(metadata.module, TaskModule::Path(module_path!()));
    }

    #[test]
    fn a_blocking_task_decodes_runs_and_encodes() {
        let RegisteredTask::Blocking { task, .. } = crate::blocking_task_fn!(multiply, AddInput)
        else {
            panic!("blocking_task_fn! built an async task");
        };
        match crate::task::end_path::plain_result(task.execute(&input(2, 3))) {
            TaskResult::Ok(bytes) => assert_eq!(bytes, b"6"),
            TaskResult::Err(error) => panic!("the task failed: {error}"),
        }
    }

    #[tokio::test]
    async fn an_input_of_another_type_ends_before_the_body() {
        let task = crate::async_task_fn!(add, AddInput);
        let refused = task.validate_input(br#"{"a": "two"}"#).unwrap_err();
        assert_eq!(refused.error_code, worker_serialization_error());
        let RegisteredTask::Async { task, .. } = task else {
            panic!("async_task_fn! built a blocking task");
        };
        match crate::task::end_path::plain_result(task.execute(br#"{"a": 1}"#).await) {
            TaskResult::Ok(_) => panic!("the body ran with an input of another type"),
            TaskResult::Err(error) => assert_eq!(error.error_code, worker_serialization_error()),
        }
    }

    #[test]
    fn validate_input_accepts_an_input_of_the_type() {
        let task = crate::blocking_task_fn!(multiply, AddInput);
        assert!(task.validate_input(&input(1, 1)).is_ok());
    }

    #[derive(Debug, Clone, PartialEq)]
    enum MathCode {
        Overflow,
        DivideByZero,
    }

    impl crate::CustomErrorCode for MathCode {
        const CODES: &'static [&'static str] = &["OVERFLOW", "DIVIDE_BY_ZERO"];

        fn as_str(&self) -> &str {
            match self {
                Self::Overflow => "OVERFLOW",
                Self::DivideByZero => "DIVIDE_BY_ZERO",
            }
        }

        fn from_code(text: &str) -> Option<Self> {
            match text {
                "OVERFLOW" => Some(Self::Overflow),
                "DIVIDE_BY_ZERO" => Some(Self::DivideByZero),
                _ => None,
            }
        }
    }

    async fn checked_add(input: AddInput) -> Result<i64, TaskError<MathCode>> {
        input
            .a
            .checked_add(input.b)
            .ok_or_else(|| TaskError::custom(MathCode::Overflow, "the sum overflows"))
    }

    #[allow(clippy::needless_pass_by_value)]
    fn checked_divide(input: AddInput) -> Result<i64, TaskError<MathCode>> {
        input
            .a
            .checked_div(input.b)
            .ok_or_else(|| TaskError::custom(MathCode::DivideByZero, "the divisor is 0"))
    }

    #[test]
    fn each_macro_declares_the_codes_of_the_code_type() {
        let async_task = crate::async_task_fn!(checked_add, AddInput);
        assert_eq!(async_task.error_codes(), ["OVERFLOW", "DIVIDE_BY_ZERO"]);
        let blocking_task = crate::blocking_task_fn!(checked_divide, AddInput);
        assert_eq!(blocking_task.error_codes(), ["OVERFLOW", "DIVIDE_BY_ZERO"]);
    }

    #[test]
    fn a_task_whose_code_type_has_no_code_declares_none() {
        assert!(crate::async_task_fn!(add, AddInput)
            .error_codes()
            .is_empty());
        assert!(crate::blocking_task_fn!(multiply, AddInput)
            .error_codes()
            .is_empty());
    }
}
