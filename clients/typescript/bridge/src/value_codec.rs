//! `JsValueCodec` and `JsStoredValueTypeCheck`: adapt synchronous JavaScript
//! callbacks (via `JsCallback::call_sync`) to `perennial_core::values::ValueCodec`
//! and `perennial_core::host::StoredValueTypeCheck`, wrapped in
//! `perennial_core::host::with_host_callback_mark`.

use std::sync::Arc;

use napi::bindgen_prelude::{BigInt, FnArgs, Function, Uint8Array};
use napi_derive::napi;
use perennial_core::check::CheckText;
use perennial_core::host::{with_host_callback_mark, StoredValueTypeCheck, TypeMismatch};
use perennial_core::values::{CodecContext, CodecRaised, ValueCodec};

use crate::call::callback::{CallbackFailure, JsCallback};
use crate::values::answer_bytes::AnswerBytes;

/// Argument passed to JS for `ValueCodec.encode` or `ValueCodec.decode`.
#[napi(object)]
pub struct NativeCodecArg {
    pub op: String,
    pub data: Uint8Array,
    pub role: String,
    pub root: String,
}

/// Answer settled by JS for `ValueCodec.encode` / `decode`.
#[napi(object, object_to_js = false)]
pub struct NativeCodecAnswer {
    pub erased: bool,
    #[napi(ts_type = "Uint8Array")]
    pub data: Option<AnswerBytes>,
}

/// TypeScript `ValueCodec` adapter implementing `perennial_core::values::ValueCodec`.
pub struct JsValueCodec {
    callback: JsCallback<NativeCodecArg, NativeCodecAnswer>,
}

impl JsValueCodec {
    pub fn register(
        function: &Function<FnArgs<(BigInt, NativeCodecArg)>, ()>,
    ) -> napi::Result<Arc<Self>> {
        let callback = JsCallback::register(function)?;
        Ok(Arc::new(Self { callback }))
    }
}

impl ValueCodec for JsValueCodec {
    fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
        with_host_callback_mark(|| {
            let arg = NativeCodecArg {
                op: "ENCODE".to_owned(),
                data: Uint8Array::new(plain.to_vec()),
                role: ctx.role.as_str().to_owned(),
                root: ctx.root.to_string(),
            };
            match self.callback.call_sync(arg) {
                Ok(ans) => match ans.data {
                    Some(bytes) => bytes.into_vec(),
                    None => panic!("ValueCodec.encode must return Uint8Array"),
                },
                Err(failure) => codec_call_failed("encode", failure),
            }
        })
    }

    fn decode(&self, stored: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        with_host_callback_mark(|| {
            let arg = NativeCodecArg {
                op: "DECODE".to_owned(),
                data: Uint8Array::new(stored.to_vec()),
                role: ctx.role.as_str().to_owned(),
                root: ctx.root.to_string(),
            };
            match self.callback.call_sync(arg) {
                Ok(ans) => {
                    if ans.erased {
                        return None;
                    }
                    ans.data.map(AnswerBytes::into_vec)
                }
                Err(failure) => codec_call_failed("decode", failure),
            }
        })
    }
}

/// Unwinds to the codec boundary of the core: with the name of the error that
/// the codec threw (`CodecRaised`; the package has logged the error), or as a
/// panic for a call that gave no answer.
fn codec_call_failed(operation: &str, failure: CallbackFailure) -> ! {
    match failure {
        CallbackFailure::Threw { name, .. } => {
            std::panic::resume_unwind(Box::new(CodecRaised { error_type: name }))
        }
        no_answer @ (CallbackFailure::NotRun { .. }
        | CallbackFailure::NoAnswer { .. }
        | CallbackFailure::Panicked { .. }
        | CallbackFailure::AnswerRefused { .. }
        | CallbackFailure::NodeApiRefused { .. }
        | CallbackFailure::OnJavaScriptThread) => {
            panic!("ValueCodec.{operation} failed: {no_answer:?}")
        }
    }
}

/// Argument passed to JS for `StoredValueTypeCheck.check`.
#[napi(object)]
pub struct NativeTypeCheckArg {
    pub owner_key: String,
    pub stored: Uint8Array,
}

/// Answer settled by JS for `StoredValueTypeCheck.check`.
#[napi(object)]
pub struct NativeTypeCheckAnswer {
    pub ok: bool,
    pub detail: Option<String>,
}

/// Shared JS callback dispatching stored-value schema checks by owner key.
pub struct JsStoredValueTypeChecker {
    callback: JsCallback<NativeTypeCheckArg, NativeTypeCheckAnswer>,
}

impl JsStoredValueTypeChecker {
    pub fn register(
        function: &Function<FnArgs<(BigInt, NativeTypeCheckArg)>, ()>,
    ) -> napi::Result<Arc<Self>> {
        let callback = JsCallback::register(function)?;
        Ok(Arc::new(Self { callback }))
    }
}

/// Per-owner `StoredValueTypeCheck` handle backed by the shared JS dispatcher.
pub struct JsStoredValueTypeCheck {
    owner_key: String,
    dispatcher: Arc<JsStoredValueTypeChecker>,
}

impl JsStoredValueTypeCheck {
    pub fn new(owner_key: String, dispatcher: Arc<JsStoredValueTypeChecker>) -> Arc<Self> {
        Arc::new(Self {
            owner_key,
            dispatcher,
        })
    }
}

impl StoredValueTypeCheck for JsStoredValueTypeCheck {
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch> {
        with_host_callback_mark(|| {
            let arg = NativeTypeCheckArg {
                owner_key: self.owner_key.clone(),
                stored: Uint8Array::new(stored.to_vec()),
            };
            match self.dispatcher.callback.call_sync(arg) {
                Ok(ans) if ans.ok => Ok(()),
                Ok(ans) => Err(TypeMismatch {
                    detail: CheckText::new(
                        ans.detail
                            .as_deref()
                            .unwrap_or("stored value type mismatch"),
                    ),
                }),
                Err(failure) => Err(TypeMismatch {
                    detail: CheckText::new(&format!("stored value check failed: {failure:?}")),
                }),
            }
        })
    }
}
