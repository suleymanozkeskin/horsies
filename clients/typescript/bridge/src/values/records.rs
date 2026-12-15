//! Small N-API record helpers (`tagged_object`).

use napi::bindgen_prelude::{check_status, sys, Object, ToNapiValue};

/// A new JavaScript object `{ kind: <kind>, <field>: <value> }`.
///
/// # Safety
/// `env` is the environment of the calling JavaScript thread, as in
/// [`ToNapiValue::to_napi_value`].
pub unsafe fn tagged_object<V: ToNapiValue>(
    env: sys::napi_env,
    kind: &str,
    field: &str,
    value: V,
) -> napi::Result<sys::napi_value> {
    let mut raw = std::ptr::null_mut();
    // SAFETY: `env` is the environment of the calling JavaScript thread (the
    // contract of this function), and `raw` is a valid place for the result.
    let created = unsafe { sys::napi_create_object(env, &mut raw) };
    check_status!(created, "creating the object of an outcome failed")?;
    let mut object = Object::from_raw(env, raw);
    object.set("kind", kind)?;
    object.set(field, value)?;
    Ok(raw)
}
