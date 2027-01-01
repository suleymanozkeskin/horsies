//! The typed decode allocates nothing in Rust for one more record: the open records
//! share their slots and marks, and no name is copied while nothing fails. Both inputs are
//! long enough for the table of short texts, which is one allocation for a whole decode. The objects
//! of Python come from its own allocator, which this count does not see.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

use crate::efficiency_counts::measure_allocs;
use crate::encode::plan::{CodecHelpers, TypePlan};

/// The descriptors of a list of orders. An order holds the four value types that the
/// decoder makes in its own way, an inner dataclass and a typed dictionary.
const DESCRIPTORS: &std::ffi::CStr = c"
import dataclasses, datetime, decimal, uuid

@dataclasses.dataclass(frozen=True)
class Line:
    sku: str
    price: decimal.Decimal
    count: int = 1

@dataclasses.dataclass(frozen=True)
class Order:
    id: uuid.UUID
    at: datetime.datetime
    line: Line
    place: dict

def member(name, node, **default):
    kind = 'value' if default else 'none'
    return {'name': name, 'node': node, 'init': True, 'required': not default, 'is_literal': False, 'default_kind': kind, **default}

def record(cls, *fields):
    flags = dict(slots_only=False, has_any_slots=False, plain_dict_access=True, sole_field_has_cls_default=False)
    return {'kind': 'dataclass', 'cls': cls, 'name': cls.__name__, 'has_custom_validation': False, 'all_init_positional': True, 'fields': list(fields), **flags}

place = {'kind': 'typed_dict', 'name': 'Place', 'fields': [{'name': name, 'node': 0, 'required': True, 'is_literal': False} for name in ('city', 'street')]}
nodes = [
    {'kind': 'str'}, {'kind': 'uuid'}, {'kind': 'datetime'}, {'kind': 'decimal'}, {'kind': 'int'},
    record(Line, member('sku', 0), member('price', 3), member('count', 4, default=1)),
    place,
    record(Order, member('id', 1), member('at', 2), member('line', 5), member('place', 6)),
    {'kind': 'list', 'elem': 7},
]
helpers = {'datetime': datetime.datetime, 'UUID': uuid.UUID, 'Decimal': decimal.Decimal}
one = '{\"id\": \"01a28855-3f1c-7197-834a-8167ee210acc\", \"at\": \"2026-12-31T23:59:59.123456Z\", ' \
    '\"line\": {\"sku\": \"a-1\", \"price\": \"12.50\"}, \"place\": {\"city\": \"Bern\", \"street\": \"Gasse\"}}'
few = ('[' + ', '.join([one] * 1000) + ']').encode()
many = ('[' + ', '.join([one] * 2000) + ']').encode()
";

/// The helpers with the classes of `classes`. Every other helper is `None`: no field of
/// the test reads it.
fn helpers_with(py: Python<'_>, classes: &Bound<'_, PyDict>) -> PyResult<Py<CodecHelpers>> {
    loop {
        match py.get_type::<CodecHelpers>().call1((classes,)) {
            Ok(helpers) => return Ok(helpers.cast_into::<CodecHelpers>()?.unbind()),
            Err(refused) if refused.is_instance_of::<PyValueError>(py) => {
                let text = refused.value(py).to_string();
                let missing = text
                    .split('"')
                    .nth(1)
                    .expect("the refusal names the missing key");
                assert!(
                    !classes.contains(missing)?,
                    "the key {missing} is given: {text}"
                );
                classes.set_item(missing, py.None())?;
            }
            Err(other) => return Err(other),
        }
    }
}

#[test]
fn one_more_record_of_a_decode_allocates_nothing() {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let made = PyDict::new(py);
        py.run(DESCRIPTORS, Some(&made), None)?;
        let given = |name: &str| {
            made.get_item(name)?
                .ok_or_else(|| PyValueError::new_err(name.to_owned()))
        };
        let helpers = helpers_with(py, &given("helpers")?.cast_into::<PyDict>()?)?;
        let nodes = given("nodes")?.cast_into::<PyList>()?;
        let plan = py
            .get_type::<TypePlan>()
            .call1((&nodes, nodes.len() - 1, helpers, false, false))?
            .cast_into::<TypePlan>()?;
        let count_of = |name: &str| -> PyResult<usize> {
            let raw = given(name)?.cast_into::<PyBytes>()?;
            let (decoded, allocated) =
                measure_allocs(|| super::decode_one_shot_bytes(py, plan.get(), &raw, None));
            let (is_decoded, value): (bool, Bound<'_, PyAny>) = decoded?.extract()?;
            assert!(is_decoded, "{value}");
            Ok(allocated.allocs)
        };
        let _the_first_decode_fills_the_caches = count_of("few")?;
        assert_eq!(count_of("many")?, count_of("few")?);
        Ok(())
    })
    .expect("the plan is made and both texts are decoded");
}
