// A flattened field has no key of its own.
use horsies::GraphWorkflowInput;

#[derive(serde::Serialize, serde::Deserialize)]
struct Inner {
    count: u32,
}

#[derive(serde::Serialize, serde::Deserialize, GraphWorkflowInput)]
struct Outer {
    name: String,
    #[serde(flatten)]
    inner: Inner,
}

fn main() {}
