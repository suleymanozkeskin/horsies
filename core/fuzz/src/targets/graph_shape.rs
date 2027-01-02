//! `decode_graph_shape`: no panic on arbitrary `nodes`, `edges`, and `policy`
//! JSON slices split from the fuzz input.

use chrono::{DateTime, Utc};
use perennial_core_store::workflow_engine::graph_runtime::decode_graph_shape;
use uuid::Uuid;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "graph_shape",
    check,
    tokens: &[b"[]", b"{}", b"null"],
};

fn check(data: &[u8]) -> Outcome {
    let Some((header, rest)) = data.split_at_checked(4) else {
        return Outcome::Refused(0);
    };
    let nodes_len = usize::from(u16::from_be_bytes([header[0], header[1]])).min(rest.len());
    let (nodes, rest) = rest.split_at(nodes_len);
    let edges_len = usize::from(u16::from_be_bytes([header[2], header[3]])).min(rest.len());
    let (edges, policy) = rest.split_at(edges_len);
    let created_at =
        DateTime::<Utc>::from_timestamp(1_700_000_000, 0).expect("fixed timestamp is valid");
    match decode_graph_shape(1, Uuid::nil(), created_at, nodes, edges, policy) {
        Err(_) => Outcome::Refused(1),
        Ok(_) => Outcome::Accepted(0),
    }
}
