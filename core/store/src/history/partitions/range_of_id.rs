//! The one read of the id range that holds an id.
//!
//! The ranges of one retention class never overlap: each is a window of
//! `leaf_days` whole days, counted from 1970-01-01, and the `leaf_days` of a
//! class never change. So only the newest range that begins at or before the id
//! can hold it, and the index `(retention_class_id, lower_id)` gives that one
//! row. A condition on both bounds alone reads every older range of the class
//! too, and a range row stays after its leaves are dropped.

/// The right side of a join with the id range `p` that holds the id `$id` of
/// the class `$class`, both SQL expressions of the tables before the join. It
/// gives one row, or none when no range holds the id. More conditions on `p`
/// can follow with `AND`.
#[macro_export]
macro_rules! range_of_id {
    ($class:literal, $id:literal) => {
        concat!(
            "LATERAL (SELECT r.* FROM perennial.perennial_partition_ranges r \
             WHERE r.retention_class_id = ",
            $class,
            " AND r.lower_id <= ",
            $id,
            " ORDER BY r.lower_id DESC LIMIT 1) p ON p.upper_id > ",
            $id
        )
    };
}

pub use range_of_id;

#[cfg(test)]
mod tests;
