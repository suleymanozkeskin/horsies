//! Stand-in for `tokio-postgres` (no crates.io on this machine). The signatures follow tokio-postgres
//! 0.7 for the calls that the program makes. Only `cargo check` runs, so no body runs.

use std::marker::PhantomData;

pub mod types {
    /// A value that can be a statement parameter.
    pub trait ToSql: std::fmt::Debug {}

    impl ToSql for String {}
    impl ToSql for str {}
    impl<T: ToSql + ?Sized> ToSql for &T {}
    impl ToSql for bool {}
    impl ToSql for i16 {}
    impl ToSql for i32 {}
    impl ToSql for i64 {}
    impl ToSql for f64 {}
    impl<T: ToSql> ToSql for Option<T> {}
}

/// A statement text or a prepared statement.
pub trait ToStatement {}

impl ToStatement for str {}

/// A failed call of the driver.
#[derive(Debug)]
pub struct Error {
    _private: (),
}

impl std::fmt::Display for Error {
    fn fmt(&self, _formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl std::error::Error for Error {}

/// A connection to the database.
pub struct Client {
    _private: (),
}

impl Client {
    pub async fn transaction(&mut self) -> Result<Transaction<'_>, Error> {
        unimplemented!("stand-in: only cargo check runs")
    }
}

/// An open transaction. A drop with no commit rolls it back.
pub struct Transaction<'a> {
    client: PhantomData<&'a mut Client>,
}

impl<'a> Transaction<'a> {
    pub async fn execute<T>(
        &self,
        statement: &T,
        params: &[&(dyn types::ToSql + Sync)],
    ) -> Result<u64, Error>
    where
        T: ?Sized + ToStatement,
    {
        let _ = (statement, params);
        unimplemented!("stand-in: only cargo check runs")
    }

    pub async fn commit(self) -> Result<(), Error> {
        unimplemented!("stand-in: only cargo check runs")
    }

    pub async fn rollback(self) -> Result<(), Error> {
        unimplemented!("stand-in: only cargo check runs")
    }
}
