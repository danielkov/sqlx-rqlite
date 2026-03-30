use crate::rqlite;
pub(crate) use sqlx_core::database::{Database, HasStatementCache};

use crate::{
    connection::RqliteConnection, /*RqliteArgumentValue,*/ RqliteArguments, RqliteColumn,
    /*RqliteConnection, */ RqliteQueryResult, RqliteRow, RqliteStatement,
    RqliteTransactionManager, RqliteTypeInfo, RqliteValue, RqliteValueRef,
};

/// Rqlite database driver.
#[derive(Debug)]
pub struct Rqlite;

impl Database for Rqlite {
    type Connection = RqliteConnection;

    type TransactionManager = RqliteTransactionManager;

    type Row = RqliteRow;

    type QueryResult = RqliteQueryResult;

    type Column = RqliteColumn;

    type TypeInfo = RqliteTypeInfo;

    type Value = RqliteValue;

    type ValueRef<'r> = RqliteValueRef<'r>;

    type Arguments<'q> = RqliteArguments;

    type ArgumentBuffer<'q> = Vec<rqlite::Value>;

    type Statement<'q> = RqliteStatement<'q>;

    const NAME: &'static str = "RQLite";

    const URL_SCHEMES: &'static [&'static str] = &["rqlite"];
}

impl HasStatementCache for Rqlite {}
