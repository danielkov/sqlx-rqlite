use std::borrow::Cow;

use futures_core::future::BoxFuture;

use crate::error::RqliteError;
use crate::{rqlite, Rqlite, RqliteConnection};
use sqlx_core::error::Error;
use sqlx_core::transaction::TransactionManager;

/// Implementation of [`TransactionManager`] for SQLite.
pub struct RqliteTransactionManager;

impl TransactionManager for RqliteTransactionManager {
    type Database = Rqlite;

    fn begin<'conn>(
        conn: &'conn mut RqliteConnection,
        statement: Option<Cow<'static, str>>,
    ) -> BoxFuture<'conn, Result<(), Error>> {
        Box::pin(async move {
            if conn.transaction.depth() > 0 && statement.is_some() {
                return Err(Error::InvalidSavePointStatement);
            }

            if statement.is_some() {
                return Err(Error::InvalidArgument(
                    "custom transaction statements are not supported by sqlx-rqlite".into(),
                ));
            }

            conn.transaction.begin();
            Ok(())
        })
    }

    fn commit(conn: &mut RqliteConnection) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            match conn.transaction.depth() {
                0 => Ok(()),
                1 => {
                    if !conn.transaction.staged().is_empty() {
                        let results = conn
                            .inner
                            .execute_batch(conn.transaction.staged(), true)
                            .await
                            .map_err(|err| Error::Database(Box::new(RqliteError { inner: err })))?;

                        if let Some(error) = results.into_iter().find_map(|result| result.error) {
                            return Err(Error::Database(Box::new(RqliteError {
                                inner: Box::new(rqlite::RqliteError::SqlError(error)),
                            })));
                        }
                    }

                    conn.transaction.clear();
                    Ok(())
                }
                _ => {
                    conn.transaction.commit_nested();
                    Ok(())
                }
            }
        })
    }

    fn rollback(conn: &mut RqliteConnection) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            conn.transaction.rollback_level();
            Ok(())
        })
    }

    fn start_rollback(conn: &mut RqliteConnection) {
        conn.transaction.rollback_level();
    }

    fn get_transaction_depth(conn: &RqliteConnection) -> usize {
        conn.transaction.depth()
    }
}
