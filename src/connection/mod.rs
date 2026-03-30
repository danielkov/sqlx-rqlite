use crate::rqlite;
use std::fmt::{self, Debug, Formatter};

use futures_core::future::BoxFuture;
//use futures_util::FutureExt;
use futures_util::future;
pub(crate) use sqlx_core::connection::*;
use sqlx_core::transaction::Transaction;

use crate::error::Error;
use crate::options::RqliteConnectOptions;
use crate::Rqlite;

mod establish;
mod executor;

#[derive(Debug, Default)]
pub(crate) struct TransactionState {
    savepoints: Vec<usize>,
    statements: Vec<rqlite::Statement>,
}

impl TransactionState {
    pub(crate) fn depth(&self) -> usize {
        self.savepoints.len()
    }

    pub(crate) fn begin(&mut self) {
        self.savepoints.push(self.statements.len());
    }

    pub(crate) fn commit_nested(&mut self) {
        self.savepoints.pop();
    }

    pub(crate) fn rollback_level(&mut self) {
        if let Some(statement_count) = self.savepoints.pop() {
            self.statements.truncate(statement_count);
        }
    }

    pub(crate) fn clear(&mut self) {
        self.savepoints.clear();
        self.statements.clear();
    }

    pub(crate) fn push(&mut self, statement: rqlite::Statement) {
        self.statements.push(statement);
    }

    pub(crate) fn staged(&self) -> &[rqlite::Statement] {
        &self.statements
    }
}

pub struct RqliteConnection {
    pub(crate) inner: rqlite::Connection,
    pub(crate) transaction: TransactionState,
}

impl Debug for RqliteConnection {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("RqliteConnection").finish()
    }
}

impl Connection for RqliteConnection {
    type Database = Rqlite;

    type Options = RqliteConnectOptions;

    fn close(self) -> BoxFuture<'static, Result<(), Error>> {
        Box::pin(async move { Ok(()) })
    }

    fn close_hard(self) -> BoxFuture<'static, Result<(), Error>> {
        Box::pin(async move { Ok(()) })
    }

    fn ping(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move { Ok(()) })
    }

    #[doc(hidden)]
    fn flush(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        //self.stream.wait_until_ready().boxed()
        Box::pin(future::ok(()))
    }

    fn cached_statements_size(&self) -> usize {
        //self.cache_statement.len()
        0
    }

    fn clear_cached_statements(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            /*
            while let Some((statement_id, _)) = self.cache_statement.remove_lru() {
                self.stream
                    .send_packet(StmtClose {
                        statement: statement_id,
                    })
                    .await?;
            }
            */
            Ok(())
        })
    }

    #[doc(hidden)]
    fn should_flush(&self) -> bool {
        //!self.stream.write_buffer().is_empty()
        false
    }

    fn begin(&mut self) -> BoxFuture<'_, Result<Transaction<'_, Self::Database>, Error>>
    where
        Self: Sized,
    {
        Transaction::begin(self, None)
    }

    fn shrink_buffers(&mut self) {
        //self.stream.shrink_buffers();
    }
}

#[cfg(test)]
mod tests {
    use super::TransactionState;

    #[test]
    fn nested_commit_keeps_staged_statements() {
        let mut state = TransactionState::default();

        state.begin();
        state.push(crate::rqlite::Statement::new(
            "INSERT INTO foo VALUES (1)",
            vec![],
        ));
        state.begin();
        state.push(crate::rqlite::Statement::new(
            "INSERT INTO foo VALUES (2)",
            vec![],
        ));

        state.commit_nested();

        assert_eq!(state.depth(), 1);
        assert_eq!(state.staged().len(), 2);
    }

    #[test]
    fn rollback_truncates_to_savepoint_boundary() {
        let mut state = TransactionState::default();

        state.begin();
        state.push(crate::rqlite::Statement::new(
            "INSERT INTO foo VALUES (1)",
            vec![],
        ));
        state.begin();
        state.push(crate::rqlite::Statement::new(
            "INSERT INTO foo VALUES (2)",
            vec![],
        ));

        state.rollback_level();

        assert_eq!(state.depth(), 1);
        assert_eq!(state.staged().len(), 1);

        state.rollback_level();

        assert_eq!(state.depth(), 0);
        assert!(state.staged().is_empty());
    }
}
