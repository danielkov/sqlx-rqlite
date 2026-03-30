use crate::error::RqliteError;
use crate::rqlite;
use crate::type_info::DataType;
use crate::RqliteColumn;
use crate::{
    Rqlite, RqliteConnection, RqliteQueryResult, RqliteRow, RqliteStatement, RqliteTypeInfo,
    RqliteValue,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use futures_util::TryStreamExt;
use sqlx_core::describe::Describe;
use sqlx_core::error::Error;
use sqlx_core::executor::{Execute, Executor};
use sqlx_core::ext::ustr::UStr;
use sqlx_core::try_stream;
use sqlx_core::Either;
use sqlx_core::HashMap;
use std::sync::Arc;

// This overflows at execution time in SQLite, which makes rqlite abort the batch and roll it back.
const TX_PREVIEW_ROLLBACK_SQL: &str = "SELECT abs(-9223372036854775808)";

fn map_type_info(ty: rqlite::types::Type) -> RqliteTypeInfo {
    let data_type = match ty {
        rqlite::types::Type::Null => DataType::Null,
        rqlite::types::Type::Integer => DataType::Int64,
        rqlite::types::Type::Real => DataType::Float,
        rqlite::types::Type::Text => DataType::Text,
        rqlite::types::Type::Blob => DataType::Blob,
        #[cfg(feature = "chrono")]
        rqlite::types::Type::Date => DataType::Datetime,
    };

    RqliteTypeInfo(data_type)
}

fn map_client_error(err: Box<rqlite::RqliteError>) -> Error {
    Error::Database(Box::new(RqliteError { inner: err }))
}

fn map_statement_error(message: String) -> Error {
    Error::Database(Box::new(RqliteError {
        inner: Box::new(rqlite::RqliteError::SqlError(message)),
    }))
}

fn build_columns(
    column_names: Option<Vec<String>>,
    column_types: Option<Vec<rqlite::types::Type>>,
) -> (Arc<Vec<RqliteColumn>>, Arc<HashMap<UStr, usize>>) {
    let names = column_names.unwrap_or_default();
    let types = column_types.unwrap_or_else(|| vec![rqlite::types::Type::Null; names.len()]);

    let mut columns = Vec::with_capacity(names.len());
    let mut column_lookup = HashMap::with_capacity(names.len());

    for (ordinal, name) in names.into_iter().enumerate() {
        let type_info = types
            .get(ordinal)
            .copied()
            .map(map_type_info)
            .unwrap_or(RqliteTypeInfo(DataType::Null));
        let name = UStr::new(name.as_str());

        columns.push(RqliteColumn {
            name: name.clone(),
            ordinal,
            type_info,
        });
        column_lookup.insert(name, ordinal);
    }

    (Arc::new(columns), Arc::new(column_lookup))
}

fn map_statement_result(
    result: rqlite::StatementResult,
) -> Result<(RqliteQueryResult, Vec<RqliteRow>), Error> {
    if let Some(error) = result.error {
        return Err(map_statement_error(error));
    }

    let row_values = result.values.unwrap_or_default();
    let changes = result
        .rows_affected
        .map(|rows| rows as u64)
        .unwrap_or(row_values.len() as u64);
    let last_insert_rowid = result.last_insert_id.unwrap_or_default() as i64;
    let (columns, column_names) = build_columns(result.columns, result.types);

    let rows = row_values
        .into_iter()
        .map(|row| {
            let values = row
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    let type_info = columns
                        .get(index)
                        .map(|column| column.type_info.clone())
                        .unwrap_or(RqliteTypeInfo(DataType::Null));

                    RqliteValue::new(value, type_info)
                })
                .collect::<Vec<_>>();

            RqliteRow {
                values: values.into_boxed_slice(),
                columns: Arc::clone(&columns),
                column_names: Arc::clone(&column_names),
            }
        })
        .collect();

    Ok((
        RqliteQueryResult {
            changes,
            last_insert_rowid,
        },
        rows,
    ))
}

fn statement_starts_with(sql: &str, prefixes: &[&str]) -> bool {
    let upper = sql.trim_start().to_ascii_uppercase();
    prefixes.iter().any(|prefix| upper.starts_with(prefix))
}

fn statement_is_read_only(sql: &str) -> bool {
    statement_starts_with(sql, &["SELECT", "PRAGMA", "EXPLAIN"])
}

fn statement_is_transaction_control(sql: &str) -> bool {
    statement_starts_with(
        sql,
        &["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"],
    )
}

impl RqliteConnection {
    async fn execute_direct(
        &mut self,
        sql: &str,
        arguments: Vec<rqlite::Value>,
    ) -> Result<(RqliteQueryResult, Vec<RqliteRow>), Error> {
        let statement = rqlite::Statement::new(sql, arguments);
        let mut results = self
            .inner
            .execute_batch(
                std::slice::from_ref(&statement),
                !statement_is_read_only(sql),
            )
            .await
            .map_err(map_client_error)?;

        let result = results.pop().ok_or_else(|| {
            Error::Protocol("rqlite returned no result for the executed statement".into())
        })?;

        map_statement_result(result)
    }

    async fn execute_in_transaction(
        &mut self,
        sql: &str,
        arguments: Vec<rqlite::Value>,
    ) -> Result<(RqliteQueryResult, Vec<RqliteRow>), Error> {
        let current_statement = rqlite::Statement::new(sql, arguments.clone());
        let current_index = self.transaction.staged().len();
        let mut statements = self.transaction.staged().to_vec();
        statements.push(current_statement.clone());
        statements.push(rqlite::Statement::new(TX_PREVIEW_ROLLBACK_SQL, vec![]));

        let results = self
            .inner
            .execute_batch(&statements, true)
            .await
            .map_err(map_client_error)?;

        let mut first_error = None;
        for (index, result) in results.iter().enumerate() {
            if let Some(error) = result.error.as_ref() {
                first_error = Some((index, error.clone()));
                break;
            }
        }

        match first_error {
            Some((index, _)) if index == current_index + 1 && index + 1 == results.len() => {}
            Some((_, error)) => return Err(map_statement_error(error)),
            None => {
                return Err(Error::Protocol(
                    "rqlite transaction preview completed without the expected rollback".into(),
                ))
            }
        }

        let current_result = results.get(current_index).cloned().ok_or_else(|| {
            Error::Protocol(
                "rqlite omitted the current statement result during transaction preview".into(),
            )
        })?;

        let mapped = map_statement_result(current_result)?;
        self.transaction.push(current_statement);
        Ok(mapped)
    }
}

impl<'c> Executor<'c> for &'c mut RqliteConnection {
    type Database = Rqlite;

    fn fetch_many<'e, 'q: 'e, E: 'q>(
        self,
        mut query: E,
    ) -> BoxStream<'e, Result<Either<RqliteQueryResult, RqliteRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
    {
        let sql = query.sql().to_owned();
        let arguments = query.take_arguments();

        Box::pin(try_stream! {
            let arguments = match arguments {
                Ok(Some(arguments)) => arguments.values,
                Ok(None) => vec![],
                Err(err) => Err(Error::Encode(err))?,
            };

            if self.transaction.depth() > 0 && statement_is_transaction_control(&sql) {
                Err(Error::InvalidArgument(
                    "explicit transaction-control SQL is not supported inside sqlx-rqlite transactions".into(),
                ))?;
            }

            let (query_result, rows) = if self.transaction.depth() > 0 {
                self.execute_in_transaction(&sql, arguments).await?
            } else {
                self.execute_direct(&sql, arguments).await?
            };

            r#yield!(Either::Left(query_result));

            for row in rows {
                r#yield!(Either::Right(row));
            }

            Ok(())
        })
    }

    fn fetch_optional<'e, 'q: 'e, E: 'q>(
        self,
        query: E,
    ) -> BoxFuture<'e, Result<Option<RqliteRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
    {
        let mut s = self.fetch_many(query);

        Box::pin(async move {
            while let Some(v) = s.try_next().await? {
                if let Either::Right(r) = v {
                    return Ok(Some(r));
                }
            }

            Ok(None)
        })
    }

    fn prepare_with<'e, 'q: 'e>(
        self,
        _sql: &'q str,
        _parameters: &[RqliteTypeInfo],
    ) -> BoxFuture<'e, Result<RqliteStatement<'q>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async {
            Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "prepare_with not supported",
            )))
        })
    }

    #[doc(hidden)]
    fn describe<'e, 'q: 'e>(self, _sql: &'q str) -> BoxFuture<'e, Result<Describe<Rqlite>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async {
            Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "describe not supported",
            )))
        })
    }
}
