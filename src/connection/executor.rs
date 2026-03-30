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
use std::borrow::Cow;
use std::collections::HashMap as StdHashMap;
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
        rqlite::types::Type::Numeric => DataType::Numeric,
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
    statement_starts_with(sql, &["SELECT", "PRAGMA", "EXPLAIN", "WITH", "VALUES"])
}

fn statement_is_transaction_control(sql: &str) -> bool {
    statement_starts_with(
        sql,
        &["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"],
    )
}

fn statement_returns_rows(sql: &str) -> bool {
    statement_is_read_only(sql)
        || sql
            .trim_start()
            .to_ascii_uppercase()
            .contains(" RETURNING ")
}

fn trim_trailing_semicolons(sql: &str) -> &str {
    sql.trim_end().trim_end_matches(';').trim_end()
}

fn describe_query_sql(sql: &str) -> Cow<'_, str> {
    if statement_starts_with(sql, &["SELECT", "WITH", "VALUES"]) {
        Cow::Owned(format!(
            "SELECT * FROM ({}) AS _sqlx_rqlite_describe LIMIT 0",
            trim_trailing_semicolons(sql)
        ))
    } else {
        Cow::Borrowed(sql)
    }
}

fn count_bind_parameters(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut index = 0;
    let mut next_bind_index = 1usize;
    let mut max_bind_index = 0usize;
    let mut named = StdHashMap::<String, usize>::new();

    while index < bytes.len() {
        match bytes[index] {
            b'\'' => {
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == b'\'' {
                        index += 1;
                        if index < bytes.len() && bytes[index] == b'\'' {
                            index += 1;
                            continue;
                        }
                        break;
                    }
                    index += 1;
                }
            }
            b'"' => {
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == b'"' {
                        index += 1;
                        if index < bytes.len() && bytes[index] == b'"' {
                            index += 1;
                            continue;
                        }
                        break;
                    }
                    index += 1;
                }
            }
            b'-' if index + 1 < bytes.len() && bytes[index + 1] == b'-' => {
                index += 2;
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
            }
            b'/' if index + 1 < bytes.len() && bytes[index + 1] == b'*' => {
                index += 2;
                while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/')
                {
                    index += 1;
                }
                index = (index + 2).min(bytes.len());
            }
            b'?' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index].is_ascii_digit() {
                    index += 1;
                }

                if start == index {
                    max_bind_index = max_bind_index.max(next_bind_index);
                    next_bind_index += 1;
                } else if let Ok(number) = sql[start..index].parse::<usize>() {
                    max_bind_index = max_bind_index.max(number);
                    next_bind_index = next_bind_index.max(number + 1);
                }
            }
            b':' | b'@' | b'$' => {
                if index + 1 < bytes.len() && is_bind_identifier_start(bytes[index + 1]) {
                    let sigil = bytes[index] as char;
                    index += 1;
                    let start = index;

                    while index < bytes.len() && is_bind_identifier_continue(bytes[index]) {
                        index += 1;
                    }

                    let name = format!("{sigil}{}", &sql[start..index]);
                    let bind_index = named.entry(name).or_insert_with(|| {
                        let current = next_bind_index;
                        next_bind_index += 1;
                        current
                    });
                    max_bind_index = max_bind_index.max(*bind_index);
                } else {
                    index += 1;
                }
            }
            _ => index += 1,
        }
    }

    max_bind_index
}

fn is_bind_identifier_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_bind_identifier_continue(byte: u8) -> bool {
    is_bind_identifier_start(byte) || byte.is_ascii_digit()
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

    async fn describe_statement(&mut self, sql: &str) -> Result<Describe<Rqlite>, Error> {
        let parameter_count = count_bind_parameters(sql);

        if !statement_returns_rows(sql) {
            return Ok(Describe {
                columns: Vec::new(),
                parameters: Some(Either::Right(parameter_count)),
                nullable: Vec::new(),
            });
        }

        let null_arguments = vec![rqlite::Value::Null; parameter_count];
        let result = if statement_is_read_only(sql) {
            let describe_sql = describe_query_sql(sql);
            let statement = rqlite::Statement::new(describe_sql.into_owned(), null_arguments);
            let mut results = self
                .inner
                .execute_batch(std::slice::from_ref(&statement), false)
                .await
                .map_err(map_client_error)?;

            results.pop().ok_or_else(|| {
                Error::Protocol("rqlite returned no metadata while describing the statement".into())
            })?
        } else {
            let statement = rqlite::Statement::new(sql, null_arguments);
            let results = self
                .inner
                .execute_batch(
                    &[
                        statement,
                        rqlite::Statement::new(TX_PREVIEW_ROLLBACK_SQL, vec![]),
                    ],
                    true,
                )
                .await
                .map_err(map_client_error)?;

            match results.as_slice() {
                [result, rollback] if rollback.error.is_some() => {
                    if let Some(error) = &result.error {
                        return Err(map_statement_error(error.clone()));
                    }
                    result.clone()
                }
                _ => return Err(Error::Protocol(
                    "rqlite returned an unexpected response while describing a mutating statement"
                        .into(),
                )),
            }
        };

        if let Some(error) = result.error {
            return Err(map_statement_error(error));
        }

        let (columns, _) = build_columns(result.columns, result.types);
        let nullable = vec![None; columns.len()];

        Ok(Describe {
            columns: columns.as_ref().clone(),
            parameters: Some(Either::Right(parameter_count)),
            nullable,
        })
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
        sql: &'q str,
        _parameters: &[RqliteTypeInfo],
    ) -> BoxFuture<'e, Result<RqliteStatement<'q>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            let describe = self.describe_statement(sql).await?;
            let mut column_names = HashMap::with_capacity(describe.columns.len());

            for column in &describe.columns {
                column_names.insert(column.name.clone(), column.ordinal);
            }

            Ok(RqliteStatement {
                sql: Cow::Borrowed(sql),
                parameters: match describe.parameters {
                    Some(Either::Right(count)) => count,
                    Some(Either::Left(type_infos)) => type_infos.len(),
                    None => 0,
                },
                columns: Arc::new(describe.columns),
                column_names: Arc::new(column_names),
            })
        })
    }

    #[doc(hidden)]
    fn describe<'e, 'q: 'e>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<Rqlite>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move { self.describe_statement(sql).await })
    }
}

#[cfg(test)]
mod tests {
    use super::count_bind_parameters;

    #[test]
    fn bind_parameter_counter_ignores_strings_and_comments() {
        assert_eq!(
            count_bind_parameters("SELECT '?', col FROM foo -- ?\nWHERE bar = ? /* :name */"),
            1
        );
    }

    #[test]
    fn bind_parameter_counter_handles_named_and_explicit_parameters() {
        assert_eq!(
            count_bind_parameters("SELECT ?1, ?2, :name, :name, @other, $third, ?"),
            6
        );
    }
}
