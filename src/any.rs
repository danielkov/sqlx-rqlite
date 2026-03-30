use crate::error::BoxDynError;
use crate::type_info::DataType;
use crate::{
    Rqlite, RqliteArguments, RqliteColumn, RqliteConnectOptions, RqliteConnection,
    RqliteQueryResult, RqliteRow, RqliteTransactionManager, RqliteTypeInfo,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use futures_util::{stream, TryStreamExt};
use sqlx_core::any::driver::AnyDriver;
use sqlx_core::any::{
    Any, AnyArguments, AnyColumn, AnyConnectOptions, AnyConnectionBackend, AnyQueryResult, AnyRow,
    AnyStatement, AnyTypeInfo, AnyTypeInfoKind, AnyValue, AnyValueKind,
};
use sqlx_core::connection::{ConnectOptions, Connection};
use sqlx_core::database::Database;
use sqlx_core::decode::Decode;
use sqlx_core::describe::Describe;
use sqlx_core::executor::Executor;
use sqlx_core::transaction::TransactionManager;
use sqlx_core::value::Value;
use sqlx_core::Either;
use std::borrow::Cow;

pub const DRIVER: AnyDriver = AnyDriver::without_migrate::<Rqlite>();

pub fn install_rqlite_driver() -> Result<(), BoxDynError> {
    sqlx_core::any::driver::install_drivers(&[DRIVER])
}

impl AnyConnectionBackend for RqliteConnection {
    fn name(&self) -> &str {
        <Rqlite as Database>::NAME
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, sqlx_core::Result<()>> {
        Connection::close(*self)
    }

    fn close_hard(self: Box<Self>) -> BoxFuture<'static, sqlx_core::Result<()>> {
        Connection::close_hard(*self)
    }

    fn ping(&mut self) -> BoxFuture<'_, sqlx_core::Result<()>> {
        Connection::ping(self)
    }

    fn begin(
        &mut self,
        statement: Option<Cow<'static, str>>,
    ) -> BoxFuture<'_, sqlx_core::Result<()>> {
        RqliteTransactionManager::begin(self, statement)
    }

    fn commit(&mut self) -> BoxFuture<'_, sqlx_core::Result<()>> {
        RqliteTransactionManager::commit(self)
    }

    fn rollback(&mut self) -> BoxFuture<'_, sqlx_core::Result<()>> {
        RqliteTransactionManager::rollback(self)
    }

    fn start_rollback(&mut self) {
        RqliteTransactionManager::start_rollback(self)
    }

    fn get_transaction_depth(&self) -> usize {
        RqliteTransactionManager::get_transaction_depth(self)
    }

    fn shrink_buffers(&mut self) {
        Connection::shrink_buffers(self)
    }

    fn flush(&mut self) -> BoxFuture<'_, sqlx_core::Result<()>> {
        Connection::flush(self)
    }

    fn should_flush(&self) -> bool {
        Connection::should_flush(self)
    }

    fn fetch_many<'q>(
        &'q mut self,
        query: &'q str,
        _persistent: bool,
        arguments: Option<AnyArguments<'q>>,
    ) -> BoxStream<'q, sqlx_core::Result<Either<AnyQueryResult, AnyRow>>> {
        let args = match arguments.map(map_arguments).transpose() {
            Ok(args) => args,
            Err(err) => {
                return Box::pin(stream::once(
                    async move { Err(sqlx_core::Error::Encode(err)) },
                ))
            }
        };

        Box::pin(
            Executor::fetch_many(self, (query, args)).and_then(|step| async move {
                match step {
                    Either::Left(result) => Ok(Either::Left(map_result(result))),
                    Either::Right(row) => Ok(Either::Right(map_row(&row)?)),
                }
            }),
        )
    }

    fn fetch_optional<'q>(
        &'q mut self,
        query: &'q str,
        _persistent: bool,
        arguments: Option<AnyArguments<'q>>,
    ) -> BoxFuture<'q, sqlx_core::Result<Option<AnyRow>>> {
        let args = match arguments.map(map_arguments).transpose() {
            Ok(args) => args,
            Err(err) => return Box::pin(async move { Err(sqlx_core::Error::Encode(err)) }),
        };

        Box::pin(async move {
            let row = Executor::fetch_optional(self, (query, args)).await?;

            row.as_ref().map(map_row).transpose()
        })
    }

    fn prepare_with<'c, 'q: 'c>(
        &'c mut self,
        sql: &'q str,
        _parameters: &[AnyTypeInfo],
    ) -> BoxFuture<'c, sqlx_core::Result<AnyStatement<'q>>> {
        Box::pin(async move {
            let statement = Executor::prepare_with(self, sql, &[]).await?;
            AnyStatement::try_from_statement(sql, &statement, statement.column_names.clone())
        })
    }

    fn describe<'q>(&'q mut self, sql: &'q str) -> BoxFuture<'q, sqlx_core::Result<Describe<Any>>> {
        Box::pin(async move { Executor::describe(self, sql).await?.try_into_any() })
    }
}

impl<'a> TryFrom<&'a AnyConnectOptions> for RqliteConnectOptions {
    type Error = sqlx_core::Error;

    fn try_from(opts: &'a AnyConnectOptions) -> Result<Self, Self::Error> {
        RqliteConnectOptions::from_url(&opts.database_url)
    }
}

impl<'a> TryFrom<&'a RqliteTypeInfo> for AnyTypeInfo {
    type Error = sqlx_core::Error;

    fn try_from(type_info: &'a RqliteTypeInfo) -> Result<Self, Self::Error> {
        let kind = match type_info.0 {
            DataType::Null => AnyTypeInfoKind::Null,
            DataType::Bool => AnyTypeInfoKind::Bool,
            DataType::Int => AnyTypeInfoKind::Integer,
            DataType::Int64 => AnyTypeInfoKind::BigInt,
            DataType::Float => AnyTypeInfoKind::Double,
            DataType::Text
            | DataType::Date
            | DataType::Time
            | DataType::Datetime
            | DataType::Numeric => AnyTypeInfoKind::Text,
            DataType::Blob => AnyTypeInfoKind::Blob,
        };

        Ok(AnyTypeInfo { kind })
    }
}

impl<'a> TryFrom<&'a RqliteColumn> for AnyColumn {
    type Error = sqlx_core::Error;

    fn try_from(column: &'a RqliteColumn) -> Result<Self, Self::Error> {
        Ok(AnyColumn {
            ordinal: column.ordinal,
            name: column.name.clone(),
            type_info: AnyTypeInfo::try_from(&column.type_info)?,
        })
    }
}

fn map_arguments(args: AnyArguments<'_>) -> Result<RqliteArguments, BoxDynError> {
    let mut out = RqliteArguments::default();

    for value in args.values.0 {
        match value {
            AnyValueKind::Null(AnyTypeInfoKind::Null)
            | AnyValueKind::Null(AnyTypeInfoKind::Integer) => push_null(&mut out, DataType::Int)?,
            AnyValueKind::Null(AnyTypeInfoKind::Bool) => push_null(&mut out, DataType::Bool)?,
            AnyValueKind::Null(AnyTypeInfoKind::SmallInt) => push_null(&mut out, DataType::Int)?,
            AnyValueKind::Null(AnyTypeInfoKind::BigInt) => push_null(&mut out, DataType::Int64)?,
            AnyValueKind::Null(AnyTypeInfoKind::Real)
            | AnyValueKind::Null(AnyTypeInfoKind::Double) => push_null(&mut out, DataType::Float)?,
            AnyValueKind::Null(AnyTypeInfoKind::Text) => push_null(&mut out, DataType::Text)?,
            AnyValueKind::Null(AnyTypeInfoKind::Blob) => push_null(&mut out, DataType::Blob)?,
            AnyValueKind::Bool(v) => out.add(v)?,
            AnyValueKind::SmallInt(v) => out.add(v)?,
            AnyValueKind::Integer(v) => out.add(v)?,
            AnyValueKind::BigInt(v) => out.add(v)?,
            AnyValueKind::Real(v) => out.add(v)?,
            AnyValueKind::Double(v) => out.add(v)?,
            AnyValueKind::Text(v) => out.add(v.into_owned())?,
            AnyValueKind::Blob(v) => out.add(v.into_owned())?,
            _ => unreachable!("BUG: missing Any argument mapping"),
        }
    }

    Ok(out)
}

fn map_row(row: &RqliteRow) -> Result<AnyRow, sqlx_core::Error> {
    let mut row_out = AnyRow {
        column_names: row.column_names.clone(),
        columns: row
            .columns
            .iter()
            .map(AnyColumn::try_from)
            .collect::<Result<Vec<_>, _>>()?,
        values: Vec::with_capacity(row.values.len()),
    };

    for value in &row.values {
        let declared_kind = AnyTypeInfo::try_from(value.type_info().as_ref())?.kind;
        let value_kind = map_value_kind(value, declared_kind)?;

        row_out.values.push(AnyValue { kind: value_kind });
    }

    Ok(row_out)
}

fn map_result(result: RqliteQueryResult) -> AnyQueryResult {
    AnyQueryResult {
        rows_affected: result.rows_affected(),
        last_insert_id: Some(result.last_insert_rowid()),
    }
}

fn push_null(args: &mut RqliteArguments, data_type: DataType) -> Result<(), BoxDynError> {
    args.values.push(crate::rqlite::Value::Null);
    args.types.push(RqliteTypeInfo(data_type));
    Ok(())
}

fn map_value_kind(
    value: &crate::RqliteValue,
    declared_kind: AnyTypeInfoKind,
) -> Result<AnyValueKind<'static>, sqlx_core::Error> {
    if value.is_null() {
        return Ok(AnyValueKind::Null(declared_kind));
    }

    match value.handle.as_ref() {
        crate::rqlite::Value::Bool(v) => Ok(AnyValueKind::Bool(*v)),
        crate::rqlite::Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                Ok(if let Ok(small) = i16::try_from(integer) {
                    AnyValueKind::SmallInt(small)
                } else if let Ok(int) = i32::try_from(integer) {
                    AnyValueKind::Integer(int)
                } else {
                    AnyValueKind::BigInt(integer)
                })
            } else if let Some(real) = number.as_f64() {
                Ok(AnyValueKind::Double(real))
            } else {
                Err(sqlx_core::Error::AnyDriverError(
                    "rqlite numeric rows could not be represented as Any values".into(),
                ))
            }
        }
        crate::rqlite::Value::String(text) => {
            if matches!(value.type_info().0, DataType::Blob) {
                Ok(AnyValueKind::Blob(
                    decode::<Vec<u8>>(value.as_ref())?.into(),
                ))
            } else {
                Ok(AnyValueKind::Text(text.clone().into()))
            }
        }
        crate::rqlite::Value::Array(_) if matches!(value.type_info().0, DataType::Blob) => Ok(
            AnyValueKind::Blob(decode::<Vec<u8>>(value.as_ref())?.into()),
        ),
        _ => Err(sqlx_core::Error::AnyDriverError(
            format!("unsupported rqlite Any row value: {:?}", value.handle).into(),
        )),
    }
}

fn decode<'r, T>(value: crate::RqliteValueRef<'r>) -> Result<T, sqlx_core::Error>
where
    T: Decode<'r, Rqlite>,
{
    T::decode(value).map_err(sqlx_core::Error::decode)
}
