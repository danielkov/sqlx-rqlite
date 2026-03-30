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
        let sql = query.sql();
        let arguments = query.take_arguments();
        //let persistent = query.persistent() && arguments.is_some();

        //let args = Vec::with_capacity(arguments.len());

        Box::pin(try_stream! {
          let arguments = match arguments {
            Ok(Some(arguments)) => arguments.values,
            Ok(None) => vec![],
            Err(err) => Err(Error::Encode(err))?,
          };

          let cursor = self.inner.execute(sql, arguments).await;
          match cursor {
            Ok(mut cursor)=> {
              //println!("{}:({})",file!(),line!());

              let rows_affected = cursor.rows_affected().max(0) as u64;
              let last_insert_rowid = cursor.last_row_id().unwrap_or_default() as i64;
              let query_result = Either::Left(RqliteQueryResult {
                changes: rows_affected,
                last_insert_rowid,
              });
              r#yield!(query_result);

              let description = cursor.description().to_vec();
              let mut columns = Vec::with_capacity(description.len());
              let mut column_names = HashMap::with_capacity(description.len());

              for (ordinal, (name, ty)) in description.iter().enumerate() {
                let name = UStr::new(name.as_str());
                columns.push(RqliteColumn {
                  name: name.clone(),
                  ordinal,
                  type_info: map_type_info(*ty),
                });
                column_names.insert(name, ordinal);
              }

              let columns = Arc::new(columns);
              let column_names = Arc::new(column_names);

              while let Some(row) = cursor.next_row() {
                let size = row.column_count();
                let mut values = Vec::with_capacity(size);
                  for (i,value) in row.row.into_iter().enumerate() {
                    let type_info = columns
                      .get(i)
                      .map(|column| column.type_info.clone())
                      .unwrap_or(RqliteTypeInfo(DataType::Null));
                    values.push(RqliteValue::new(value, type_info));
                  }
                  let row=Either::Right(RqliteRow {
                    values: values.into_boxed_slice(),
                    columns: Arc::clone(&columns),
                    column_names : Arc::clone(&column_names),
                  });
                  r#yield!(row);
              }
              Ok(())
            }
            Err(err)=> {
              Err(RqliteError{
                inner: err,
              }.into())
            }
          }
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
