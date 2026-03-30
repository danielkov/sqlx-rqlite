use crate::connect::Connection;
use crate::error::RqliteError;
use crate::row::Row;
use crate::types::{parse_vec_types, Type};
use serde::Deserialize;
use serde_json::{self, json};

#[derive(Clone, Debug)]
pub struct Statement {
    pub query: String,
    pub params: Vec<serde_json::Value>,
}

impl Statement {
    pub fn new(query: impl Into<String>, params: Vec<serde_json::Value>) -> Self {
        Self {
            query: query.into(),
            params,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct StatementResult {
    pub error: Option<String>,
    pub columns: Option<Vec<String>>,
    #[serde(default)]
    #[serde(deserialize_with = "parse_vec_types")]
    pub types: Option<Vec<Type>>,
    pub values: Option<Vec<Vec<serde_json::Value>>>,
    pub rows_affected: Option<usize>,
    pub last_insert_id: Option<usize>,
}

/// Cursor
/// Holds all info when executing a command
#[derive(Debug)]
pub struct Cursor<'a> {
    /// Connection object
    connection: &'a mut Connection,
    //messages: Vec<String>,
    /// Last row in table
    lastrowid: Option<usize>,
    /// column and type
    description: Vec<(String, Type)>,
    /// Number of row read
    rownumber: usize,
    /// Number of rows affected/got from query
    rowcount: isize,
    //arraysize: isize,
    /// Rows result
    rows: Vec<Vec<serde_json::Value>>,
    //_column_type_cache: Option<String>
}

#[derive(Deserialize)]
pub(crate) struct QueryResult {
    pub(crate) results: Option<Vec<ResultMap>>,
}

type ResultMap = StatementResult;

pub(crate) fn statement_payload(statements: &[Statement]) -> serde_json::Value {
    let mut payload = Vec::with_capacity(statements.len());

    for statement in statements {
        if statement.params.is_empty() {
            payload.push(json!(statement.query));
        } else {
            let mut entry = Vec::with_capacity(statement.params.len() + 1);
            entry.push(serde_json::Value::String(statement.query.clone()));
            entry.extend(statement.params.iter().cloned());
            payload.push(serde_json::Value::Array(entry));
        }
    }

    serde_json::Value::Array(payload)
}

impl<'l> Cursor<'l> {
    /// Create a new cursor
    /// Multiple cursor can be created for same connection
    /// Every query deletes last queries data
    pub(crate) fn new<'a>(connection: &'a mut Connection) -> Cursor<'a> {
        Cursor {
            connection,
            //messages: Vec::new(),
            lastrowid: None,
            description: Vec::new(),
            rownumber: 0,
            rowcount: -1,
            //arraysize: 1,
            rows: Vec::new(),
            //_column_type_cache: None
        }
    }

    /// Execute sql query
    /// ```
    /// let mut conn = ConnectOptions::new("127.0.0.1", 4001)
    /// .connect().await?;
    /// let cur = conn.cursor();
    /// cur.execute("SELECT * FROM foo", par!()).await?;
    /// ```
    ///
    /// Returns RqliteError on error to handle exception explicitly
    pub async fn execute(
        &mut self,
        query: &str,
        params: Vec<serde_json::Value>,
    ) -> Result<(), Box<RqliteError>> {
        let results = self
            .connection
            .execute_batch(
                &[Statement::new(query, params)],
                !(query.starts_with("SELECT ") || query.starts_with("PRAGMA ")),
            )
            .await?;
        let mut rows_affected: isize = -1;
        self.description.clear();
        self.rows.clear();
        self.lastrowid = None;

        match results.into_iter().next() {
            Some(item) => {
                if let Some(error) = item.error {
                    return Err(Box::new(RqliteError::SqlError(error)));
                }

                rows_affected = item.rows_affected.unwrap_or_default() as isize;

                if let Some(fields) = item.columns {
                    let types = item.types.unwrap_or_else(|| vec![Type::Null; fields.len()]);

                    for (field, ty) in fields.into_iter().zip(types.into_iter()) {
                        self.description.push((field, ty));
                    }

                    if let Some(values) = item.values {
                        self.rows = values;
                    }
                } else if query.starts_with("INSERT ") {
                    self.lastrowid = item.last_insert_id;
                }
            }
            None => {}
        }

        self.rownumber = 0;
        if query.starts_with("INSERT ")
            || query.starts_with("UPDATE ")
            || query.starts_with("DELETE ")
        {
            self.rowcount = rows_affected;
        } else {
            self.rowcount = self.rows.len() as isize;
        }
        Ok(())
    }

    /// Return number of rows read
    pub fn rows_read(&self) -> usize {
        self.rownumber
    }

    /// Returns number of rows affected/got from query
    /// -1 is returned if no query is done yet
    pub fn rows_affected(&self) -> isize {
        self.rowcount
    }

    /// Returns a slice of column and type tuples
    /// Empty slice returned when no select request is made
    pub fn description<'a>(&'a self) -> &'a [(String, Type)] {
        &self.description
    }

    /// Returns last row id
    /// Valid only for insert query
    pub fn last_row_id(&self) -> Option<usize> {
        self.lastrowid.clone()
    }

    /// Get next row
    /// ```
    /// let mut conn = ConnectOptions::new("127.0.0.1", 4001)
    /// .connect().await?;
    /// let cur = conn.cursor();
    /// cur.execute("SELECT * FROM foo", par!())?;
    /// let mut i: i32;
    /// let mut str: String;
    /// while let Some(row) = cur.next_row() {
    ///     i   = row.get(0)?;
    ///     str = row.get(1)?;
    ///     println!("{} | {}", i, str);
    /// }
    /// // 0 | fiona
    /// // 1 | diego
    /// ```
    ///
    pub fn next_row(&mut self) -> Option<Row> {
        if self.rows.len() == 0 {
            return None;
        }
        self.rownumber += 1;
        Some(Row::new(self.rows.remove(0)))
    }
}
