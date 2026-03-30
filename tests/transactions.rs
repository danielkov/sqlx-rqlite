use sqlx::Either;
use sqlx::{query, query_scalar, Acquire, Column, ConnectOptions, Executor, Row, Statement};
use sqlx_rqlite::RqlitePoolOptions;

fn test_database_url() -> String {
    std::env::var("RQLITE_TEST_URL").unwrap_or_else(|_| "rqlite://127.0.0.1:14001".to_owned())
}

async fn reset_table(pool: &sqlx_rqlite::RqlitePool) -> sqlx::Result<()> {
    query(
        "CREATE TABLE IF NOT EXISTS _sqlx_rqlite_transactions_test (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        )",
    )
    .execute(pool)
    .await?;

    query("DELETE FROM _sqlx_rqlite_transactions_test")
        .execute(pool)
        .await?;

    Ok(())
}

#[tokio::test]
#[ignore = "requires a running rqlite node"]
async fn transaction_reads_its_own_writes_and_rolls_back() -> sqlx::Result<()> {
    let pool = RqlitePoolOptions::new()
        .max_connections(1)
        .connect(&test_database_url())
        .await?;

    reset_table(&pool).await?;

    let mut tx = pool.begin().await?;
    query("INSERT INTO _sqlx_rqlite_transactions_test (id, name) VALUES (?, ?)")
        .bind(1_i64)
        .bind("outer")
        .execute(&mut *tx)
        .await?;

    let count: i64 = query_scalar("SELECT COUNT(*) FROM _sqlx_rqlite_transactions_test")
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(count, 1);

    tx.rollback().await?;

    let count: i64 = query_scalar("SELECT COUNT(*) FROM _sqlx_rqlite_transactions_test")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 0);

    Ok(())
}

#[tokio::test]
#[ignore = "requires a running rqlite node"]
async fn nested_rollback_restores_outer_transaction_state() -> sqlx::Result<()> {
    let pool = RqlitePoolOptions::new()
        .max_connections(1)
        .connect(&test_database_url())
        .await?;

    reset_table(&pool).await?;

    let mut tx = pool.begin().await?;
    query("INSERT INTO _sqlx_rqlite_transactions_test (id, name) VALUES (?, ?)")
        .bind(1_i64)
        .bind("outer")
        .execute(&mut *tx)
        .await?;

    {
        let mut nested = tx.begin().await?;
        query("INSERT INTO _sqlx_rqlite_transactions_test (id, name) VALUES (?, ?)")
            .bind(2_i64)
            .bind("inner")
            .execute(&mut *nested)
            .await?;

        let count: i64 = query_scalar("SELECT COUNT(*) FROM _sqlx_rqlite_transactions_test")
            .fetch_one(&mut *nested)
            .await?;
        assert_eq!(count, 2);

        nested.rollback().await?;
    }

    let count: i64 = query_scalar("SELECT COUNT(*) FROM _sqlx_rqlite_transactions_test")
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(count, 1);

    tx.commit().await?;

    let count: i64 = query_scalar("SELECT COUNT(*) FROM _sqlx_rqlite_transactions_test")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 1);

    Ok(())
}

#[tokio::test]
#[ignore = "requires a running rqlite node"]
async fn describe_and_prepare_report_parameter_count_and_columns() -> sqlx::Result<()> {
    let pool = RqlitePoolOptions::new()
        .max_connections(1)
        .connect(&test_database_url())
        .await?;

    reset_table(&pool).await?;

    let options = test_database_url().parse::<sqlx_rqlite::RqliteConnectOptions>()?;
    let mut conn = options.connect().await?;

    let describe = Executor::describe(
        &mut conn,
        "SELECT id, name FROM _sqlx_rqlite_transactions_test WHERE name = ?",
    )
    .await?;
    assert_eq!(describe.columns().len(), 2);
    assert_eq!(describe.column(0).name(), "id");
    assert_eq!(describe.column(1).name(), "name");
    assert_eq!(
        describe.parameters().and_then(|p| match p {
            Either::Right(count) => Some(count),
            Either::Left(_) => None,
        }),
        Some(1)
    );

    let statement = Executor::prepare(
        &mut conn,
        "SELECT id FROM _sqlx_rqlite_transactions_test WHERE id = ?1 OR name = :name",
    )
    .await?;
    assert_eq!(statement.columns().len(), 1);
    assert_eq!(
        statement.parameters().and_then(|p| match p {
            Either::Right(count) => Some(count),
            Either::Left(_) => None,
        }),
        Some(2)
    );

    Ok(())
}

#[tokio::test]
#[ignore = "requires a running rqlite node"]
async fn blob_round_trip_works_for_native_and_any() -> sqlx::Result<()> {
    let pool = RqlitePoolOptions::new()
        .max_connections(1)
        .connect(&test_database_url())
        .await?;

    query(
        "CREATE TABLE IF NOT EXISTS _sqlx_rqlite_blob_test (
            id INTEGER PRIMARY KEY,
            data BLOB NOT NULL
        )",
    )
    .execute(&pool)
    .await?;

    query("DELETE FROM _sqlx_rqlite_blob_test")
        .execute(&pool)
        .await?;

    let expected = vec![0, 1, 2, 0xfe, 0xff];

    query("INSERT INTO _sqlx_rqlite_blob_test (id, data) VALUES (?, ?)")
        .bind(1_i64)
        .bind(expected.clone())
        .execute(&pool)
        .await?;

    let native: Vec<u8> = query_scalar("SELECT data FROM _sqlx_rqlite_blob_test WHERE id = ?")
        .bind(1_i64)
        .fetch_one(&pool)
        .await?;
    assert_eq!(native, expected);

    sqlx::any::install_drivers(&[sqlx_rqlite::any::DRIVER]).expect("install Any drivers");
    let any_pool = sqlx::AnyPool::connect(&test_database_url()).await?;
    let any_row = query("SELECT data FROM _sqlx_rqlite_blob_test WHERE id = ?")
        .bind(1_i64)
        .fetch_one(&any_pool)
        .await?;
    let any_blob: Vec<u8> = any_row.try_get(0)?;
    assert_eq!(any_blob, expected);

    Ok(())
}
