use sqlx::{query, query_scalar, Acquire};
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
