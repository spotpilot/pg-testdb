use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use anyhow::bail;
use tokio::{task::JoinSet, time::sleep};
use tokio_postgres::{Client, NoTls};

use super::*;

async fn client(db: &TestDb) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(&db.url(), NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

async fn tables(db: &TestDb) -> Result<Vec<String>> {
    let rows = client(db)
        .await?
        .query(
            "SELECT tablename::text FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
            &[],
        )
        .await?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

#[tokio::test]
async fn databases_are_separate() -> Result<()> {
    let (a, b) = (TestDb::new().await?, TestDb::new().await?);
    assert_ne!(a.name(), b.name());
    client(&a).await?.batch_execute("CREATE TABLE a ()").await?;
    assert_eq!(tables(&a).await?, ["a"]);
    assert!(tables(&b).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn migrated_databases_copy_one_migration() -> Result<()> {
    static MIGRATIONS: AtomicUsize = AtomicUsize::new(0);
    let migrated = || {
        TestDb::migrated("copies", |url| async move {
            MIGRATIONS.fetch_add(1, Ordering::SeqCst);
            let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
            tokio::spawn(connection);
            client.batch_execute("CREATE TABLE migrated ()").await?;
            Ok(())
        })
    };
    let mut copies = JoinSet::new();
    for _ in 0..8 {
        copies.spawn(migrated());
    }
    while let Some(copy) = copies.join_next().await {
        let copy = copy??;
        assert_eq!(tables(&copy).await?, ["migrated"]);
        client(&copy)
            .await?
            .batch_execute("CREATE TABLE own ()")
            .await?;
    }
    assert_eq!(tables(&migrated().await?).await?, ["migrated"]);
    assert_eq!(MIGRATIONS.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn failed_migrations_fail_every_copy() -> Result<()> {
    let failing = || TestDb::migrated("failing", |_| async { bail!("broken migration") });
    for _ in 0..2 {
        let err = failing().await.unwrap_err();
        assert!(format!("{err:#}").contains("broken migration"), "{err:#}");
    }
    Ok(())
}

#[tokio::test]
async fn dropping_drops_the_database() -> Result<()> {
    let db = TestDb::new().await?;
    let name = db.name().to_owned();
    let other = TestDb::new().await?;
    let other = client(&other).await?;
    drop(db);
    for _ in 0..500 {
        let rows = other
            .query("SELECT 1 FROM pg_database WHERE datname = $1", &[&name])
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        sleep(Duration::from_millis(10)).await;
    }
    bail!("{name} was not dropped");
}

#[tokio::test]
async fn databases_are_utf8_with_the_c_locale() -> Result<()> {
    let db = TestDb::new().await?;
    let row = client(&db)
        .await?
        .query_one(
            "SELECT pg_encoding_to_char(encoding), datcollate::text FROM pg_database WHERE datname = current_database()",
            &[],
        )
        .await?;
    assert_eq!(row.get::<_, &str>(0), "UTF8");
    assert_eq!(row.get::<_, &str>(1), "C");
    Ok(())
}

/// More open files than macOS's default limit of 256, yet within
/// `max_connections` even if all tests hold their pools at once.
#[test]
fn many_tests_at_once() {
    let threads: Vec<_> = (0..32)
        .map(|_| {
            std::thread::spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let db = TestDb::new().await?;
                        let pool = clients(&db, 4).await?;
                        for client in &pool {
                            client.batch_execute("SELECT 1").await?;
                        }
                        anyhow::Ok(())
                    })
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap().unwrap();
    }
}

async fn clients(db: &TestDb, count: usize) -> Result<Vec<Client>> {
    let mut clients = Vec::new();
    for _ in 0..count {
        clients.push(client(db).await?);
    }
    Ok(clients)
}
