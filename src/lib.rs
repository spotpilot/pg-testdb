#![doc = include_str!("../README.md")]

#[cfg(not(unix))]
compile_error!("pg-testdb supports only Unix: Linux and macOS");

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::{Context, Result, anyhow};
use tokio::sync::OnceCell;

use cluster::Cluster;

mod cluster;

static CLUSTER: OnceCell<Result<Cluster, String>> = OnceCell::const_new();

type Templates = HashMap<&'static str, Arc<OnceCell<Result<String, String>>>>;

static TEMPLATES: LazyLock<Mutex<Templates>> = LazyLock::new(Default::default);

async fn cluster() -> Result<&'static Cluster> {
    CLUSTER
        .get_or_init(|| async { Cluster::start().await.map_err(|err| format!("{err:#}")) })
        .await
        .as_ref()
        .map_err(|err| anyhow!("starting the test PostgreSQL cluster failed: {err}"))
}

/// A database of its own for one test. Dropping it drops the database, in
/// the background.
#[derive(Debug)]
pub struct TestDb {
    cluster: &'static Cluster,
    name: String,
}

impl TestDb {
    /// An empty database.
    pub async fn new() -> Result<Self> {
        Self::create(cluster().await?, "template1").await
    }

    /// A copy of the database `migrate` sets up, given its URL. `migrate`
    /// runs once per test process and `template`: later calls with the same
    /// `template` copy the result, and so must set up the same database.
    pub async fn migrated<F, Fut>(template: &'static str, migrate: F) -> Result<Self>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let cluster = cluster().await?;
        let cell = TEMPLATES
            .lock()
            .unwrap()
            .entry(template)
            .or_default()
            .clone();
        let name = cell
            .get_or_init(|| async {
                create_template(cluster, template, migrate)
                    .await
                    .map_err(|err| format!("{err:#}"))
            })
            .await
            .as_ref()
            .map_err(|err| anyhow!("setting up template database {template:?} failed: {err}"))?;
        Self::create(cluster, name).await
    }

    async fn create(cluster: &'static Cluster, template: &str) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let name = format!("test_{}", NEXT.fetch_add(1, Ordering::Relaxed));
        cluster
            .connect("postgres")
            .await?
            .batch_execute(&format!(
                "CREATE DATABASE {} TEMPLATE {}",
                ident(&name),
                ident(template)
            ))
            .await
            .with_context(|| format!("creating database {name}"))?;
        Ok(Self { cluster, name })
    }

    /// The database's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// A `postgresql://` URL for the database, which `tokio-postgres` and
    /// libpq also take as a connection string.
    pub fn url(&self) -> String {
        self.cluster.url(&self.name)
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        self.cluster.drop_database(std::mem::take(&mut self.name));
    }
}

async fn create_template<F, Fut>(cluster: &Cluster, template: &str, migrate: F) -> Result<String>
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let name = format!("template_{template}");
    let admin = cluster.connect("postgres").await?;
    admin
        .batch_execute(&format!("CREATE DATABASE {}", ident(&name)))
        .await
        .with_context(|| format!("creating database {name}"))?;
    migrate(cluster.url(&name)).await?;
    // CREATE DATABASE refuses to copy a database that has sessions, and
    // pools close theirs in the background after they are dropped.
    admin
        .batch_execute(&format!(
            "ALTER DATABASE {} WITH ALLOW_CONNECTIONS false",
            ident(&name)
        ))
        .await?;
    admin
        .execute(
            "SELECT pg_terminate_backend(pid, 30000) FROM pg_stat_activity WHERE datname = $1",
            &[&name],
        )
        .await?;
    Ok(name)
}

/// `name` as a quoted SQL identifier.
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests;
