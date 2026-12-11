# pg-testdb

Throwaway PostgreSQL databases for tests: every test gets an empty database
of its own, with no shared server to set up and nothing left behind.

The first `TestDb` a test process asks for starts a PostgreSQL cluster of its
own: `initdb` into a temporary directory, with the server listening only on a
Unix socket in that directory, so no TCP port is involved and test runs don't
collide. Every `TestDb` is a new database in that cluster, dropped in the
background when the `TestDb` is. When the test process exits, a supervisor
stops the server and removes the directory.

## Usage

```toml
[dev-dependencies]
pg-testdb = "0.1"
```

```rust,no_run
use pg_testdb::TestDb;
use tokio_postgres::NoTls;

#[tokio::test]
async fn stores_users() -> anyhow::Result<()> {
    let db = TestDb::new().await?;
    let (client, connection) = tokio_postgres::connect(&db.url(), NoTls).await?;
    tokio::spawn(connection);
    client.batch_execute("CREATE TABLE users (name text)").await?;
    Ok(())
}
```

`TestDb::url` is a `postgresql://` URL, which libpq, `tokio-postgres`,
`sqlx` and others take.

### Migrated databases

Rather than migrating a database in every test, `TestDb::migrated` migrates
one template database once per test process and gives each test a copy of it,
which PostgreSQL makes quickly:

```rust,no_run
use pg_testdb::TestDb;
use tokio_postgres::NoTls;

async fn migrated_db() -> anyhow::Result<TestDb> {
    TestDb::migrated("app", |url| async move {
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        tokio::spawn(connection);
        client.batch_execute("CREATE TABLE users (name text)").await?;
        Ok(())
    })
    .await
}
```

Every call with the same template name must set up the same database. The
migration should close its connections before it returns; any it leaves are
terminated.

## Requirements

- A Unix: Linux or macOS.
- PostgreSQL's server programs, `initdb` and `postgres`, on `PATH` or in
  `/usr/lib/postgresql/<version>/bin`, where Debian and Ubuntu put them. For
  example `brew install postgresql@18` or `apt install postgresql`.

Run as root, as in many containers, the cluster runs as the `postgres` user,
since PostgreSQL refuses to run as root.

The cluster is tuned for speed over durability (`fsync=off` and the like)
and allows 300 connections. On start, it raises the process's soft limit on
open files, which macOS sets to 256, to make room for them.

## Compared to pgtemp

[pgtemp](https://crates.io/crates/pgtemp) also runs PostgreSQL from a
temporary directory, but starts a server for every `PgTempDB`: `initdb` and
startup, typically around a second, for each test. pg-testdb starts one
server per test process and gives each test a database in it, which takes
milliseconds, and with `TestDb::migrated` migrations run once per process
rather than once per test. It listens on a Unix socket rather than a TCP
port, and its server is stopped and removed when the test process exits,
even if the process is killed.

pgtemp is the one to pick for a server per test, for tests that change
server-wide state such as roles or `ALTER SYSTEM`; for a synchronous API; for
configuring the server's port, user, settings and the like; or for its CLI,
which serves tests in other languages.

Under cargo-nextest, which runs each test in a process of its own, pg-testdb
too starts a server per test.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in this crate by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
