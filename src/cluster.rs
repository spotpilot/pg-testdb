use std::{
    env,
    fs::{self, File},
    os::unix::{
        fs::{FileExt, MetadataExt, chown},
        process::CommandExt as _,
    },
    path::{Path, PathBuf},
    process::{Child, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use tokio::{
    process::Command,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    time::{Instant, sleep},
};
use tokio_postgres::{Client, Config, NoTls};

use crate::ident;

const USER: &str = "postgres";
const PORT: u16 = 5432;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);
/// Enough for `max_connections` and then some. macOS refuses more than
/// `kern.maxfilesperproc`, whatever the hard limit.
const OPEN_FILES: libc::rlim_t = 10_240;

/// A running PostgreSQL cluster, for the rest of the process.
#[derive(Debug)]
pub(crate) struct Cluster {
    socket_dir: PathBuf,
    socket_dir_param: String,
    /// Owns the writer of the supervisor's stdin, which must stay open until
    /// the process exits.
    _supervisor: Child,
    janitor: UnboundedSender<String>,
}

impl Cluster {
    pub(crate) async fn start() -> Result<Self> {
        raise_open_files_limit();
        let bin_dir = bin_dir()?;
        let bin = |name: &str| bin_dir.as_ref().map_or(name.into(), |dir| dir.join(name));
        let dir = tempfile::Builder::new()
            .prefix("pgtest-")
            .tempdir()
            .context("creating the cluster's directory")?;
        let socket_dir = dir.path().to_path_buf();
        let Some(socket_dir_param) = socket_dir
            .to_str()
            .map(|dir| urlencoding::encode(dir).into_owned())
        else {
            bail!("{} is not UTF-8", socket_dir.display());
        };
        let data_dir = socket_dir.join("data");
        let server_user = server_user(&socket_dir).await?;
        if let Some(ServerUser { uid, gid }) = server_user {
            chown(&socket_dir, Some(uid), Some(gid))?;
        }
        // PostgreSQL's output, readable after the files are gone.
        let log = tempfile::tempfile()?;

        let mut initdb = Command::new(bin("initdb"));
        initdb
            .arg("--pgdata")
            .arg(&data_dir)
            .args(["--username", USER, "--auth", "trust"])
            .args(["--encoding", "UTF8", "--locale", "C", "--no-sync"])
            .current_dir(&socket_dir)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log.try_clone()?);
        if let Some(ServerUser { uid, gid }) = server_user {
            initdb.uid(uid).gid(gid);
        }
        let status = initdb
            .status()
            .await
            .context("running initdb, which is in PostgreSQL's server package")?;
        if !status.success() {
            bail!("initdb failed with {status}:\n{}", read(&log));
        }

        let mut supervisor = std::process::Command::new("/bin/sh");
        supervisor
            .arg("-c")
            .arg(include_str!("supervise.sh"))
            .arg("supervise")
            .arg(&socket_dir)
            .arg(bin("postgres"))
            .arg("-D")
            .arg(&data_dir)
            .arg("-k")
            .arg(&socket_dir)
            .args(["-p", &PORT.to_string()])
            .args(["-c", "listen_addresses="])
            // Durability is pointless for throwaway data.
            // https://www.postgresql.org/docs/current/non-durability.html
            .args(["-c", "fsync=off"])
            .args(["-c", "synchronous_commit=off"])
            .args(["-c", "full_page_writes=off"])
            .args(["-c", "autovacuum=off"])
            // Tests run in parallel, each with a connection pool.
            .args(["-c", "max_connections=300"])
            // Rather than in /dev/shm, which containers keep small (64 MB).
            .args(["-c", "dynamic_shared_memory_type=mmap"])
            .current_dir(&socket_dir)
            .stdin(Stdio::piped())
            .stdout(log.try_clone()?)
            .stderr(log.try_clone()?)
            // Keep a terminal's Ctrl-C from the server, which shuts down when
            // the test process exits anyway.
            .process_group(0);
        if let Some(ServerUser { uid, gid }) = server_user {
            supervisor.uid(uid).gid(gid);
        }
        let mut supervisor = supervisor
            .spawn()
            .context("running the server's supervisor with /bin/sh")?;
        // The supervisor removes the directory now.
        let _ = dir.keep();

        let config = config(&socket_dir, "postgres");
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        loop {
            if let Some(status) = supervisor.try_wait()? {
                bail!(
                    "PostgreSQL exited during startup ({status}):\n{}",
                    read(&log)
                );
            }
            match config.connect(NoTls).await {
                Ok(_) => break,
                Err(err) if Instant::now() > deadline => {
                    bail!(
                        "PostgreSQL did not accept connections within {STARTUP_TIMEOUT:?}: {err}\n{}",
                        read(&log)
                    );
                }
                Err(_) => sleep(Duration::from_millis(20)).await,
            }
        }

        let (janitor, dropped) = unbounded_channel();
        std::thread::Builder::new()
            .name("testdb-janitor".into())
            .spawn(move || drop_databases(config, dropped))?;

        Ok(Self {
            socket_dir,
            socket_dir_param,
            _supervisor: supervisor,
            janitor,
        })
    }

    pub(crate) async fn connect(&self, dbname: &str) -> Result<Client> {
        connect(&config(&self.socket_dir, dbname)).await
    }

    pub(crate) fn url(&self, dbname: &str) -> String {
        format!(
            "postgresql:///{}?host={}&port={PORT}&user={USER}",
            urlencoding::encode(dbname),
            self.socket_dir_param,
        )
    }

    pub(crate) fn drop_database(&self, name: String) {
        // Only fails once the process is exiting, which removes all databases.
        let _ = self.janitor.send(name);
    }
}

fn config(socket_dir: &Path, dbname: &str) -> Config {
    let mut config = Config::new();
    config
        .host_path(socket_dir)
        .port(PORT)
        .user(USER)
        .dbname(dbname);
    config
}

async fn connect(config: &Config) -> Result<Client> {
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// Drops databases as their [`crate::TestDb`]s are dropped, on a thread of
/// its own so that tests don't wait for it.
fn drop_databases(config: Config, mut dropped: UnboundedReceiver<String>) {
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    runtime.block_on(async {
        let mut client: Option<Client> = None;
        while let Some(name) = dropped.recv().await {
            if client.as_ref().is_none_or(Client::is_closed) {
                client = connect(&config).await.ok();
            }
            if let Some(client) = &client {
                let _ = client
                    .batch_execute(&format!(
                        "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                        ident(&name)
                    ))
                    .await;
            }
        }
    });
}

/// Raises the process's soft limit on open files towards the hard one. macOS
/// starts processes at 256, which parallel tests with a pool each run out of.
fn raise_open_files_limit() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid `rlimit` for the duration of both calls.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
            return;
        }
        let wanted = limit.rlim_max.min(OPEN_FILES);
        if wanted > limit.rlim_cur {
            limit.rlim_cur = wanted;
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
    }
}

/// The directory to run `initdb` and `postgres` from, or `None` for `PATH`.
fn bin_dir() -> Result<Option<PathBuf>> {
    let on_path = env::var_os("PATH")
        .is_some_and(|path| env::split_paths(&path).any(|dir| dir.join("initdb").is_file()));
    if on_path {
        return Ok(None);
    }
    // Debian keeps them out of PATH, in a directory per major version.
    let newest = fs::read_dir("/usr/lib/postgresql")
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let version: u32 = entry.file_name().to_str()?.parse().ok()?;
            let bin = entry.path().join("bin");
            bin.join("initdb").is_file().then_some((version, bin))
        })
        .max();
    match newest {
        Some((_, bin)) => Ok(Some(bin)),
        None => bail!("PostgreSQL's initdb is neither on PATH nor in /usr/lib/postgresql/*/bin"),
    }
}

#[derive(Debug, Clone, Copy)]
struct ServerUser {
    uid: u32,
    gid: u32,
}

/// The user to run PostgreSQL as, if not the current one: PostgreSQL won't
/// run as root. `dir` is a directory the current user has just created.
async fn server_user(dir: &Path) -> Result<Option<ServerUser>> {
    if fs::metadata(dir)?.uid() != 0 {
        return Ok(None);
    }
    let id = |flag: &'static str| async move {
        let output = Command::new("id").args([flag, USER]).output().await?;
        if !output.status.success() {
            bail!(
                "running as root, and PostgreSQL won't, but there is no {USER} user to run it as: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(String::from_utf8(output.stdout)?.trim().parse::<u32>()?)
    };
    Ok(Some(ServerUser {
        uid: id("-u").await?,
        gid: id("-g").await?,
    }))
}

fn read(log: &File) -> String {
    let mut contents = vec![0; log.metadata().map_or(0, |metadata| metadata.len() as usize)];
    match log.read_exact_at(&mut contents, 0) {
        Ok(()) => String::from_utf8_lossy(&contents).into_owned(),
        Err(err) => format!("(reading PostgreSQL's output failed: {err})"),
    }
}
