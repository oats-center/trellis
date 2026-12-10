//! Shared `TestPostgres` cluster harness (one PostgreSQL cluster per test binary,
//! one isolated database per test, plus a two-pool concurrency barrier helper).

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::sync::Barrier;

use crate::{ManagedPostgresOptions, ManagedPostgresServer, PostgresDistribution};

struct SharedCluster {
    server: ManagedPostgresServer,
    _tempdir: tempfile::TempDir,
}

static CLUSTER: OnceLock<Mutex<Option<SharedCluster>>> = OnceLock::new();

extern "C" fn stop_shared_cluster_on_exit() {
    if let Some(cell) = CLUSTER.get() {
        if let Ok(mut guard) = cell.lock() {
            if let Some(mut cluster) = guard.take() {
                let _ = cluster.server.stop();
            }
        }
    }
}

fn ensure_shared_cluster_port() -> (u16, String) {
    let cell = CLUSTER.get_or_init(|| {
        // SAFETY: `stop_shared_cluster_on_exit` is a plain C-ABI function that
        // tears down the shared child PostgreSQL process when the test binary exits.
        unsafe {
            libc::atexit(stop_shared_cluster_on_exit);
        }
        Mutex::new(None)
    });
    let mut guard = cell.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        // Spawn on a dedicated parked OS thread so Linux PR_SET_PDEATHSIG
        // stays bound to a thread that lives for the entire test binary rather
        // than the first #[tokio::test] worker thread.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("trellis-test-pg-owner".to_string())
            .spawn(move || {
                let tempdir = tempfile::Builder::new()
                    .prefix("trellis-test-pg-")
                    .tempdir()
                    .expect("create temporary PostgreSQL cluster directory");
                let dist = PostgresDistribution::ensure_default()
                    .expect("resolve pinned PostgreSQL distribution for tests");
                let data_dir = tempdir.path().join("data");
                let log_file = tempdir.path().join("postgres.log");
                let mut opts = ManagedPostgresOptions::ephemeral(data_dir, log_file);
                opts.max_connections = 300;
                let server = ManagedPostgresServer::start(dist, opts)
                    .expect("start shared TestPostgres cluster");
                let _ = tx.send(SharedCluster {
                    server,
                    _tempdir: tempdir,
                });
                loop {
                    std::thread::park();
                }
            })
            .expect("spawn TestPostgres owner thread");
        let cluster = rx
            .recv()
            .expect("receive started TestPostgres cluster from owner thread");
        *guard = Some(cluster);
    }
    let cluster = guard.as_ref().expect("cluster initialized");
    (cluster.server.port(), cluster.server.user().to_string())
}

/// An isolated PostgreSQL database inside the test binary's shared cluster.
#[derive(Debug)]
pub struct TestPostgres {
    admin_url: String,
    db_name: String,
    url: String,
    pool: PgPool,
}

impl TestPostgres {
    /// Creates a brand-new empty database inside the shared test cluster and
    /// opens a `PgPool` connected to it.
    pub async fn new() -> Self {
        let (port, user) = ensure_shared_cluster_port();
        let admin_url = format!("postgres://{user}@127.0.0.1:{port}/postgres");
        let db_name = format!("t_{}", ulid::Ulid::generate().to_string().to_lowercase());

        let admin_pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&admin_url)
            .await
            .expect("connect to TestPostgres admin database");
        let create_sql = format!(r#"CREATE DATABASE "{db_name}""#);
        sqlx::query(sqlx::AssertSqlSafe(create_sql))
            .execute(&admin_pool)
            .await
            .expect("create isolated test database");
        admin_pool.close().await;

        let url = format!("postgres://{user}@127.0.0.1:{port}/{db_name}");
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&url)
            .await
            .expect("connect to isolated test database");

        Self {
            admin_url,
            db_name,
            url,
            pool,
        }
    }

    /// Connection URL for this isolated test database.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Database name inside the shared cluster.
    #[must_use]
    pub fn db_name(&self) -> &str {
        &self.db_name
    }

    /// Primary `PgPool` connected to this test database.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Opens an additional independent `PgPool` pointing at this same database
    /// (for simulating two active-active replicas racing on one database).
    pub async fn second_pool(&self) -> PgPool {
        PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&self.url)
            .await
            .expect("connect second pool to isolated test database")
    }

    /// Creates a two-pool concurrency helper synchronized by a [`Barrier`].
    pub async fn two_pool_race(&self) -> TwoPoolRace {
        TwoPoolRace {
            pool_a: self.pool.clone(),
            pool_b: self.second_pool().await,
            barrier: Arc::new(Barrier::new(2)),
        }
    }

    /// Drops this isolated database cleanly (optional; tests may also let cluster exit clean up).
    pub async fn drop_database(self) {
        self.pool.close().await;
        if let Ok(admin_pool) = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&self.admin_url)
            .await
        {
            let drop_sql = format!(r#"DROP DATABASE IF EXISTS "{}" WITH (FORCE)"#, self.db_name);
            let _ = sqlx::query(sqlx::AssertSqlSafe(drop_sql))
                .execute(&admin_pool)
                .await;
            admin_pool.close().await;
        }
    }
}

/// Helper for deterministic two-pool concurrency race tests on one database.
#[derive(Clone, Debug)]
pub struct TwoPoolRace {
    /// First replica pool.
    pub pool_a: PgPool,
    /// Second independent replica pool.
    pub pool_b: PgPool,
    /// Two-party barrier so both tasks enter their critical section together.
    pub barrier: Arc<Barrier>,
}
