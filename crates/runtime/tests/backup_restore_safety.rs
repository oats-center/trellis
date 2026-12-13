//! Live functional tests for Backup & Restore safety invariants:
//! - #273: Restore into a fresh folder refuses to overwrite a populated PostgreSQL database
//!   and supports explicit `--database-url` / `TRELLIS_STORAGE_URL` overrides.
//! - #275: Backup snapshots workspace tenant streams strictly from the PostgreSQL
//!   `REPEATABLE READ` snapshot's tenant roster (never archiving streams for tenants created
//!   after the snapshot boundary).
//! - #276: `apply_staged_restore` propagates broker errors during workspace projector consumer
//!   reset and preserves per-stream progress + staged files until reset succeeds.
//! - #256: Interrupted multi-tenant restores track tenant streams in `unfinished.json`, clean
//!   them up on the corresponding tenant NATS account upon restaging, and still refuse to
//!   overwrite unrelated streams in a tenant account.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;
use tokio_util::task::AbortOnDropHandle;
use trellis_runtime::backup::{
    apply_staged_restore, backup, restore, restore_with_database_url, BackupError, EntryKind,
};
use trellis_runtime::{
    RuntimeConfig, RuntimeError, RuntimeMode, RuntimeOptions, RuntimePathDefaults,
};

fn nats_binary_source() -> trellis_local_nats::NatsBinarySource {
    if let Some(path) = std::env::var_os("TRELLIS_NATS_SERVER_BIN") {
        return trellis_local_nats::NatsBinarySource::Path(PathBuf::from(path));
    }
    let fallback =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/test-nats/2.15.3/nats-server");
    if fallback.is_file() {
        return trellis_local_nats::NatsBinarySource::Path(fallback);
    }
    trellis_local_nats::NatsBinarySource::PathLookup
}

fn path_defaults(root: &Path) -> RuntimePathDefaults {
    RuntimePathDefaults {
        data: root.join("data"),
        state: root.join("state"),
        cache: root.join("cache"),
        runtime: root.join("runtime"),
        logs: root.join("logs"),
    }
}

fn write_nats_operator_config(config_dir: &Path, [nats, monitor, websocket]: [u16; 3]) {
    let operator = trellis_bootstrap::NatsOperator::new("Trellis").unwrap();
    std::fs::create_dir_all(config_dir.join("nats")).unwrap();
    trellis_bootstrap::write_private_file(
        config_dir.join("nats/system.creds"),
        operator.system_user.creds(),
    )
    .unwrap();
    trellis_bootstrap::write_private_file(
        config_dir.join("nats/operator.nk"),
        format!("{}\n", operator.signing_seed),
    )
    .unwrap();
    std::fs::write(
        config_dir.join("nats.conf"),
        trellis_bootstrap::render_nats_config(
            "trellis-test",
            trellis_bootstrap::NatsListeners {
                native: nats,
                monitor,
                websocket,
            },
            None,
            trellis_bootstrap::NatsWebsocket::Loopback,
            false,
            &trellis_bootstrap::render_nats_operator(&operator, "/data/jwt"),
        ),
    )
    .unwrap();
}

async fn start_broker(
    root: &Path,
    config_dir: &Path,
    [nats, monitor, websocket]: [u16; 3],
) -> trellis_local_nats::LocalNats {
    std::fs::create_dir_all(root.join("runtime")).unwrap();
    let nats_root = root.to_owned();
    let nats_config = config_dir.to_owned();
    tokio::task::spawn_blocking(move || {
        trellis_local_nats::LocalNats::builder()
            .binary(nats_binary_source())
            .source(nats_config)
            .state(nats_root.join("state/nats"))
            .pid_file(nats_root.join("runtime/nats-server.pid"))
            .output(trellis_local_nats::NatsOutput::Log {
                path: nats_root.join("logs/nats.log"),
                mirror: false,
            })
            .ports(trellis_local_nats::LocalNatsPorts {
                nats,
                monitor,
                websocket,
            })
            .start()
            .unwrap()
    })
    .await
    .unwrap()
}

fn build_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

async fn start_runtime(
    config: &RuntimeConfig,
    ready_url: &str,
    http: &reqwest::Client,
) -> (
    trellis_runtime::shutdown::StopHandle,
    AbortOnDropHandle<Result<(), RuntimeError>>,
) {
    let stop = trellis_runtime::shutdown::StopHandle::new();
    let mut runtime = AbortOnDropHandle::new(tokio::spawn(trellis_runtime::run_with_stop(
        RuntimeOptions {
            mode: RuntimeMode::All,
            config: config.clone(),
            reset_admin: false,
            nats_override: None,
        },
        Some(stop.clone()),
    )));
    let mut last_probe = String::from("no probe completed");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            tokio::select! {
                result = &mut runtime => panic!("runtime exited during startup: {result:?}"),
                response = http.get(ready_url).send() => {
                    match response {
                        Ok(resp) if resp.status().is_success() => break,
                        Ok(resp) => last_probe = format!("HTTP {}", resp.status()),
                        Err(err) => last_probe = format!("{err:?}"),
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("runtime did not become ready at {ready_url}: {last_probe}"));
    (stop, runtime)
}

async fn stop_runtime(
    stop: trellis_runtime::shutdown::StopHandle,
    mut runtime: AbortOnDropHandle<Result<(), RuntimeError>>,
) {
    stop.stop();
    tokio::time::timeout(Duration::from_secs(30), &mut runtime)
        .await
        .expect("runtime shutdown timed out")
        .expect("runtime task panicked")
        .expect("runtime returned error on shutdown");
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

async fn insert_workspace_tenant(pool: &sqlx::PgPool, tenant_id: &str, title: &str) {
    let now = unix_now();
    sqlx::query(
        "INSERT INTO trellis_platform.tenants \
         (tenant_id, kind, title, description, state, revision, created_at, updated_at) \
         VALUES ($1, 'workspace', $2, $2, 'active', 1, $3, $3)",
    )
    .bind(tenant_id)
    .bind(title)
    .bind(now)
    .execute(pool)
    .await
    .unwrap();
}

/// Bootstraps a real installation with PostgreSQL + NATS + optional workspace tenants,
/// starts the runtime once so all NATS accounts and streams are provisioned, and stops it.
async fn setup_live_installation(
    root: &Path,
    pg: &trellis_local_postgres::test_harness::TestPostgres,
    workspace_tenants: &[&str],
) -> (
    RuntimeConfig,
    PathBuf,
    PathBuf,
    trellis_local_nats::LocalNats,
    [u16; 3],
) {
    let reserved: Vec<_> = (0..4)
        .map(|_| trellis_local_nats::ReservedPort::reserve().unwrap())
        .collect();
    let http_port = reserved[0].port();
    let nats_port = reserved[1].port();
    let monitor_port = reserved[2].port();
    let ws_port = reserved[3].port();
    drop(reserved);

    let origin = format!("http://127.0.0.1:{http_port}");
    let config_dir = root.join("config");
    let config_file = config_dir.join("config.toml");
    write_nats_operator_config(&config_dir, [nats_port, monitor_port, ws_port]);
    std::fs::write(
        &config_file,
        format!(
            "[storage]\n\
            url = \"{}\"\n\n\
            [http]\n\
            public_origin = \"{}\"\n\
            port = {http_port}\n\
            bind_address = \"127.0.0.1\"\n\
            nats_websocket_upstream = \"127.0.0.1:{ws_port}\"\n\n\
            [http.transport]\n\
            mode = \"loopback_development\"\n\n\
            [nats]\n\
            servers = \"nats://127.0.0.1:{nats_port}\"\n\
            system_credentials = \"nats/system.creds\"\n\
            operator_signing_key = \"nats/operator.nk\"\n",
            pg.url(),
            origin,
        ),
    )
    .unwrap();

    let broker = start_broker(root, &config_dir, [nats_port, monitor_port, ws_port]).await;
    let (mut config, paths) =
        RuntimeConfig::load_from_path_with_defaults(&config_file, path_defaults(root)).unwrap();
    trellis_runtime::installation::prepare(
        &mut config,
        &config_dir,
        &paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();
    trellis_runtime::platform::seed_admin_credentials(
        &config,
        "admin",
        "a strong bootstrap password",
    )
    .await
    .unwrap();
    for tid in workspace_tenants {
        insert_workspace_tenant(pg.pool(), tid, tid).await;
    }

    let http = build_http_client();
    let ready_url = format!("{origin}/readyz");
    let (stop, runtime) = start_runtime(&config, &ready_url, &http).await;
    stop_runtime(stop, runtime).await;

    (
        config,
        config_file,
        paths.data,
        broker,
        [nats_port, monitor_port, ws_port],
    )
}

/// #273: Restoring into a fresh folder must refuse to overwrite a populated source
/// PostgreSQL database without `--force`, and must succeed when pointed at an empty
/// target database without touching source DB rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_into_fresh_folder_refuses_populated_source_db_and_restores_into_empty_target_db() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();

    let pg_a = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let (src_config, src_config_file, src_data, mut src_broker, _ports) =
        setup_live_installation(&root.join("src"), &pg_a, &["alpha"]).await;

    let backup_dir = root.join("backup");
    backup(&src_config, &src_config_file, &src_data, &backup_dir)
        .await
        .expect("backup of source installation");

    // Mutate source database A AFTER the backup was taken.
    insert_workspace_tenant(pg_a.pool(), "post-backup-sentinel", "Post Backup Sentinel").await;

    // 1. Restoring into a fresh folder without --database-url or --force must be REFUSED
    //    before writing any files or touching database A.
    let fresh_refused = root.join("fresh-refused");
    let fresh_refused_config = fresh_refused.join("config/config.toml");
    let err = restore(
        &backup_dir,
        &fresh_refused_config,
        path_defaults(&fresh_refused),
        false,
    )
    .await;
    assert!(
        matches!(err, Err(BackupError::Refused(_))),
        "expected Refused when archived config points to populated source DB A, got {err:?}"
    );
    assert!(
        !fresh_refused_config.exists(),
        "refused restore must not write destination config.toml"
    );
    assert!(
        !fresh_refused.join("config").exists(),
        "refused restore must not create destination config directory"
    );

    // Explicit --database-url pointing to populated DB A without --force is also refused.
    let err_explicit = restore_with_database_url(
        &backup_dir,
        &fresh_refused_config,
        path_defaults(&fresh_refused),
        false,
        Some(pg_a.url()),
    )
    .await;
    assert!(
        matches!(err_explicit, Err(BackupError::Refused(_))),
        "expected Refused for explicit populated DB URL without --force, got {err_explicit:?}"
    );
    assert!(!fresh_refused_config.exists());

    let sentinel_in_a: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM trellis_platform.tenants WHERE tenant_id = 'post-backup-sentinel')",
    )
    .fetch_one(pg_a.pool())
    .await
    .unwrap();
    assert!(
        sentinel_in_a,
        "source DB A's post-backup row must remain untouched after refused restore"
    );

    // 2. Restoring into an independent empty PostgreSQL database B succeeds and rewrites
    //    [storage] url in the restored config.toml, leaving DB A untouched.
    let pg_b = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let fresh_ok = root.join("fresh-ok");
    let fresh_ok_config = fresh_ok.join("config/config.toml");
    restore_with_database_url(
        &backup_dir,
        &fresh_ok_config,
        path_defaults(&fresh_ok),
        false,
        Some(pg_b.url()),
    )
    .await
    .expect("restore into empty PostgreSQL database B should succeed");

    let (restored_cfg, _) =
        RuntimeConfig::load_from_path_with_defaults(&fresh_ok_config, path_defaults(&fresh_ok))
            .unwrap();
    assert_eq!(
        restored_cfg.storage.as_ref().map(|s| s.url.as_str()),
        Some(pg_b.url()),
        "restored config.toml must point to target database B"
    );

    let alpha_in_b: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM trellis_platform.tenants WHERE tenant_id = 'alpha')",
    )
    .fetch_one(pg_b.pool())
    .await
    .unwrap();
    assert!(alpha_in_b, "backed-up tenant 'alpha' must exist in DB B");

    let sentinel_in_b: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM trellis_platform.tenants WHERE tenant_id = 'post-backup-sentinel')",
    )
    .fetch_one(pg_b.pool())
    .await
    .unwrap();
    assert!(
        !sentinel_in_b,
        "post-backup sentinel must not exist in restored DB B"
    );

    let sentinel_still_in_a: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM trellis_platform.tenants WHERE tenant_id = 'post-backup-sentinel')",
    )
    .fetch_one(pg_a.pool())
    .await
    .unwrap();
    assert!(
        sentinel_still_in_a,
        "source DB A's post-backup row must remain untouched after restoring into DB B"
    );

    tokio::task::spawn_blocking(move || src_broker.stop().unwrap())
        .await
        .unwrap();
}

/// #275: A workspace tenant created after the PostgreSQL `REPEATABLE READ` snapshot
/// boundary must NOT have its JetStream streams archived into the backup, and the
/// resulting backup must restore cleanly into a fresh DB + broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_excludes_workspace_tenant_created_after_postgres_snapshot_boundary() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();

    let pg_src = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let (src_config, src_config_file, src_data, mut src_broker, ports) =
        setup_live_installation(&root.join("src"), &pg_src, &["alpha"]).await;

    // Hold an ACCESS EXCLUSIVE lock on `trellis_webhooks.webhook_attempts` (which sorts
    // after `trellis_platform.tenants`), so `backup()` takes its REPEATABLE READ snapshot
    // (seeing only `alpha`), dumps `trellis_platform.*`, and pauses on `trellis_webhooks`.
    let mut blocker_tx = pg_src.pool().begin().await.unwrap();
    sqlx::query("LOCK TABLE trellis_webhooks.webhook_attempts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker_tx)
        .await
        .unwrap();

    let backup_dir = root.join("backup");
    let backup_cfg = src_config.clone();
    let backup_cfg_file = src_config_file.clone();
    let backup_data = src_data.clone();
    let backup_dst = backup_dir.clone();
    let backup_handle = tokio::spawn(async move {
        backup(&backup_cfg, &backup_cfg_file, &backup_data, &backup_dst).await
    });

    // Wait deterministically until `backup()`'s REPEATABLE READ transaction is blocked
    // on `webhook_attempts`.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pg_stat_activity \
                    WHERE wait_event_type = 'Lock' \
                      AND query LIKE '%webhook_attempts%' \
                 )",
            )
            .fetch_one(pg_src.pool())
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("backup did not reach webhook_attempts lock within timeout");

    // Bring a second account and its streams online after PostgreSQL took
    // its snapshot, before backup enumerates the live JetStream accounts.
    insert_workspace_tenant(pg_src.pool(), "late-tenant", "Late tenant").await;
    let ready_url = format!("{}/readyz", src_config.public_origin());
    let (stop, runtime) = start_runtime(&src_config, &ready_url, &build_http_client()).await;

    // Release the lock so `backup()` finishes.
    blocker_tx.rollback().await.unwrap();

    let manifest = backup_handle
        .await
        .expect("backup task panicked")
        .expect("backup should succeed");

    stop_runtime(stop, runtime).await;

    let archived_stream_tenants: BTreeSet<String> = manifest
        .entries
        .iter()
        .filter_map(|entry| match &entry.kind {
            EntryKind::Stream {
                tenant_id: Some(tid),
                ..
            } => Some(tid.clone()),
            _ => None,
        })
        .collect();
    assert!(
        archived_stream_tenants.contains("alpha"),
        "expected alpha streams in manifest: {archived_stream_tenants:?}"
    );
    assert!(
        !archived_stream_tenants.contains("late-tenant"),
        "tenant created after DB snapshot must not have streams archived: {archived_stream_tenants:?}"
    );

    tokio::task::spawn_blocking(move || src_broker.stop().unwrap())
        .await
        .unwrap();

    // Restore into a fresh empty DB + fresh NATS broker and confirm it applies cleanly.
    let pg_dst = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let dst_root = root.join("dst");
    let dst_config_dir = dst_root.join("config");
    let dst_config_file = dst_config_dir.join("config.toml");
    restore_with_database_url(
        &backup_dir,
        &dst_config_file,
        path_defaults(&dst_root),
        false,
        Some(pg_dst.url()),
    )
    .await
    .expect("restore into empty DB should succeed");

    let mut dst_broker = start_broker(&dst_root, &dst_config_dir, ports).await;
    let (mut dst_config, dst_paths) =
        RuntimeConfig::load_from_path_with_defaults(&dst_config_file, path_defaults(&dst_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut dst_config,
        &dst_config_dir,
        &dst_paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();

    assert!(apply_staged_restore(&dst_config, &dst_paths.data)
        .await
        .expect("apply_staged_restore must succeed for snapshot-consistent backup"));

    tokio::task::spawn_blocking(move || dst_broker.stop().unwrap())
        .await
        .unwrap();
}

/// #276: Broker errors during workspace projector consumer reset must fail
/// `apply_staged_restore`, keeping the per-stream progress record and staged
/// restore directory intact until reset succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn apply_staged_restore_propagates_workspace_projector_reset_error() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();

    let pg_src = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let (src_config, src_config_file, src_data, mut src_broker, ports) =
        setup_live_installation(&root.join("src"), &pg_src, &["alpha"]).await;

    let backup_dir = root.join("backup");
    let manifest = backup(&src_config, &src_config_file, &src_data, &backup_dir)
        .await
        .expect("backup should succeed");

    let alpha_stream = manifest
        .entries
        .iter()
        .find_map(|entry| match &entry.kind {
            EntryKind::Stream {
                name,
                tenant_id: Some(tid),
                ..
            } if tid == "alpha" => Some(name.clone()),
            _ => None,
        })
        .expect("expected at least one archived stream for workspace tenant 'alpha'");

    tokio::task::spawn_blocking(move || src_broker.stop().unwrap())
        .await
        .unwrap();

    let pg_dst = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let dst_root = root.join("dst");
    let dst_config_dir = dst_root.join("config");
    let dst_config_file = dst_config_dir.join("config.toml");
    restore_with_database_url(
        &backup_dir,
        &dst_config_file,
        path_defaults(&dst_root),
        false,
        Some(pg_dst.url()),
    )
    .await
    .expect("restore into empty DB should succeed");

    let mut dst_broker = start_broker(&dst_root, &dst_config_dir, ports).await;
    let (mut dst_config, dst_paths) =
        RuntimeConfig::load_from_path_with_defaults(&dst_config_file, path_defaults(&dst_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut dst_config,
        &dst_config_dir,
        &dst_paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();

    // Mark `alpha_stream` as already restored for this backupId while it is NOT present
    // in NATS, so `apply_staged_restore` skips `restore_stream` and hits a real broker
    // error (`STREAM_NOT_FOUND`) in the workspace projector consumer reset loop.
    sqlx::query(
        "UPDATE trellis_platform.tenants \
         SET restored_streams_json = jsonb_build_object( \
             $1, jsonb_build_object('backupId', $2, 'restoredAt', 1) \
         ) \
         WHERE tenant_id = 'alpha'",
    )
    .bind(&alpha_stream)
    .bind(&manifest.created_at)
    .execute(pg_dst.pool())
    .await
    .unwrap();

    let result = apply_staged_restore(&dst_config, &dst_paths.data).await;
    assert!(
        matches!(result, Err(BackupError::Nats(_))),
        "workspace projector reset failure must return BackupError::Nats, got {result:?}"
    );
    assert!(
        dst_paths.data.join("restore").exists(),
        "staged restore directory must NOT be removed when workspace projector reset fails"
    );
    let progress_still_present: bool = sqlx::query_scalar(
        "SELECT restored_streams_json ? $1 FROM trellis_platform.tenants WHERE tenant_id = 'alpha'",
    )
    .bind(&alpha_stream)
    .fetch_one(pg_dst.pool())
    .await
    .unwrap();
    assert!(
        progress_still_present,
        "per-stream restored_streams progress must NOT be cleared when projector reset fails"
    );

    // Clear only the simulated missing-stream marker so the retry restores
    // `alpha_stream` and resets its projector consumers cleanly while honoring
    // streams already restored in the first attempt.
    sqlx::query(
        "UPDATE trellis_platform.tenants \
         SET restored_streams_json = restored_streams_json - $1 \
         WHERE tenant_id = 'alpha'",
    )
    .bind(&alpha_stream)
    .execute(pg_dst.pool())
    .await
    .unwrap();

    assert!(apply_staged_restore(&dst_config, &dst_paths.data)
        .await
        .expect("retry after clearing simulated missing-stream marker must succeed"));
    assert!(
        !dst_paths.data.join("restore").exists(),
        "staged restore directory must be removed once projector reset succeeds"
    );
    let progress_cleared: bool = sqlx::query_scalar(
        "SELECT restored_streams_json = '{}'::jsonb FROM trellis_platform.tenants WHERE tenant_id = 'alpha'",
    )
    .fetch_one(pg_dst.pool())
    .await
    .unwrap();
    assert!(
        progress_cleared,
        "per-stream restored_streams progress must be cleared after projector reset succeeds"
    );

    tokio::task::spawn_blocking(move || dst_broker.stop().unwrap())
        .await
        .unwrap();
}

/// #256: An interrupted restore that already loaded a workspace tenant stream can be
/// restaged on the same broker: `unfinished.json` records tenant streams with `tenantId`,
/// startup cleans up those tenant streams on the tenant's NATS account, and still refuses
/// to overwrite unrelated streams in the tenant account.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_restore_cleans_up_tenant_streams_and_refuses_unrelated_tenant_streams() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();

    let pg_src = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let (src_config, src_config_file, src_data, mut src_broker, ports) =
        setup_live_installation(&root.join("src"), &pg_src, &["alpha"]).await;

    let backup_dir = root.join("backup");
    let manifest = backup(&src_config, &src_config_file, &src_data, &backup_dir)
        .await
        .expect("backup should succeed");

    let alpha_streams: Vec<String> = manifest
        .entries
        .iter()
        .filter_map(|entry| match &entry.kind {
            EntryKind::Stream {
                name,
                tenant_id: Some(tid),
                ..
            } if tid == "alpha" => Some(name.clone()),
            _ => None,
        })
        .collect();
    assert!(
        !alpha_streams.is_empty(),
        "expected archived streams for workspace tenant 'alpha'"
    );
    let interrupted_stream = alpha_streams[0].clone();

    tokio::task::spawn_blocking(move || src_broker.stop().unwrap())
        .await
        .unwrap();

    let pg_dst = trellis_local_postgres::test_harness::TestPostgres::new().await;
    let dst_root = root.join("dst");
    let dst_config_dir = dst_root.join("config");
    let dst_config_file = dst_config_dir.join("config.toml");
    restore_with_database_url(
        &backup_dir,
        &dst_config_file,
        path_defaults(&dst_root),
        false,
        Some(pg_dst.url()),
    )
    .await
    .expect("initial restore into empty DB should succeed");

    let mut dst_broker = start_broker(&dst_root, &dst_config_dir, ports).await;
    let (mut dst_config, dst_paths) =
        RuntimeConfig::load_from_path_with_defaults(&dst_config_file, path_defaults(&dst_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut dst_config,
        &dst_config_dir,
        &dst_paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();

    // First apply succeeds to populate the tenant's NATS account & streams, then we
    // simulate an interrupted restore by re-staging without clearing NATS.
    assert!(apply_staged_restore(&dst_config, &dst_paths.data)
        .await
        .expect("first apply_staged_restore"));

    // Simulate an interrupted restore: leave the loaded streams on NATS, stage the
    // backup again (without unfinished.json yet), and confirm apply_staged_restore refuses.
    restore_with_database_url(
        &backup_dir,
        &dst_config_file,
        path_defaults(&dst_root),
        false,
        Some(pg_dst.url()),
    )
    .await
    .expect("staging restore over same installation");

    let refused = apply_staged_restore(&dst_config, &dst_paths.data).await;
    assert!(
        matches!(refused, Err(BackupError::Refused(_))),
        "expected Refused when streams already exist without unfinished.json, got {refused:?}"
    );

    // Restage again: because `staged/manifest.json` was still present, `restore` now
    // writes `unfinished.json` containing BOTH root and `alpha` tenant streams.
    restore_with_database_url(
        &backup_dir,
        &dst_config_file,
        path_defaults(&dst_root),
        false,
        Some(pg_dst.url()),
    )
    .await
    .expect("restaging interrupted restore");

    let unfinished_raw =
        std::fs::read_to_string(dst_paths.data.join("restore/unfinished.json")).unwrap();
    let unfinished_json: serde_json::Value = serde_json::from_str(&unfinished_raw).unwrap();
    let has_alpha_entry = unfinished_json
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["tenantId"] == "alpha" && item["name"] == interrupted_stream);
    assert!(
        has_alpha_entry,
        "unfinished.json must record tenant stream with tenantId='alpha': {unfinished_json}"
    );

    // Verify that an unrelated stream on tenant `alpha`'s NATS account is REFUSED
    // (by removing `interrupted_stream` from `unfinished.json` so NATS holds a stream
    // on tenant `alpha` that no unfinished restore claims).
    let filtered: Vec<serde_json::Value> = unfinished_json
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| !(item["tenantId"] == "alpha" && item["name"] == interrupted_stream))
        .cloned()
        .collect();
    std::fs::write(
        dst_paths.data.join("restore/unfinished.json"),
        serde_json::to_vec(&filtered).unwrap(),
    )
    .unwrap();

    let (mut dst_config, dst_paths) =
        RuntimeConfig::load_from_path_with_defaults(&dst_config_file, path_defaults(&dst_root))
            .unwrap();
    trellis_runtime::installation::prepare(
        &mut dst_config,
        &dst_config_dir,
        &dst_paths.data,
        RuntimeMode::All,
        true,
    )
    .await
    .unwrap();

    let unrelated_refused = apply_staged_restore(&dst_config, &dst_paths.data).await;
    assert!(
        matches!(
            &unrelated_refused,
            Err(BackupError::Refused(reason))
                if reason.contains("alpha") && reason.contains(&interrupted_stream)
        ),
        "expected Refused naming tenant 'alpha' and unrelated stream '{interrupted_stream}', got {unrelated_refused:?}"
    );
    assert!(
        dst_paths.data.join("restore/unfinished.json").exists(),
        "unfinished.json must remain when cleanup is refused"
    );

    // Restore the original unfinished.json (which includes `interrupted_stream`) and
    // verify that `apply_staged_restore` cleans up all interrupted root + tenant streams
    // and finishes cleanly on the SAME broker!
    std::fs::write(
        dst_paths.data.join("restore/unfinished.json"),
        &unfinished_raw,
    )
    .unwrap();

    assert!(apply_staged_restore(&dst_config, &dst_paths.data)
        .await
        .expect("restaged restore must clean up interrupted tenant streams and succeed"));
    assert!(!dst_paths.data.join("restore").exists());

    // Confirm root NATS streams are all present after recovery.
    let nats = dst_config.resolve_nats_runtime().unwrap();
    let root_client = async_nats::ConnectOptions::with_credentials(&nats.trellis_creds)
        .unwrap()
        .connect(nats.server_urls())
        .await
        .unwrap();
    let root_js = async_nats::jetstream::new(root_client.clone());
    let mut root_streams = BTreeSet::new();
    let mut listing = root_js.stream_names();
    while let Some(name) = listing.next().await {
        root_streams.insert(name.unwrap());
    }
    for expected in manifest.streams() {
        assert!(
            root_streams.contains(expected),
            "expected root stream {expected} after recovery"
        );
    }
    let _ = root_client.drain().await;

    tokio::task::spawn_blocking(move || dst_broker.stop().unwrap())
        .await
        .unwrap();
}
