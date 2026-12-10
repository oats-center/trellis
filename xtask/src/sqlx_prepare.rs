//! Regenerates or verifies workspace `.sqlx/` offline query metadata against
//! an ephemeral PostgreSQL 18 cluster with all five Trellis schemas migrated.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use miette::{IntoDiagnostic, Result, WrapErr};
use sqlx::migrate::Migrator;
use trellis_local_postgres::test_harness::TestPostgres;
use trellis_runtime_support::postgres::{
    run_schema_migrator, SCHEMA_EVENTS, SCHEMA_HEALTH, SCHEMA_JOBS, SCHEMA_PLATFORM,
    SCHEMA_WEBHOOKS,
};

const MIGRATION_SOURCES: &[(&str, &str)] = &[
    (SCHEMA_PLATFORM, "crates/runtime/migrations/platform"),
    (SCHEMA_WEBHOOKS, "crates/runtime/migrations/webhooks"),
    (SCHEMA_HEALTH, "crates/runtime/migrations/health"),
    (SCHEMA_EVENTS, "crates/events-runtime/migrations"),
    (SCHEMA_JOBS, "crates/jobs-runtime/migrations"),
];

const SQLX_PACKAGES: &[&str] = &[
    "trellis-events-runtime",
    "trellis-jobs-runtime",
    "trellis-runtime",
];

pub fn run(root: &Path, check: bool) -> Result<()> {
    let runtime = tokio::runtime::Runtime::new().into_diagnostic()?;
    let db = runtime.block_on(async {
        let db = TestPostgres::new().await;
        for (schema, rel_dir) in MIGRATION_SOURCES {
            let dir = root.join(rel_dir);
            if !dir.is_dir() {
                continue;
            }
            let migrator = Migrator::new(dir.as_path())
                .await
                .into_diagnostic()
                .wrap_err_with(|| format!("loading migrations from {}", dir.display()))?;
            run_schema_migrator(db.pool(), schema, &migrator)
                .await
                .into_diagnostic()
                .wrap_err_with(|| format!("migrating schema {schema}"))?;
        }
        Ok::<_, miette::Report>(db)
    })?;

    let staging = tempfile::Builder::new()
        .prefix(".sqlx-prepare-")
        .tempdir_in(root.join("target"))
        .into_diagnostic()?;

    let mut clean = Command::new("cargo");
    clean.current_dir(root).arg("clean");
    for pkg in SQLX_PACKAGES {
        clean.arg("-p").arg(pkg);
    }
    let clean_status = clean
        .status()
        .into_diagnostic()
        .wrap_err("cleaning sqlx-checked crates before sqlx-prepare")?;
    miette::ensure!(
        clean_status.success(),
        "cargo clean failed during sqlx-prepare (exit status {clean_status})"
    );

    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .arg("check")
        .arg("--all-targets")
        .env("DATABASE_URL", db.url())
        .env("SQLX_OFFLINE", "false")
        .env("SQLX_OFFLINE_DIR", staging.path());
    for pkg in SQLX_PACKAGES {
        cmd.arg("-p").arg(pkg);
    }

    let status = cmd
        .status()
        .into_diagnostic()
        .wrap_err("running cargo check for sqlx-prepare")?;
    miette::ensure!(
        status.success(),
        "cargo check failed during sqlx-prepare (exit status {status})"
    );

    let prepared = read_query_files(staging.path())?;
    let target_dir = root.join(".sqlx");
    if check {
        let committed = if target_dir.is_dir() {
            read_query_files(&target_dir)?
        } else {
            BTreeMap::new()
        };
        if committed != prepared {
            let missing: Vec<_> = prepared
                .keys()
                .filter(|k| !committed.contains_key(*k))
                .cloned()
                .collect();
            let extra: Vec<_> = committed
                .keys()
                .filter(|k| !prepared.contains_key(*k))
                .cloned()
                .collect();
            let changed: Vec<_> = prepared
                .iter()
                .filter(|(k, v)| committed.get(*k).is_some_and(|cv| cv != *v))
                .map(|(k, _)| k.clone())
                .collect();
            miette::bail!(
                ".sqlx/ metadata is stale (missing: {}, extra: {}, changed: {}); run `cargo xtask sqlx-prepare`",
                missing.len(),
                extra.len(),
                changed.len()
            );
        }
        println!(
            "✓ .sqlx/ offline query cache is fresh ({} queries)",
            committed.len()
        );
    } else {
        fs::create_dir_all(&target_dir).into_diagnostic()?;
        for entry in fs::read_dir(&target_dir).into_diagnostic()? {
            let entry = entry.into_diagnostic()?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("query-")
                && name.ends_with(".json")
                && !prepared.contains_key(&name)
            {
                fs::remove_file(entry.path()).into_diagnostic()?;
            }
        }
        for (name, bytes) in &prepared {
            fs::write(target_dir.join(name), bytes).into_diagnostic()?;
        }
        println!(
            "✓ Updated .sqlx/ offline query cache ({} queries)",
            prepared.len()
        );
    }

    runtime.block_on(db.drop_database());
    Ok(())
}

fn read_query_files(dir: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir).into_diagnostic()? {
        let entry = entry.into_diagnostic()?;
        let path: PathBuf = entry.path();
        if !path.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("query-") && name.ends_with(".json") {
            let bytes = fs::read(&path).into_diagnostic()?;
            files.insert(name, bytes);
        }
    }
    Ok(files)
}
