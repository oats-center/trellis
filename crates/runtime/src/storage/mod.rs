//! PostgreSQL 18+ storage pool and per-schema embedded `sqlx` migrators for
//! built-in Trellis runtime subsystems.

use sqlx::migrate::Migrator;
use sqlx::PgPool;
use thiserror::Error;
use trellis_runtime_support::postgres::{
    classify_sqlx_error, connect_pool, run_schema_migrator, PostgresPoolError, SCHEMA_HEALTH,
    SCHEMA_PLATFORM, SCHEMA_WEBHOOKS,
};
pub(crate) use trellis_runtime_support::Failure;

use crate::{ConfigError, RuntimeConfig, RuntimeMode, SubsystemName};

/// Classifies a storage error for retry loops.
pub(crate) trait ClassifiedFailure: std::fmt::Display {
    fn storage_failure(&self) -> Failure;
}

impl ClassifiedFailure for StoreError {
    fn storage_failure(&self) -> Failure {
        match self {
            Self::Postgres(PostgresPoolError::Sqlx(err)) => classify_sqlx_error(err),
            _ => Failure::Permanent,
        }
    }
}

impl ClassifiedFailure for crate::platform::auth::AuthError {
    fn storage_failure(&self) -> Failure {
        self.storage_failure()
    }
}

/// Embedded `sqlx` migrator for `trellis_platform` (`V1` baseline frozen at `0.104.0`).
pub static PLATFORM_MIGRATOR: Migrator = sqlx::migrate!("./migrations/platform");

/// Embedded `sqlx` migrator for `trellis_webhooks` (`V1` baseline frozen at `0.104.0`).
pub static WEBHOOKS_MIGRATOR: Migrator = sqlx::migrate!("./migrations/webhooks");

/// Embedded `sqlx` migrator for `trellis_health` (`V1` baseline frozen at `0.104.0`).
pub static HEALTH_MIGRATOR: Migrator = sqlx::migrate!("./migrations/health");

/// Runtime PostgreSQL storage error.
#[derive(Debug, Error)]
pub enum StoreError {
    /// Storage configuration could not be resolved.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// PostgreSQL connection, version check, or migration failed.
    #[error(transparent)]
    Postgres(#[from] PostgresPoolError),
    /// Events schema migration failed.
    #[error("events schema migration failed: {0}")]
    EventsMigrate(String),
    /// Jobs schema migration failed.
    #[error("jobs schema migration failed: {0}")]
    JobsMigrate(String),
}

/// Opens the installation's shared PostgreSQL 18+ pool without running migrations.
pub async fn connect(config: &RuntimeConfig) -> Result<PgPool, StoreError> {
    let pool_cfg = config.resolve_storage()?;
    Ok(connect_pool(&pool_cfg).await?)
}

/// Applies the `trellis_platform` schema migrations.
pub async fn migrate_platform(pool: &PgPool) -> Result<(), StoreError> {
    run_schema_migrator(pool, SCHEMA_PLATFORM, &PLATFORM_MIGRATOR).await?;
    Ok(())
}

/// Applies the `trellis_webhooks` schema migrations.
pub async fn migrate_webhooks(pool: &PgPool) -> Result<(), StoreError> {
    run_schema_migrator(pool, SCHEMA_WEBHOOKS, &WEBHOOKS_MIGRATOR).await?;
    Ok(())
}

/// Applies the `trellis_health` schema migrations.
pub async fn migrate_health(pool: &PgPool) -> Result<(), StoreError> {
    run_schema_migrator(pool, SCHEMA_HEALTH, &HEALTH_MIGRATOR).await?;
    Ok(())
}

/// Applies all schema migrations required by `mode`.
pub async fn migrate_for_mode(pool: &PgPool, mode: RuntimeMode) -> Result<(), StoreError> {
    for subsystem in mode.subsystems() {
        match subsystem {
            SubsystemName::Platform => {
                migrate_platform(pool).await?;
                migrate_webhooks(pool).await?;
            }
            SubsystemName::Health => {
                migrate_health(pool).await?;
            }
            SubsystemName::Events => {
                trellis_events_runtime::storage::migrate(pool)
                    .await
                    .map_err(|err| StoreError::EventsMigrate(err.to_string()))?;
            }
            SubsystemName::Jobs => {
                trellis_jobs_runtime::storage::migrate(pool)
                    .await
                    .map_err(|err| StoreError::JobsMigrate(err.to_string()))?;
            }
        }
    }
    Ok(())
}

/// Applies all five runtime schema migrations (`platform`, `webhooks`, `health`, `events`, `jobs`).
pub async fn migrate_all(pool: &PgPool) -> Result<(), StoreError> {
    migrate_for_mode(pool, RuntimeMode::All).await
}

/// Connects to PostgreSQL 18+ and applies the migrations required by `mode`.
pub async fn connect_and_migrate(
    config: &RuntimeConfig,
    mode: RuntimeMode,
) -> Result<PgPool, StoreError> {
    let pool = connect(config).await?;
    migrate_for_mode(&pool, mode).await?;
    Ok(pool)
}
