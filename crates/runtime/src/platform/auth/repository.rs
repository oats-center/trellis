//! Backend-neutral async domain repository traits for the platform authority store.
//!
//! SQLite ([`SqliteAuthorizationStore`]) is the sole implementation in this
//! release; future PostgreSQL backends implement these domain sub-traits while
//! preserving single-transaction atomicity and `blocking::spawn` correlation.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use trellis_runtime_apis::__types::trellis::{
    AuthServiceUpdate, AuthServiceUpdateDecideRequest, AuthServiceUpdateResponse,
    AuthServiceUpdatesListRequest, AuthServiceUpdatesListResponse,
};

use super::oauth::storage::OAuthStorage;
use super::revocation::EnforcementScope;
use super::{AuthError, AuthorizationTelemetrySnapshot, Mutation, SqliteAuthorizationStore};

/// Boxed future alias for async platform repository methods.
pub(crate) type PlatformFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, AuthError>> + Send + 'a>>;

/// Domain repository for authorization telemetry and post-commit enforcement.
pub(crate) trait SessionAuthorityRepository: Send + Sync {
    /// Capture a read-only telemetry snapshot of issued authorities and outbox depth.
    #[allow(dead_code)]
    fn telemetry_snapshot(&self, now: i64) -> PlatformFuture<'_, AuthorizationTelemetrySnapshot>;

    /// Process the next page of pending revocation/policy enforcement effects.
    fn enforce_next_page(&self, now: i64) -> PlatformFuture<'_, Option<String>>;
}

/// Domain repository for service update review and durable reconciliation.
pub(crate) trait ServiceUpdateRepository: Send + Sync {
    /// Read one service update by ID.
    #[allow(dead_code)]
    fn read_service_update<'a>(
        &'a self,
        update_id: &'a str,
    ) -> PlatformFuture<'a, AuthServiceUpdate>;

    /// List service updates matching `input`.
    fn list_service_updates<'a>(
        &'a self,
        actor: &'a str,
        input: &'a AuthServiceUpdatesListRequest,
    ) -> PlatformFuture<'a, AuthServiceUpdatesListResponse>;

    /// Record an administrator decision on a pending service update.
    #[allow(dead_code)]
    fn decide_service_update<'a>(
        &'a self,
        oauth_storage: &'a OAuthStorage,
        identity: &'a Mutation,
        input: &'a AuthServiceUpdateDecideRequest,
        now: i64,
    ) -> PlatformFuture<
        'a,
        (
            AuthServiceUpdateResponse,
            Option<(String, EnforcementScope)>,
        ),
    >;
}

/// Aggregate platform repository combining domain sub-traits.
#[allow(dead_code)]
pub(crate) trait PlatformRepository:
    SessionAuthorityRepository + ServiceUpdateRepository
{
}

impl<T: SessionAuthorityRepository + ServiceUpdateRepository> PlatformRepository for T {}

impl SessionAuthorityRepository for Arc<SqliteAuthorizationStore> {
    fn telemetry_snapshot(&self, now: i64) -> PlatformFuture<'_, AuthorizationTelemetrySnapshot> {
        let store = Arc::clone(self);
        Box::pin(
            async move { super::blocking(move || store.as_ref().telemetry_snapshot(now)).await },
        )
    }

    fn enforce_next_page(&self, now: i64) -> PlatformFuture<'_, Option<String>> {
        let store = Arc::clone(self);
        Box::pin(
            async move { super::blocking(move || store.as_ref().enforce_next_page(now)).await },
        )
    }
}

impl ServiceUpdateRepository for Arc<SqliteAuthorizationStore> {
    fn read_service_update<'a>(
        &'a self,
        update_id: &'a str,
    ) -> PlatformFuture<'a, AuthServiceUpdate> {
        let store = Arc::clone(self);
        let update_id = update_id.to_owned();
        Box::pin(async move {
            super::blocking(move || {
                store.transaction(|connection| {
                    super::service_updates::read_update(connection, &store, &update_id)
                })
            })
            .await
        })
    }

    fn list_service_updates<'a>(
        &'a self,
        actor: &'a str,
        input: &'a AuthServiceUpdatesListRequest,
    ) -> PlatformFuture<'a, AuthServiceUpdatesListResponse> {
        let store = Arc::clone(self);
        let actor = actor.to_owned();
        let input = input.clone();
        Box::pin(async move {
            super::blocking(move || {
                store.transaction(|connection| {
                    SqliteAuthorizationStore::require_administration(
                        connection,
                        &actor,
                        super::Administration::ManagePrincipals,
                    )?;
                    super::service_updates::read_updates(connection, &store, &input)
                })
            })
            .await
        })
    }

    fn decide_service_update<'a>(
        &'a self,
        oauth_storage: &'a OAuthStorage,
        identity: &'a Mutation,
        input: &'a AuthServiceUpdateDecideRequest,
        now: i64,
    ) -> PlatformFuture<
        'a,
        (
            AuthServiceUpdateResponse,
            Option<(String, EnforcementScope)>,
        ),
    > {
        let store = Arc::clone(self);
        let oauth_storage = oauth_storage.clone();
        let identity = identity.clone();
        let input = input.clone();
        Box::pin(async move {
            super::blocking(move || {
                super::service_updates::decide(&store, &oauth_storage, &identity, &input, now)
            })
            .await
        })
    }
}
