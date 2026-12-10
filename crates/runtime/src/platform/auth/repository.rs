//! Async domain repository traits for the platform authority store.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use trellis_runtime_apis::__types::trellis::{
    AuthServiceUpdate, AuthServiceUpdateDecideRequest, AuthServiceUpdateResponse,
    AuthServiceUpdatesListRequest, AuthServiceUpdatesListResponse,
};

use super::oauth::storage::OAuthStorage;
use super::postgres::{AuthError, Mutation, PostgresAuthorizationStore};
use super::AuthorizationTelemetrySnapshot;

/// Boxed future alias for async platform repository methods.
pub(crate) type PlatformFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, AuthError>> + Send + 'a>>;

/// Domain repository for authorization telemetry and post-commit enforcement.
pub(crate) trait SessionAuthorityRepository: Send + Sync {
    /// Capture a read-only telemetry snapshot of issued authorities and outbox depth.
    #[expect(dead_code)]
    fn telemetry_snapshot(&self, now: i64) -> PlatformFuture<'_, AuthorizationTelemetrySnapshot>;

    /// Process the next page of pending revocation/policy enforcement effects.
    fn enforce_next_page(&self, now: i64) -> PlatformFuture<'_, Option<String>>;
}

/// Domain repository for service update review and durable reconciliation.
pub(crate) trait ServiceUpdateRepository: Send + Sync {
    /// Read one service update by ID.
    #[expect(dead_code)]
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
    #[expect(dead_code)]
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
            Option<super::service_updates::PendingEnforcement>,
        ),
    >;
}

/// Aggregate platform repository combining domain sub-traits.
#[expect(dead_code)]
pub(crate) trait PlatformRepository:
    SessionAuthorityRepository + ServiceUpdateRepository
{
}

impl<T: SessionAuthorityRepository + ServiceUpdateRepository> PlatformRepository for T {}

impl SessionAuthorityRepository for Arc<PostgresAuthorizationStore> {
    fn telemetry_snapshot(&self, now: i64) -> PlatformFuture<'_, AuthorizationTelemetrySnapshot> {
        let store = Arc::clone(self);
        Box::pin(async move { store.as_ref().telemetry_snapshot(now).await })
    }

    fn enforce_next_page(&self, now: i64) -> PlatformFuture<'_, Option<String>> {
        let store = Arc::clone(self);
        Box::pin(async move { store.as_ref().enforce_next_page(now).await })
    }
}

impl ServiceUpdateRepository for Arc<PostgresAuthorizationStore> {
    fn read_service_update<'a>(
        &'a self,
        update_id: &'a str,
    ) -> PlatformFuture<'a, AuthServiceUpdate> {
        let store = Arc::clone(self);
        let update_id = update_id.to_owned();
        Box::pin(async move {
            let mut conn = store.pool().acquire().await?;
            super::service_updates::read_update(&mut conn, &store, &update_id).await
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
            let mut conn = store.pool().acquire().await?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                super::Administration::ManagePrincipals,
            )
            .await?;
            super::service_updates::read_updates(&mut conn, &store, &input).await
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
            Option<super::service_updates::PendingEnforcement>,
        ),
    > {
        let store = Arc::clone(self);
        let oauth_storage = oauth_storage.clone();
        let identity = identity.clone();
        let input = input.clone();
        Box::pin(async move {
            super::service_updates::decide(&store, &oauth_storage, &identity, &input, now).await
        })
    }
}
