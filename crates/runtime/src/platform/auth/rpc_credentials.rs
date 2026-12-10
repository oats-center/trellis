//! Credential and runtime-authority adapters over the existing Auth owners.

use std::sync::Arc;

use serde_json::{json, Value};
use sqlx::PgConnection;
use trellis_protocol::{model::IdKind, AuthenticatedCaller};
use trellis_rs::{
    generated::{ParticipantDescriptor, TrellisError},
    service::{DeclaredRpcError, ServerError},
};
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo, CursorQuery},
    apis::trellis_auth_v1::{errors, Provider},
};

use super::{
    authorization_sessions::{session_credential, AdmissionIdentity},
    lifecycle::ClientRegistration,
    postgres::{changed_since, digest, json as canonical_json, timestamp},
    revocation::{enqueue_effect, enqueue_scope, EnforcementScope},
    rpc::{
        caller, mutation, requested_id, requested_tenant, resolve_operator_tenant, rpc_error,
        DEPLOYMENT_KINDS, PRINCIPAL_KINDS,
    },
    Administration, AuthError, Mutation, PostgresAuthorizationStore,
};

/// Register the credential routes actually declared by the native Auth contract.
pub(crate) fn register_credential_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
    oauth: Arc<super::OAuthEngine>,
    operational: async_nats::Client,
) {
    macro_rules! query {
        ($route:ident, $privilege:expr, $operation:expr) => {{
            let store = store.clone();
            let oauth = oauth.clone();
            let operational = operational.clone();
            provider.$route(move |context, input| {
                let store = store.clone();
                let oauth = oauth.clone();
                let operational = operational.clone();
                async move {
                    let actor = caller(&context, $privilege).map_err(rpc_error)?;
                    let verified = context
                        .request()
                        .verified_request()
                        .ok_or_else(|| rpc_error(AuthError::Denied))?
                        .caller()
                        .clone();
                    let req_tid = requested_tenant(None, &input.extra);
                    let result = if let Some(tid) = req_tid {
                        let Some(admin) = $privilege else {
                            return Err(rpc_error(AuthError::Denied));
                        };
                        let target = resolve_operator_tenant(
                            &store,
                            &oauth,
                            &operational,
                            &actor,
                            Some(tid),
                            admin,
                        )
                        .await
                        .map_err(rpc_error)?;
                        ($operation)(&target.store, &actor, &verified, &input).await
                    } else {
                        ($operation)(&store, &actor, &verified, &input).await
                    };
                    result.map_err(rpc_error)
                }
            });
        }};
    }
    macro_rules! mutate {
        (
            $route:ident,
            $privilege:expr,
            |$store:ident $(: $store_ty:ty)?,
             $identity:ident $(: $identity_ty:ty)?,
             $verified:tt $(: $verified_ty:ty)?,
             $input:ident $(: $input_ty:ty)?,
             $now:ident $(: $now_ty:ty)?| $body:expr
        ) => {{
            let store = store.clone();
            let oauth = oauth.clone();
            let operational = operational.clone();
            provider.$route(move |context, input| {
                let store = store.clone();
                let oauth = oauth.clone();
                let operational = operational.clone();
                async move {
                    let identity = mutation(&context, &input.idempotency_key, $privilege, &input)
                        .map_err(rpc_error)?;
                    let verified = context
                        .request()
                        .verified_request()
                        .ok_or_else(|| rpc_error(AuthError::Denied))?
                        .caller()
                        .clone();
                    let req_tid = requested_tenant(None, &input.extra);
                    let now = crate::clock::unix_now();
                    let effective_store = if let Some(tid) = req_tid {
                        let Some(admin) = $privilege else {
                            return Err(rpc_error(AuthError::Denied));
                        };
                        let target = resolve_operator_tenant(
                            &store,
                            &oauth,
                            &operational,
                            &identity.actor,
                            Some(tid),
                            admin,
                        )
                        .await
                        .map_err(rpc_error)?;
                        target.store
                    } else {
                        store
                    };
                    let ($store, $identity, $verified, $input, $now) =
                        (&*effective_store, &identity, &verified, &input, now);
                    $body.await.map_err(rpc_error)
                }
            });
        }};
    }
    {
        let store = store.clone();
        let oauth = oauth.clone();
        let operational = operational.clone();
        provider.register_o_auth_clients_list(move |context, input| {
            let store = store.clone();
            let oauth = oauth.clone();
            let operational = operational.clone();
            async move {
                let actor =
                    caller(&context, Some(Administration::ManageClients)).map_err(rpc_error)?;
                let req_tid =
                    requested_tenant(input.tenant_id.as_ref().map(|t| t.as_str()), &input.extra);
                let target = resolve_operator_tenant(
                    &store,
                    &oauth,
                    &operational,
                    &actor,
                    req_tid,
                    Administration::ManageClients,
                )
                .await
                .map_err(rpc_error)?;
                async {
                    let mut conn = target.store.pool().acquire().await?;
                    let (cursor, limit) = page_bounds(input.page.as_ref())?;
                    let ids: Vec<String> = sqlx::query_scalar(
                        "SELECT client_id FROM trellis_platform.oauth_clients \
                         WHERE (tenant_id = $1 OR ($1 = 'default' AND tenant_id = 'system')) \
                           AND state != 'deleted' \
                           AND client_id > $2 \
                           AND ($3::TEXT IS NULL \
                             OR strpos(lower(client_id), lower($3)) > 0 \
                             OR strpos(lower(display_name), lower($3)) > 0) \
                         ORDER BY client_id \
                         LIMIT $4",
                    )
                    .bind(target.store.tenant_id())
                    .bind(&cursor)
                    .bind(input.search.as_deref())
                    .bind((limit + 1) as i64)
                    .fetch_all(&mut *conn)
                    .await?;
                    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
                    let mut items = Vec::with_capacity(ids.len().min(limit));
                    for id in ids.into_iter().take(limit) {
                        items.push(read_client(&mut conn, &id).await?);
                    }
                    Ok::<_, AuthError>(CursorPage {
                        items,
                        page: CursorPageInfo { next_cursor },
                    })
                }
                .await
                .map_err(rpc_error)
            }
        });
    }
    query!(
        register_o_auth_clients_get,
        Some(Administration::ManageClients),
        |store: &PostgresAuthorizationStore,
         actor: &str,
         _: &AuthenticatedCaller,
         input: &AuthOAuthClientGetRequest| {
            let store = store.clone();
            let actor = actor.to_owned();
            let client_id = input.client_id.to_string();
            async move {
                let mut conn = store.pool().acquire().await?;
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &actor,
                    Administration::ManageClients,
                )
                .await?;
                Ok(AuthOAuthClientGetResponse {
                    client: read_client(&mut conn, &client_id).await?,
                    extra: Default::default(),
                })
            }
        }
    );
    mutate!(
        register_o_auth_clients_put,
        Some(Administration::ManageClients),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthOAuthClientPutRequest,
         now| put_client(store, identity, input, now)
    );
    mutate!(
        register_o_auth_clients_sign_up_update,
        Some(Administration::ManageClients),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthOAuthClientSignUpUpdateRequest,
         now| update_client_sign_up(store, identity, input, now)
    );
    mutate!(
        register_o_auth_clients_disable,
        Some(Administration::ManageClients),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthOAuthClientMutationRequest,
         now| change_client_state(store, identity, input, "disabled", now)
    );
    mutate!(
        register_o_auth_clients_enable,
        Some(Administration::ManageClients),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthOAuthClientMutationRequest,
         now| change_client_state(store, identity, input, "active", now)
    );
    mutate!(
        register_o_auth_clients_delete,
        Some(Administration::ManageClients),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthOAuthClientMutationRequest,
         now| change_client_state(store, identity, input, "deleted", now)
    );
    query!(
        register_sessions_list,
        None,
        |store: &PostgresAuthorizationStore,
         actor: &str,
         _: &AuthenticatedCaller,
         input: &AuthPageRequest| {
            let store = store.clone();
            let actor = actor.to_owned();
            let page_query = input.page.clone();
            async move {
                let mut conn = store.pool().acquire().await?;
                let (cursor, limit) = page_bounds(page_query.as_ref())?;
                let ids: Vec<String> = sqlx::query_scalar(
                    "SELECT login_session_id \
                     FROM trellis_platform.login_sessions \
                     WHERE principal_id = $1 \
                       AND login_session_id > $2 \
                     ORDER BY login_session_id \
                     LIMIT $3",
                )
                .bind(&actor)
                .bind(&cursor)
                .bind((limit + 1) as i64)
                .fetch_all(&mut *conn)
                .await?;
                let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
                let mut items = Vec::with_capacity(ids.len().min(limit));
                for id in ids.into_iter().take(limit) {
                    items.push(read_login(&mut conn, &id).await?);
                }
                Ok(CursorPage {
                    items,
                    page: CursorPageInfo { next_cursor },
                })
            }
        }
    );
    mutate!(
        register_sessions_revoke,
        None,
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         verified: &AuthenticatedCaller,
         input: &AuthLoginRevokeRequest,
         now| revoke_login(store, identity, verified, input, now)
    );
    query!(
        register_delegations_list,
        None,
        |store: &PostgresAuthorizationStore,
         actor: &str,
         verified: &AuthenticatedCaller,
         input: &AuthDelegationsListRequest| {
            let store = store.clone();
            let actor = actor.to_owned();
            let verified = verified.clone();
            let input = input.clone();
            async move {
                let now = crate::clock::unix_now();
                let mut conn = store.pool().acquire().await?;
                let owner = input
                    .principal_id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| actor.clone());
                if owner != actor {
                    if !verified.holds(Administration::ManagePrincipals.capability_id()) {
                        return Err(AuthError::Denied);
                    }
                    PostgresAuthorizationStore::require_administration(
                        &mut conn,
                        &actor,
                        Administration::ManagePrincipals,
                    )
                    .await?;
                }
                list_delegations(&mut conn, &owner, &input, now).await
            }
        }
    );
    query!(
        register_delegations_review,
        None,
        |store: &PostgresAuthorizationStore,
         actor: &str,
         verified: &AuthenticatedCaller,
         input: &AuthDelegationReviewRequest| {
            let store = store.clone();
            let tenant_id = store.tenant_id().to_owned();
            let actor = actor.to_owned();
            let verified = verified.clone();
            let delegation_req = input.delegation_id;
            async move {
                let mut conn = store.pool().acquire().await?;
                let delegation_id = requested_id(&delegation_req, &[IdKind::OauthGrant])?;
                let delegation = read_delegation(&mut conn, &delegation_id).await?;
                if delegation.principal_id.to_string() != actor {
                    if !verified.holds(Administration::ManagePrincipals.capability_id()) {
                        return Err(AuthError::Denied);
                    }
                    PostgresAuthorizationStore::require_administration(
                        &mut conn,
                        &actor,
                        Administration::ManagePrincipals,
                    )
                    .await?;
                }
                let mut current_capabilities = Vec::new();
                for choice in &delegation.choices {
                    let requested = AuthCapabilitiesListRequest {
                        api_id: None,
                        page: Some(CursorQuery {
                            cursor: None,
                            limit: Some(200),
                        }),
                        search: Some(choice.capability.capability_id.to_string().into()),
                        extra: Default::default(),
                    };
                    let current =
                        super::rpc_policy::read_capabilities(&mut conn, &tenant_id, &requested)
                            .await?;
                    current_capabilities.extend(current.items.into_iter().filter(|current| {
                        current.identity.capability_id == choice.capability.capability_id
                    }));
                }
                Ok(AuthDelegationReviewResponse {
                    current_capabilities,
                    delegation,
                    extra: Default::default(),
                })
            }
        }
    );
    mutate!(
        register_delegations_revoke,
        None,
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         verified: &AuthenticatedCaller,
         input: &AuthDelegationRevokeRequest,
         now| revoke_delegation(store, identity, verified, input, now)
    );
    let logout_store = store.clone();
    provider.register_sessions_logout(move |context, _input| {
        let store = logout_store.clone();
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let verified = context
                .request()
                .verified_request()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .caller()
                .clone();
            let login = verified
                .login_session_id
                .as_ref()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .clone();
            // Logout has no caller-supplied replay key; the login itself is
            // the immutable lifecycle identity of this one-way operation.
            let identity = Mutation {
                actor,
                request_id: login.clone(),
                request_digest: digest(&login).map_err(rpc_error)?,
                session: Some(verified.authorization_session_id.clone()),
            };
            let now = crate::clock::unix_now();
            let store_for_tx = store.clone();
            store
                .mutate("rpc.login.logout", &identity, &login, now, |tx| {
                    let store = store_for_tx.clone();
                    let identity = identity.clone();
                    let login = login.clone();
                    Box::pin(async move {
                        let scope = EnforcementScope::Login(login.clone());
                        let root = Mutation {
                            request_digest: digest(&scope)?,
                            ..identity.clone()
                        };
                        let work = store
                            .revoke_root_in_transaction(tx, &root, &scope, now)
                            .await?;
                        Ok(AuthSessionsLogoutResponse {
                            login_session_id: login.parse().map_err(|_| AuthError::Unavailable)?,
                            enforcement: read_enforcement(tx.conn(), &work).await?,
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
    query!(
        register_connections_list,
        Some(Administration::ManagePrincipals),
        |store: &PostgresAuthorizationStore,
         actor: &str,
         _: &AuthenticatedCaller,
         input: &AuthConnectionsListRequest| {
            let store = store.clone();
            let tenant_id = store.tenant_id().to_owned();
            let actor = actor.to_owned();
            let input = input.clone();
            async move {
                let mut conn = store.pool().acquire().await?;
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let (cursor, limit) = page_bounds(input.page.as_ref())?;
                let state = input.state.as_ref().map(serde_json::to_value).transpose()?;
                let principal = input
                    .principal_id
                    .as_ref()
                    .map(|id| requested_id(id, PRINCIPAL_KINDS))
                    .transpose()?;
                let session = input
                    .authorization_session_id
                    .as_ref()
                    .map(ToString::to_string);
                let ids: Vec<String> = sqlx::query_scalar(
                    "SELECT a.attachment_id \
                     FROM trellis_platform.attachments a \
                     JOIN trellis_platform.authorization_sessions s \
                       USING (authorization_session_id) \
                     WHERE a.tenant_id = $1 \
                       AND a.attachment_id > $2 \
                       AND ($3::TEXT IS NULL OR s.principal_id = $3) \
                       AND ($4::TEXT IS NULL OR s.authorization_session_id = $4) \
                       AND ($5::TEXT IS NULL OR a.state = $5) \
                     ORDER BY a.attachment_id \
                     LIMIT $6",
                )
                .bind(&tenant_id)
                .bind(&cursor)
                .bind(principal.as_deref())
                .bind(session.as_deref())
                .bind(state.as_ref().and_then(|value| value.as_str()))
                .bind((limit + 1) as i64)
                .fetch_all(&mut *conn)
                .await?;
                let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
                let mut items = Vec::with_capacity(ids.len().min(limit));
                for id in ids.into_iter().take(limit) {
                    items.push(read_attachment(&mut conn, &id).await?);
                }
                Ok(CursorPage {
                    items,
                    page: CursorPageInfo { next_cursor },
                })
            }
        }
    );
    query!(
        register_authorization_sessions_list,
        Some(Administration::ManagePrincipals),
        |store: &PostgresAuthorizationStore,
         actor: &str,
         _: &AuthenticatedCaller,
         input: &AuthAuthorizationSessionsListRequest| {
            let store = store.clone();
            let tenant_id = store.tenant_id().to_owned();
            let actor = actor.to_owned();
            let input = input.clone();
            async move {
                let mut conn = store.pool().acquire().await?;
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let (cursor, limit) = page_bounds(input.page.as_ref())?;
                let state = input.state.as_ref().map(serde_json::to_value).transpose()?;
                let principal = input
                    .principal_id
                    .as_ref()
                    .map(|id| requested_id(id, PRINCIPAL_KINDS))
                    .transpose()?;
                let login = input
                    .login_session_id
                    .as_ref()
                    .map(|id| requested_id(id, &[IdKind::Session]))
                    .transpose()?;
                let grant = input.oauth_grant_id.as_ref().map(ToString::to_string);
                let deployment = input
                    .deployment_id
                    .as_ref()
                    .map(|id| requested_id(id, DEPLOYMENT_KINDS))
                    .transpose()?;
                let ids: Vec<String> = sqlx::query_scalar(
                    "SELECT s.authorization_session_id \
                     FROM trellis_platform.authorization_sessions s \
                     LEFT JOIN trellis_platform.oauth_grants g \
                       ON g.oauth_grant_id = s.oauth_grant_id \
                     WHERE s.tenant_id = $1 \
                       AND s.authorization_session_id > $2 \
                       AND ($3::TEXT IS NULL OR s.principal_id = $3) \
                       AND ($4::TEXT IS NULL OR s.binding_json->>'clientId' = $4) \
                       AND ($5::TEXT IS NULL OR g.login_session_id = $5) \
                       AND ($6::TEXT IS NULL OR s.oauth_grant_id = $6) \
                       AND ($7::TEXT IS NULL OR s.binding_json->>'deploymentId' = $7) \
                       AND ($8::TEXT IS NULL OR s.state = $8) \
                     ORDER BY s.authorization_session_id \
                     LIMIT $9",
                )
                .bind(&tenant_id)
                .bind(&cursor)
                .bind(principal.as_deref())
                .bind(input.client_id.as_deref())
                .bind(login.as_deref())
                .bind(grant.as_deref())
                .bind(deployment.as_deref())
                .bind(state.as_ref().and_then(|value| value.as_str()))
                .bind((limit + 1) as i64)
                .fetch_all(&mut *conn)
                .await?;
                let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
                let mut items = Vec::with_capacity(ids.len().min(limit));
                for id in ids.into_iter().take(limit) {
                    items.push(read_authorization_session(&mut conn, &id).await?);
                }
                Ok(CursorPage {
                    items,
                    page: CursorPageInfo { next_cursor },
                })
            }
        }
    );
    mutate!(
        register_authorization_sessions_revoke,
        Some(Administration::ManagePrincipals),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthAuthorizationSessionRevokeRequest,
         now| {
            let store = store.clone();
            let identity = identity.clone();
            let input = input.clone();
            async move {
                let store_for_tx = store.clone();
                store
                    .mutate(
                        "rpc.authorizationSession.revoke",
                        &identity,
                        &input,
                        now,
                        |tx| {
                            let store = store_for_tx.clone();
                            let identity = identity.clone();
                            let input = input.clone();
                            Box::pin(async move {
                                PostgresAuthorizationStore::require_administration(
                                    tx.conn(),
                                    &identity.actor,
                                    Administration::ManagePrincipals,
                                )
                                .await?;
                                let scope = EnforcementScope::Session(requested_id(
                                    &input.authorization_session_id,
                                    &[IdKind::Session],
                                )?);
                                let root = Mutation {
                                    request_digest: digest(&scope)?,
                                    ..identity.clone()
                                };
                                let work = store
                                    .revoke_root_in_transaction(tx, &root, &scope, now)
                                    .await?;
                                Ok(AuthAuthorizationSessionRevokeResponse {
                                    authorization_session_id: input.authorization_session_id,
                                    retired_at: timestamp(now)?,
                                    enforcement: read_enforcement(tx.conn(), &work).await?,
                                    extra: Default::default(),
                                })
                            })
                        },
                    )
                    .await
            }
        }
    );
    mutate!(
        register_connections_kick,
        Some(Administration::ManagePrincipals),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthConnectionsKickRequest,
         now| kick_connection(store, identity, input, now)
    );
    query!(
        register_authority_renew,
        None,
        |store: &PostgresAuthorizationStore,
         _: &str,
         verified: &AuthenticatedCaller,
         input: &AuthAuthorityRenewRequest| {
            let store = store.clone();
            let verified = verified.clone();
            let input = input.clone();
            async move {
                let now = crate::clock::unix_now();
                renew_authority(&store, &verified, &input, now).await
            }
        }
    );
    let revoke_store = store.clone();
    provider.register_issuers_revoke(move |context, input| {
        let store = revoke_store.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            // The caller accepts the reply only while the key that signed the
            // authority its request was made with is not revoked.
            let opening_issuer = context
                .request()
                .verified_request()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .authority()
                .authority()
                .issuer_key_id
                .clone();
            // Auth signs this reply with its own authority. If the key being
            // revoked still signs that authority, renew under the current key
            // first, so that the revocation below can commit. The current key
            // is refused below. No renewal moves off it, so waiting for one
            // would only run out the caller's request timeout.
            let key_id = input.key_id.to_string();
            let current: bool = async {
                let mut conn = store.pool().acquire().await?;
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 \
                     FROM trellis_platform.authorization_issuers \
                     WHERE key_id = $1 AND is_current = TRUE)",
                )
                .bind(&key_id)
                .fetch_one(&mut *conn)
                .await?;
                Ok::<_, AuthError>(exists)
            }
            .await
            .map_err(rpc_error)?;
            if !current {
                context
                    .handle()
                    .release_own_issuer(input.key_id.as_ref(), std::time::Duration::from_secs(10))
                    .await
                    .map_err(|_| {
                        rpc_error(AuthError::Invalid(
                            "Trellis is still moving to its current signing key; try again in \
                            a moment"
                                .into(),
                        ))
                    })?;
            }
            let handle = context.handle().clone();
            let now = crate::clock::unix_now();
            let store_for_tx = store.clone();
            store
                .mutate("rpc.issuer.revoke", &identity, &input, now, |tx| {
                    let store = store_for_tx.clone();
                    let identity = identity.clone();
                    let input = input.clone();
                    let opening_issuer = opening_issuer.clone();
                    let handle = handle.clone();
                    Box::pin(async move {
                        PostgresAuthorizationStore::require_administration(
                            tx.conn(),
                            &identity.actor,
                            Administration::ManagePlatform,
                        )
                        .await?;
                        let key = input.key_id.as_ref();
                        let scope = EnforcementScope::Issuer(key.to_owned());
                        let root = Mutation {
                            request_digest: digest(&scope)?,
                            ..identity.clone()
                        };
                        let work = store
                            .revoke_root_in_transaction(tx, &root, &scope, now)
                            .await?;
                        // The reply must verify after the revocation it reports,
                        // so the commit requires that neither it nor the request
                        // depends on the key. An error here rolls the revocation
                        // back. Activation and renewal commit through this same
                        // writer, so the key's state cannot change before the
                        // commit. Auth's own authority cannot return to the key:
                        // every renewal from here on is signed by a later key.
                        if opening_issuer == key {
                            return Err(AuthError::Invalid(format!(
                                "this request was made with authority issuer key {key} signed, \
                                so its reply would not verify once {key} is revoked; connect \
                                again, or wait a moment for the session to renew onto the \
                                current key, then revoke {key}"
                            )));
                        }
                        if !handle.own_issuer_key_id().is_some_and(|own| own != key) {
                            return Err(AuthError::Invalid(
                                "Trellis is still moving to its current signing key; try again in \
                                a moment"
                                    .into(),
                            ));
                        }
                        Ok(AuthIssuerRevokeResponse {
                            key_id: input.key_id.clone(),
                            enforcement: read_enforcement(tx.conn(), &work).await?,
                            extra: Default::default(),
                        })
                    })
                })
                .await
                .map_err(rpc_error)
        }
    });
    mutate!(
        register_issuers_rotate,
        Some(Administration::ManagePlatform),
        |store: &PostgresAuthorizationStore,
         identity: &Mutation,
         _: &AuthenticatedCaller,
         input: &AuthIssuerRotateRequest,
         now| {
            let store = store.clone();
            let identity = identity.clone();
            let input = input.clone();
            async move {
                let rotation = store.rotate_issuer(&identity, &input, now).await?;
                Ok(AuthIssuerRotateResponse {
                    key_id: rotation.next_key_id.clone().into(),
                    rotation: AuthSignedBlob(canonical_json(&rotation)?.into_bytes().into()),
                    activates_at: timestamp(rotation.activated_at)?,
                    extra: Default::default(),
                })
            }
        }
    );
    let admission_store = store.clone();
    provider.register_admission_renew(move |context, input| {
        let store = admission_store.clone();
        async move {
            caller(&context, None).map_err(rpc_error)?;
            let verified = context
                .request()
                .verified_request()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .caller()
                .clone();
            let renewed = renew_admission(&store, &verified, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)?;
            renewed.ok_or_else(|| {
                domain_failure(
                    "provisioned_signature_required",
                    "Provisioned admission requires the client's original identity signature",
                )
            })
        }
    });
}

fn domain_failure(code: &str, message: &str) -> ServerError {
    ServerError::DeclaredRpc(DeclaredRpcError::new(
        errors::AuthError::TYPE,
        message,
        [("code", Value::String(code.into()))],
    ))
}

fn page_bounds(page: Option<&CursorQuery>) -> Result<(String, usize), AuthError> {
    let limit = page.and_then(|page| page.limit).unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    Ok((
        page.and_then(|page| page.cursor.clone())
            .unwrap_or_default(),
        limit as usize,
    ))
}

pub(super) async fn read_client(
    conn: &mut PgConnection,
    id: &str,
) -> Result<AuthOAuthClient, AuthError> {
    type ClientRow = (String, String, Value, bool, Value, Value, String, i64);
    let row: Option<ClientRow> = sqlx::query_as(
        "SELECT kind, display_name, redirect_uris_json, development, \
                implied_capabilities_json, metadata_json, state, revision \
         FROM trellis_platform.oauth_clients \
         WHERE client_id = $1 AND state != 'deleted'",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let (kind, title, redirects, development, implied, metadata, state, revision) =
        row.ok_or_else(|| AuthError::NotFound(format!("no app {id}")))?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthOAuthClient {
        client_id: id.to_owned().into(),
        description: metadata
            .get("description")
            .and_then(|value| value.as_str())
            .unwrap_or_default()
            .into(),
        development,
        enabled: state == "active",
        implied_consent: serde_json::from_value(implied)?,
        kind: kind.into(),
        redirect_uris: serde_json::from_value(redirects)?,
        revision: AuthRevision(revision.into()),
        sign_up: client_sign_up(&metadata)?,
        title,
        extra: Default::default(),
    })
}

/// The sign-up switches kept in a client's registration metadata; off when unset.
pub(super) fn client_sign_up(metadata: &Value) -> Result<AuthOAuthClientSignUp, AuthError> {
    match metadata.get("sign_up") {
        Some(sign_up) => Ok(serde_json::from_value(sign_up.clone())?),
        None => Ok(AuthOAuthClientSignUp {
            password: false,
            providers: false,
            extra: Default::default(),
        }),
    }
}

/// Sign-up lives beside the registration Put replaces, so re-registering an
/// app never changes who may create an account through it.
pub(super) async fn update_client_sign_up(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOAuthClientSignUpUpdateRequest,
    now: i64,
) -> Result<AuthOAuthClientGetResponse, AuthError> {
    store
        .mutate("rpc.client.signUp", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManageClients,
                )
                .await?;
                let sign_up = json!({
                    "password": input.sign_up.password,
                    "providers": input.sign_up.providers,
                });
                let expected =
                    i64::try_from(input.expected_revision.0 .0).map_err(|_| AuthError::Denied)?;
                let changed = sqlx::query(
                    "UPDATE trellis_platform.oauth_clients \
                     SET metadata_json = jsonb_set(metadata_json, '{sign_up}', $1::jsonb, true), \
                         revision = revision + 1, \
                         updated_at = $2 \
                     WHERE client_id = $3 AND revision = $4 AND state != 'deleted'",
                )
                .bind(&sign_up)
                .bind(now)
                .bind(input.client_id.as_ref())
                .bind(expected)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if changed != 1 {
                    let state: Option<String> = sqlx::query_scalar(
                        "SELECT state FROM trellis_platform.oauth_clients WHERE client_id = $1",
                    )
                    .bind(input.client_id.as_ref())
                    .fetch_optional(tx.conn())
                    .await?;
                    let state = state.ok_or_else(|| {
                        AuthError::NotFound(format!("no app {}", input.client_id))
                    })?;
                    return Err(if state == "deleted" {
                        AuthError::Invalid(format!("app {} is deleted", input.client_id))
                    } else {
                        changed_since(
                            &format!("app {}", input.client_id),
                            input.expected_revision.0 .0,
                        )
                    });
                }
                tx.mark_clients_changed();
                Ok(AuthOAuthClientGetResponse {
                    client: read_client(tx.conn(), &input.client_id).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn put_client(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOAuthClientPutRequest,
    now: i64,
) -> Result<AuthOAuthClientGetResponse, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.client.put", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManageClients,
                )
                .await?;
                let deleted: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 \
                     FROM trellis_platform.oauth_clients \
                     WHERE client_id = $1 AND state = 'deleted')",
                )
                .bind(input.client_id.as_ref())
                .fetch_one(tx.conn())
                .await?;
                if deleted {
                    return Err(AuthError::Invalid(format!(
                        "app {} is deleted; register the app under a new client ID",
                        input.client_id
                    )));
                }
                let existing: Option<Value> = sqlx::query_scalar(
                    "SELECT metadata_json FROM trellis_platform.oauth_clients WHERE client_id = $1",
                )
                .bind(input.client_id.as_ref())
                .fetch_optional(tx.conn())
                .await?;
                let mut metadata = existing.unwrap_or_else(|| json!({}));
                metadata["description"] = json!(input.description.as_ref());
                let authorization_code =
                    input.kind == AuthPublicClientKind::Browser || !input.redirect_uris.is_empty();
                let mut grant_types = vec!["refresh_token"];
                if authorization_code {
                    grant_types.push("authorization_code");
                }
                if input.kind == AuthPublicClientKind::Native {
                    grant_types.push("urn:ietf:params:oauth:grant-type:device_code");
                }
                metadata["grant_types"] = json!(grant_types);
                metadata["response_types"] = if authorization_code {
                    json!(["code"])
                } else {
                    json!([])
                };
                let registration = ClientRegistration {
                    client_id: input.client_id.to_string(),
                    kind: serde_json::to_value(&input.kind)?
                        .as_str()
                        .ok_or(AuthError::Denied)?
                        .into(),
                    display_name: input.title.to_string(),
                    redirect_uris: input.redirect_uris.clone(),
                    development: input.development,
                    implied_capabilities: input
                        .implied_consent
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                    metadata,
                    expected_revision: input.expected_revision.0,
                };
                let domain = Mutation {
                    request_digest: digest(&registration)?,
                    ..identity.clone()
                };
                // A new registration starts enabled; an existing one keeps its state,
                // so a settings edit never undoes Disable. Enable turns it back on.
                store
                    .register_client_in_transaction(tx, &domain, &registration, now)
                    .await?;
                Ok(AuthOAuthClientGetResponse {
                    client: read_client(tx.conn(), &input.client_id).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn change_client_state(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOAuthClientMutationRequest,
    state: &str,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let purpose = match state {
        "deleted" => "rpc.client.delete",
        "active" => "rpc.client.enable",
        _ => "rpc.client.disable",
    };
    let state_owned = state.to_owned();
    store
        .mutate(purpose, identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            let state = state_owned.clone();
            Box::pin(async move {
                let operation = super::PolicyMutation::ClientState {
                    client_id: input.client_id.to_string(),
                    expected_revision: input.expected_revision.0 .0,
                    state,
                };
                let revision =
                    super::policy::apply_policy_in_transaction(tx, &identity, &operation, now)
                        .await?;
                let scope = EnforcementScope::Client(input.client_id.to_string());
                let work: String = sqlx::query_scalar(
                    "SELECT work_id FROM trellis_platform.enforcement_work \
                     WHERE scope_key = $1 \
                     ORDER BY created_at DESC, work_id DESC \
                     LIMIT 1",
                )
                .bind(digest(&scope)?)
                .fetch_one(tx.conn())
                .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: Some(read_enforcement(tx.conn(), &work).await?),
                    extra: Default::default(),
                })
            })
        })
        .await
}

async fn read_login(conn: &mut PgConnection, id: &str) -> Result<AuthLoginSession, AuthError> {
    type LoginRow = (
        String,
        String,
        Option<String>,
        i64,
        i64,
        Option<i64>,
        Option<i64>,
    );
    let row: Option<LoginRow> = sqlx::query_as(
        "SELECT principal_id, method, provider_id, created_at, expires_at, \
                fresh_until, revoked_at \
         FROM trellis_platform.login_sessions \
         WHERE login_session_id = $1",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let (principal, method, provider, created, expires, fresh, revoked) =
        row.ok_or_else(|| AuthError::NotFound(format!("no sign-in {id}")))?;
    Ok(AuthLoginSession {
        claim_fresh_until: fresh.map(timestamp).transpose()?,
        created_at: timestamp(created)?,
        expires_at: timestamp(expires)?,
        login_session_id: id.parse().map_err(|_| AuthError::Unavailable)?,
        method: method.into(),
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        provider_id: provider
            .map(|id| id.parse().map_err(|_| AuthError::Unavailable))
            .transpose()?,
        state: if revoked.is_some() {
            AuthLoginState::Revoked
        } else {
            AuthLoginState::Active
        },
        extra: Default::default(),
    })
}

pub(super) async fn revoke_login(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    verified: &AuthenticatedCaller,
    input: &AuthLoginRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.login.revoke", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let verified = verified.clone();
            let input = input.clone();
            Box::pin(async move {
                let login = requested_id(&input.login_session_id, &[IdKind::Session])?;
                let row: Option<(String, i64)> = sqlx::query_as(
                    "SELECT principal_id, revision \
                     FROM trellis_platform.login_sessions \
                     WHERE login_session_id = $1",
                )
                .bind(&login)
                .fetch_optional(tx.conn())
                .await?;
                let (owner, revision) =
                    row.ok_or_else(|| AuthError::NotFound(format!("no sign-in {login}")))?;
                let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
                if owner != identity.actor {
                    if !verified.holds(Administration::ManagePrincipals.capability_id()) {
                        return Err(AuthError::Denied);
                    }
                    PostgresAuthorizationStore::require_administration(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManagePrincipals,
                    )
                    .await?;
                }
                let scope = EnforcementScope::Login(login);
                let root = Mutation {
                    request_digest: digest(&scope)?,
                    ..identity.clone()
                };
                let work = store
                    .revoke_root_in_transaction(tx, &root, &scope, now)
                    .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision((revision + 1).into()),
                    enforcement: Some(read_enforcement(tx.conn(), &work).await?),
                    extra: Default::default(),
                })
            })
        })
        .await
}

async fn read_attachment(conn: &mut PgConnection, id: &str) -> Result<AuthAttachment, AuthError> {
    type AttachmentRow = (
        String,
        String,
        i64,
        String,
        String,
        String,
        Option<i64>,
        Option<i64>,
    );
    let row: Option<AttachmentRow> = sqlx::query_as(
        "SELECT a.authorization_session_id, a.server_id, a.broker_client_id, \
                s.session_public_key, a.transport_policy_digest, a.state, \
                a.admitted_at, a.closed_at \
         FROM trellis_platform.attachments a \
         JOIN trellis_platform.authorization_sessions s USING (authorization_session_id) \
         WHERE a.attachment_id = $1",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let (session, server, client, key, policy, state, admitted, closed) =
        row.ok_or_else(|| AuthError::NotFound(format!("no connection {id}")))?;
    let client = u64::try_from(client).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthAttachment {
        admitted_at: admitted.map(timestamp).transpose()?,
        admitted_transport_policy_digest: policy.into(),
        attachment_id: id.parse().map_err(|_| AuthError::Unavailable)?,
        authorization_session_id: session.parse().map_err(|_| AuthError::Unavailable)?,
        broker_client_id: client.into(),
        closed_at: closed.map(timestamp).transpose()?,
        server_id: server,
        session_public_key: key.into(),
        state: state.into(),
        extra: Default::default(),
    })
}

async fn read_authorization_session(
    conn: &mut PgConnection,
    id: &str,
) -> Result<AuthAuthorizationSession, AuthError> {
    #[expect(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        Value,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
        i64,
        String,
        i64,
        Option<i64>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT s.principal_id, p.kind, s.binding_json, s.runtime_id, \
                s.session_public_key, s.credential_kind, s.oauth_grant_id, \
                s.identity_key_id, g.login_session_id, s.issued_at, s.hard_deadline, \
                s.state, s.latest_context_expiry, s.revocation_cutoff, s.revocation_reason \
         FROM trellis_platform.authorization_sessions s \
         JOIN trellis_platform.principals p USING (principal_id) \
         LEFT JOIN trellis_platform.oauth_grants g ON g.oauth_grant_id = s.oauth_grant_id \
         WHERE s.authorization_session_id = $1",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let (
        principal,
        kind,
        binding,
        runtime,
        key,
        credential,
        grant,
        identity,
        login,
        created,
        deadline,
        state,
        latest,
        cutoff,
        reason,
    ) = row.ok_or_else(|| AuthError::NotFound(format!("no session {id}")))?;
    let session = id.parse().map_err(|_| AuthError::Unavailable)?;
    let ulid = |value: &str| value.parse().map_err(|_| AuthError::Unavailable);
    Ok(AuthAuthorizationSession {
        authorization_session_id: session,
        principal_id: ulid(&principal)?,
        principal_kind: kind.into(),
        binding: serde_json::from_value(binding)?,
        runtime_id: runtime,
        session_public_key: trellis_runtime_apis::types::AuthPublicKey(key),
        credential_kind: credential.into(),
        login_session_id: login.as_deref().map(ulid).transpose()?,
        oauth_grant_id: grant.as_deref().map(ulid).transpose()?,
        identity_key_id: identity.map(trellis_runtime_apis::types::AuthKeyId),
        state: state.into(),
        created_at: timestamp(created)?,
        // Unbounded roots use the protocol-safe integer sentinel in storage,
        // not a fictitious expiry in the public management projection.
        not_after: (deadline != 9_007_199_254_740_991_i64)
            .then(|| timestamp(deadline))
            .transpose()?,
        maximum_context_expires_at: Some(timestamp(latest)?),
        retired_at: cutoff.map(timestamp).transpose()?,
        reason: match reason.as_deref() {
            Some("session_revoked") => {
                Some(trellis_runtime_apis::types::AuthRevocationReason::ExplicitRevoke)
            }
            Some("policy_reduction" | "admission_reduction") => {
                Some(trellis_runtime_apis::types::AuthRevocationReason::PolicyReduced)
            }
            // Preserve the exact internal classification in signed evidence;
            // do not invent a narrower public reason for a generic cutoff.
            _ => None,
        },
        extra: Default::default(),
    })
}

async fn read_enforcement(
    conn: &mut PgConnection,
    id: &str,
) -> Result<AuthEnforcementProgress, AuthError> {
    let (state, scanned, retired, pending, failed): (String, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT state, scanned_sessions, retired_sessions, pending_kicks, failed_kicks \
         FROM trellis_platform.enforcement_work \
         WHERE work_id = $1",
    )
    .bind(id)
    .fetch_one(&mut *conn)
    .await?;
    let scanned = u64::try_from(scanned).map_err(|_| AuthError::Unavailable)?;
    let retired = u64::try_from(retired).map_err(|_| AuthError::Unavailable)?;
    let pending = u64::try_from(pending).map_err(|_| AuthError::Unavailable)?;
    let failed = u64::try_from(failed).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthEnforcementProgress {
        failed_kicks: failed.into(),
        pending_kicks: pending.into(),
        retired_sessions: retired.into(),
        scanned_sessions: scanned.into(),
        state: if state == "completed" && pending > 0 {
            "running"
        } else {
            state.as_str()
        }
        .into(),
        work_id: id.parse().map_err(|_| AuthError::Unavailable)?,
        extra: Default::default(),
    })
}

pub(super) async fn kick_connection(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthConnectionsKickRequest,
    now: i64,
) -> Result<AuthConnectionsKickResponse, AuthError> {
    let tenant_id = store.tenant_id().to_owned();
    store
        .mutate("rpc.connection.kick", identity, input, now, |tx| {
            let tenant_id = tenant_id.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let attachment_id = requested_id(&input.attachment_id, &[IdKind::Attachment])?;
                let row: Option<(String, i64, String, String)> = sqlx::query_as(
                    "SELECT server_id, broker_client_id, authorization_session_id, state \
                     FROM trellis_platform.attachments \
                     WHERE attachment_id = $1",
                )
                .bind(&attachment_id)
                .fetch_optional(tx.conn())
                .await?;
                let (server, client, session, state) = row
                    .ok_or_else(|| AuthError::NotFound(format!("no connection {attachment_id}")))?;
                let client = u64::try_from(client).map_err(|_| AuthError::Unavailable)?;
                if state == "closed" {
                    return Err(AuthError::Invalid(format!(
                        "connection {} is already closed",
                        input.attachment_id
                    )));
                }
                let work = enqueue_scope(
                    tx,
                    &tenant_id,
                    &EnforcementScope::Session(session.clone()),
                    now,
                )
                .await?;
                // A physical kick is not logical-session retirement or policy reduction.
                sqlx::query(
                    "UPDATE trellis_platform.enforcement_work \
                     SET state = 'completed', completed_at = $2, pending_kicks = 1 \
                     WHERE work_id = $1",
                )
                .bind(&work)
                .bind(now)
                .execute(tx.conn())
                .await?;
                let action = enqueue_effect(
                    tx,
                    &tenant_id,
                    "kick",
                    &json!({
                        "attachmentId": input.attachment_id,
                        "serverId": server,
                        "brokerClientId": client,
                        "authorizationSessionId": session,
                        "workId": work
                    }),
                    None,
                    now,
                )
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.post_commit_actions \
                     SET enforcement_work_id = $1 \
                     WHERE action_id = $2",
                )
                .bind(&work)
                .bind(&action)
                .execute(tx.conn())
                .await?;
                Ok(AuthConnectionsKickResponse {
                    attachment_id: input.attachment_id,
                    enforcement: read_enforcement(tx.conn(), &work).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn read_authority(
    conn: &mut PgConnection,
    id: &str,
) -> Result<trellis_protocol::AuthorityMaterial, AuthError> {
    use super::authorization_sessions::signed_text;
    let bytes: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT signed_bytes FROM trellis_platform.session_authorities WHERE context_digest = $1",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let bytes = bytes.ok_or_else(|| AuthError::NotFound(format!("no authority {id}")))?;
    let authority = trellis_protocol::parse_session_authority(
        &bytes,
        trellis_protocol::MAX_SESSION_AUTHORITY_BYTES,
    )?;
    let mut providers = Vec::new();
    for provider in &authority.unsigned.provider_bindings {
        let bytes: Vec<u8> = sqlx::query_scalar(
            "SELECT signed_bytes FROM trellis_platform.provider_certificates \
             WHERE certificate_digest = $1",
        )
        .bind(&provider.provider_certificate_digest)
        .fetch_one(&mut *conn)
        .await?;
        providers.push(signed_text(bytes)?);
    }
    // SessionAuthority has one snapshot reference per API.
    let mut catalogs = Vec::new();
    for api in &authority.unsigned.apis {
        let bytes: Vec<u8> = sqlx::query_scalar(
            "SELECT signed_bytes FROM trellis_platform.api_verification_snapshots \
             WHERE snapshot_digest = $1",
        )
        .bind(&api.catalog_snapshot_digest)
        .fetch_one(&mut *conn)
        .await?;
        catalogs.push(signed_text(bytes)?);
    }
    Ok(trellis_protocol::AuthorityMaterial {
        authority: signed_text(bytes)?,
        catalogs,
        providers,
    })
}

async fn require_context_owner(
    conn: &mut PgConnection,
    id: &str,
    verified: &AuthenticatedCaller,
) -> Result<(), AuthError> {
    let owned: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 \
         FROM trellis_platform.session_authorities a \
         JOIN trellis_platform.authorization_sessions s USING (authorization_session_id) \
         WHERE a.context_digest = $1 \
           AND s.authorization_session_id = $2 \
           AND s.principal_id = $3 \
           AND s.runtime_id = $4 \
           AND s.session_public_key = $5 \
           AND s.state = 'active')",
    )
    .bind(id)
    .bind(&verified.authorization_session_id)
    .bind(&verified.principal_id)
    .bind(&verified.runtime_id)
    .bind(&verified.session_public_key)
    .fetch_one(&mut *conn)
    .await?;
    if owned {
        Ok(())
    } else {
        Err(AuthError::Denied)
    }
}

pub(super) async fn renew_admission(
    store: &PostgresAuthorizationStore,
    verified: &AuthenticatedCaller,
    input: &AuthAdmissionRenewRequest,
    now: i64,
) -> Result<Option<AuthAdmissionRenewResponse>, AuthError> {
    let store_for_tx = store.clone();
    store
        .transaction("rpc_admission_renew", |tx| {
            let store = store_for_tx.clone();
            let verified = verified.clone();
            let context_digest = input.context_digest.to_string();
            Box::pin(async move {
                require_context_owner(tx.conn(), &context_digest, &verified).await?;
                let refresh_family_id: Option<String> = sqlx::query_scalar(
                    "SELECT original_refresh_family_id \
                     FROM trellis_platform.authorization_sessions \
                     WHERE authorization_session_id = $1",
                )
                .bind(&verified.authorization_session_id)
                .fetch_one(tx.conn())
                .await?;
                let identity = AdmissionIdentity {
                    credential: session_credential(tx.conn(), &verified.authorization_session_id)
                        .await?,
                    refresh_family_id,
                    runtime_id: verified.runtime_id.clone(),
                    session_public_key: verified.session_public_key.clone(),
                    inbox_prefix: verified.inbox_prefix.clone(),
                };
                if !matches!(identity.credential, super::Credential::OAuthGrant(_)) {
                    return Ok(Ok(None));
                }
                let issued = match store
                    .issue_authority_in_transaction(
                        tx,
                        &identity,
                        Some(&verified.authorization_session_id),
                        now,
                    )
                    .await?
                {
                    Ok(issued) => issued,
                    Err(error) => return Ok(Err(error)),
                };
                let nkey: Option<String> = sqlx::query_scalar(
                    "SELECT ephemeral_nkey \
                     FROM trellis_platform.attachments \
                     WHERE authorization_session_id = $1 \
                       AND state IN ('pending', 'admitted') \
                     ORDER BY created_at DESC, attachment_id DESC \
                     LIMIT 1",
                )
                .bind(&verified.authorization_session_id)
                .fetch_optional(tx.conn())
                .await?;
                let nkey = nkey.ok_or(AuthError::Denied)?;
                let mut current =
                    super::policy::evaluate(tx.conn(), &identity.credential, now).await?;
                current.not_after = current.not_after.min(issued.authority.unsigned.expires_at);
                let signed = store
                    .sign_oauth_admission_in(tx.conn(), &identity, &nkey, &current, now)
                    .await?;
                Ok(Ok(Some(AuthAdmissionRenewResponse {
                    admission_credential: serde_json::to_string(&signed)?,
                    expires_at: timestamp(signed.credential.expires_at)?,
                    extra: Default::default(),
                })))
            })
        })
        .await?
}

pub(super) async fn renew_authority(
    store: &PostgresAuthorizationStore,
    verified: &AuthenticatedCaller,
    input: &AuthAuthorityRenewRequest,
    now: i64,
) -> Result<AuthAuthorityRenewResponse, AuthError> {
    let store_for_tx = store.clone();
    store
        .transaction("rpc_authority_renew", |tx| {
            let store = store_for_tx.clone();
            let verified = verified.clone();
            let context_digest = input.context_digest.to_string();
            Box::pin(async move {
                require_context_owner(tx.conn(), &context_digest, &verified).await?;
                let refresh_family_id: Option<String> = sqlx::query_scalar(
                    "SELECT original_refresh_family_id \
                     FROM trellis_platform.authorization_sessions \
                     WHERE authorization_session_id = $1",
                )
                .bind(&verified.authorization_session_id)
                .fetch_one(tx.conn())
                .await?;
                let admission = AdmissionIdentity {
                    credential: session_credential(tx.conn(), &verified.authorization_session_id)
                        .await?,
                    refresh_family_id,
                    runtime_id: verified.runtime_id.clone(),
                    session_public_key: verified.session_public_key.clone(),
                    inbox_prefix: verified.inbox_prefix.clone(),
                };
                let issued = match store
                    .issue_authority_in_transaction(
                        tx,
                        &admission,
                        Some(&verified.authorization_session_id),
                        now,
                    )
                    .await?
                {
                    Ok(issued) => issued,
                    Err(error) => return Ok(Err(error)),
                };
                let material = read_authority(tx.conn(), &issued.digest).await?;
                // The catalog blob carries every referenced snapshot as one canonical array.
                let catalogs = material
                    .catalogs
                    .iter()
                    .map(|catalog| serde_json::from_str::<Value>(catalog))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Ok(AuthAuthorityRenewResponse {
                    authority: AuthSignedBlob(material.authority.into_bytes().into()),
                    catalog: AuthSignedBlob(canonical_json(&catalogs)?.into_bytes().into()),
                    context_digest: issued.digest.into(),
                    providers: material
                        .providers
                        .into_iter()
                        .map(|provider| AuthSignedBlob(provider.into_bytes().into()))
                        .collect(),
                    extra: Default::default(),
                }))
            })
        })
        .await?
}

/// OAuth grant IDs are the persisted identities of actual delegated approvals;
/// remembered consent is a separate binding-wide policy source, not a new grant.
pub(super) async fn read_delegation(
    conn: &mut PgConnection,
    id: &str,
) -> Result<AuthDelegation, AuthError> {
    type DelegationRow = (String, String, String, String, String, String, Value, i64);
    let row: Option<DelegationRow> = sqlx::query_as(
        "SELECT principal_id, login_session_id, client_id, binding_kind, binding_value, \
                durable_dpop_jkt, approved_capabilities_json, revision \
         FROM trellis_platform.oauth_grants \
         WHERE oauth_grant_id = $1",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await?;
    let (principal, login, client, kind, value, jkt, approved, revision) =
        row.ok_or_else(|| AuthError::NotFound(format!("no app grant {id}")))?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    let approved: Vec<trellis_protocol::CapabilityAuthority> = serde_json::from_value(approved)?;
    // A grant also keeps what the app may have without asking once the
    // person holds it; until then the app can't use it, so it isn't listed.
    let entitled = super::policy::entitlements(
        &mut *conn,
        &principal,
        Some(&login),
        crate::clock::unix_now(),
    )
    .await?;
    let mut held = Vec::new();
    for capability in approved {
        if super::policy::covers(&mut *conn, &entitled, &capability.capability_id, false).await? {
            held.push(capability);
        }
    }
    let choices = held
        .into_iter()
        .map(|capability| AuthConsentChoice {
            capability: AuthCapabilityIdentity {
                capability_id: capability.capability_id.into(),
                identity_generation: AuthRevision(capability.identity_generation.get().into()),
                extra: Default::default(),
            },
            consent_revision: AuthRevision(capability.consent_revision.get().into()),
            decision: AuthDecision::Approved,
            expires_at: None,
            extra: Default::default(),
        })
        .collect();
    Ok(AuthDelegation {
        binding: AuthDelegationBinding {
            client_id: client.into(),
            durable_dpop_jkt: Some(jkt),
            kind: kind.as_str().into(),
            origin: (kind == "browser").then_some(value),
            extra: Default::default(),
        },
        choices,
        delegation_id: id.parse().map_err(|_| AuthError::Unavailable)?,
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        revision: AuthRevision(revision.into()),
        extra: Default::default(),
    })
}

pub(super) async fn revoke_delegation(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    verified: &AuthenticatedCaller,
    input: &AuthDelegationRevokeRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.delegation.revoke", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let verified = verified.clone();
            let input = input.clone();
            Box::pin(async move {
                let delegation_id = requested_id(&input.delegation_id, &[IdKind::OauthGrant])?;
                let delegation = read_delegation(tx.conn(), &delegation_id).await?;
                if delegation.principal_id.to_string() != identity.actor {
                    if !verified.holds(Administration::ManagePrincipals.capability_id()) {
                        return Err(AuthError::Denied);
                    }
                    PostgresAuthorizationStore::require_administration(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManagePrincipals,
                    )
                    .await?;
                }
                if delegation.revision != input.expected_revision {
                    return Err(changed_since(
                        &format!("app grant {}", input.delegation_id),
                        input.expected_revision.0 .0,
                    ));
                }
                let binding: (String, String, String) = sqlx::query_as(
                    "SELECT client_id, binding_kind, binding_value \
                     FROM trellis_platform.oauth_grants \
                     WHERE oauth_grant_id = $1",
                )
                .bind(input.delegation_id.to_string())
                .fetch_one(tx.conn())
                .await?;
                // Clear remembered approval without revoking sibling grants for the
                // same app. The selected grant and its families retire below, once.
                sqlx::query(
                    "UPDATE trellis_platform.remembered_consent \
                     SET decision = 'declined', revision = revision + 1, updated_at = $1 \
                     WHERE principal_id = $2 \
                       AND client_id = $3 \
                       AND binding_kind = $4 \
                       AND binding_value = $5",
                )
                .bind(now)
                .bind(delegation.principal_id.to_string())
                .bind(&binding.0)
                .bind(&binding.1)
                .bind(&binding.2)
                .execute(tx.conn())
                .await?;
                let scope = EnforcementScope::Grant(input.delegation_id.to_string());
                let root = Mutation {
                    request_digest: digest(&scope)?,
                    ..identity.clone()
                };
                let work = store
                    .revoke_root_in_transaction(tx, &root, &scope, now)
                    .await?;
                let revision: i64 = sqlx::query_scalar(
                    "SELECT revision FROM trellis_platform.oauth_grants \
                     WHERE oauth_grant_id = $1",
                )
                .bind(input.delegation_id.to_string())
                .fetch_one(tx.conn())
                .await?;
                let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: Some(read_enforcement(tx.conn(), &work).await?),
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn read_chain(
    conn: &mut PgConnection,
    pinned: &str,
    target: &str,
) -> Result<trellis_protocol::IssuerChain, AuthError> {
    PostgresAuthorizationStore::resolve_issuer_in(&mut *conn, pinned).await?;
    PostgresAuthorizationStore::resolve_issuer_in(&mut *conn, target).await?;
    let mut key = pinned.to_owned();
    let mut rotations = Vec::new();
    while key != target {
        if rotations.len() >= 128 {
            return Err(AuthError::ResourceLimit);
        }
        let row: Option<(String, Vec<u8>)> = sqlx::query_as(
            "SELECT next_key_id, signed_bytes \
             FROM trellis_platform.issuer_rotations \
             WHERE previous_key_id = $1 \
             ORDER BY sequence \
             LIMIT 1",
        )
        .bind(&key)
        .fetch_optional(&mut *conn)
        .await?;
        let (next, bytes) =
            row.ok_or_else(|| AuthError::NotFound(format!("no rotation from issuer key {key}")))?;
        rotations.push(super::authorization_sessions::signed_text(bytes)?);
        key = next;
    }
    Ok(trellis_protocol::IssuerChain { rotations })
}

/// One person's live grants: neither revoked nor expired, since an expired grant
/// can no longer act for anyone.
pub(super) async fn list_delegations(
    conn: &mut PgConnection,
    owner: &str,
    input: &AuthDelegationsListRequest,
    now: i64,
) -> Result<AuthDelegationsListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT oauth_grant_id \
         FROM trellis_platform.oauth_grants \
         WHERE principal_id = $1 \
           AND oauth_grant_id > $2 \
           AND ($3::TEXT IS NULL OR client_id = $3) \
           AND revoked_at IS NULL \
           AND expires_at > $5 \
         ORDER BY oauth_grant_id \
         LIMIT $4",
    )
    .bind(owner)
    .bind(&cursor)
    .bind(input.client_id.as_deref())
    .bind((limit + 1) as i64)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    let mut items = Vec::with_capacity(ids.len().min(limit));
    for id in ids.into_iter().take(limit) {
        items.push(read_delegation(&mut *conn, &id).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}
