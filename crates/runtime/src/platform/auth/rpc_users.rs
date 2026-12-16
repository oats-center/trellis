//! Typed account adapters over Auth's authoritative PostgreSQL aggregates.

use std::sync::Arc;

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use serde_json::Value;
use sqlx::PgConnection;
use trellis_protocol::model::IdKind;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{
    __types::{trellis::*, CursorPage, CursorPageInfo, CursorQuery},
    apis::trellis_auth_v1::Provider,
};

use super::{
    policy::{apply_policy_in_transaction, StoredOidcRoleMapping},
    postgres::{changed_since, digest, timestamp, PgTx, DEFAULT_TENANT_ID},
    revocation::{enqueue_scope, EnforcementScope},
    rpc::{caller, mutation, requested_id, rpc_error},
    Administration, AuthError, Mutation, PolicyMutation, PostgresAuthorizationStore,
};

/// Register account/profile and configured upstream-provider management routes.
pub(crate) fn register_user_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
) {
    let users = Arc::clone(&store);
    provider.register_users_get(move |context, input| {
        let store = Arc::clone(&users);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            let delegated = caller(&context, Some(Administration::ManageAccounts)).is_ok();
            async {
                let mut conn = store.pool().acquire().await?;
                let administrative = directory_account_access(&mut conn, &actor, delegated).await?;
                Ok::<_, AuthError>(AuthUserGetResponse {
                    user: read_user(
                        &store,
                        &mut conn,
                        &requested_id(&input.user_id, &[IdKind::User])?,
                        administrative,
                    )
                    .await?,
                    extra: Default::default(),
                })
            }
            .await
            .map_err(rpc_error)
        }
    });
    let users = Arc::clone(&store);
    provider.register_users_find(move |context, input| {
        let store = Arc::clone(&users);
        async move {
            async {
                let mut conn = store.pool().acquire().await?;
                // The same grant must be both delegated and still held.
                for grant in [Administration::ReadAccounts, Administration::ManageAccounts] {
                    let Ok(actor) = caller(&context, Some(grant)) else {
                        continue;
                    };
                    match PostgresAuthorizationStore::require_administration(
                        &mut conn, &actor, grant,
                    )
                    .await
                    {
                        Ok(()) => return find_user(&store, &mut conn, &input).await,
                        Err(AuthError::Denied) => continue,
                        Err(error) => return Err(error),
                    }
                }
                Err(AuthError::Denied)
            }
            .await
            .map_err(rpc_error)
        }
    });
    let users = Arc::clone(&store);
    provider.register_users_resolve(move |context, _| {
        let store = Arc::clone(&users);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            async {
                let mut conn = store.pool().acquire().await?;
                Ok::<_, AuthError>(AuthUserGetResponse {
                    user: read_user(&store, &mut conn, &actor, true).await?,
                    extra: Default::default(),
                })
            }
            .await
            .map_err(rpc_error)
        }
    });
    macro_rules! admin_mutation {
        ($register:ident, $operation:ident, $administration:ident) => {{
            let store = Arc::clone(&store);
            provider.$register(move |context, input| {
                let store = Arc::clone(&store);
                async move {
                    let identity = mutation(
                        &context,
                        &input.idempotency_key,
                        Some(Administration::$administration),
                        &input,
                    )
                    .map_err(rpc_error)?;
                    $operation(&store, &identity, &input, crate::clock::unix_now())
                        .await
                        .map_err(rpc_error)
                }
            });
        }};
    }
    let creator = Arc::clone(&store);
    provider.register_users_create(move |context, input| {
        let store = Arc::clone(&creator);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            create_user(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    admin_mutation!(register_users_update, update_user, ManageAccounts);
    admin_mutation!(register_users_delete, delete_user, ManageAccounts);
    admin_mutation!(
        register_users_identities_link,
        link_user_identity,
        ManageAccounts
    );
    admin_mutation!(
        register_users_identities_unlink,
        unlink_user_identity,
        ManageAccounts
    );
    let profiles = Arc::clone(&store);
    provider.register_users_profile_update(move |context, input| {
        let store = Arc::clone(&profiles);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            update_profile(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    admin_mutation!(
        register_oidc_providers_enable,
        enable_provider,
        ManagePrincipals
    );
    admin_mutation!(
        register_oidc_providers_disable,
        disable_provider,
        ManagePrincipals
    );
    admin_mutation!(
        register_oidc_providers_delete,
        delete_provider,
        ManagePrincipals
    );

    let links = Arc::clone(&store);
    provider.register_users_identity_link_providers(move |context, _input| {
        let store = Arc::clone(&links);
        async move {
            caller(&context, None).map_err(rpc_error)?;
            async {
                let mut conn = store.pool().acquire().await?;
                read_link_providers(&mut conn).await
            }
            .await
            .map_err(rpc_error)
        }
    });
    let identities = Arc::clone(&store);
    provider.register_user_identities_list(move |context, input| {
        let store = Arc::clone(&identities);
        async move {
            let actor = caller(&context, None).map_err(rpc_error)?;
            async {
                let mut conn = store.pool().acquire().await?;
                read_identities(&mut conn, &actor, &input).await
            }
            .await
            .map_err(rpc_error)
        }
    });
    let identities = Arc::clone(&store);
    provider.register_user_identities_unlink(move |context, input| {
        let store = Arc::clone(&identities);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            unlink_identity(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });

    let mappings = Arc::clone(&store);
    provider.register_oidc_role_mappings_list(move |context, input| {
        let store = Arc::clone(&mappings);
        async move {
            let actor = caller(&context, Some(Administration::ManageRoles)).map_err(rpc_error)?;
            async {
                let mut conn = store.pool().acquire().await?;
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &actor,
                    Administration::ManageRoles,
                )
                .await?;
                let (cursor, limit) = page_bounds(input.page.as_ref())?;
                let provider_id = requested_id(&input.provider_id, &[IdKind::OidcProvider])?;
                let mappings_json: Option<Value> = sqlx::query_scalar(
                    "SELECT role_mappings_json FROM trellis_platform.oidc_providers \
                     WHERE provider_id = $1",
                )
                .bind(&provider_id)
                .fetch_optional(&mut *conn)
                .await?;
                let mut stored: Vec<StoredOidcRoleMapping> = mappings_json
                    .map(serde_json::from_value)
                    .transpose()?
                    .unwrap_or_default();
                stored.retain(|m| m.mapping_id.as_str() > cursor);
                stored.sort_by(|a, b| a.mapping_id.cmp(&b.mapping_id));
                let next_cursor =
                    (stored.len() > limit).then(|| stored[limit - 1].mapping_id.clone());
                stored.truncate(limit);
                let items = stored
                    .into_iter()
                    .map(|m| stored_mapping_to_api(&provider_id, m))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok::<_, AuthError>(CursorPage {
                    items,
                    page: CursorPageInfo { next_cursor },
                })
            }
            .await
            .map_err(rpc_error)
        }
    });
    let mappings = Arc::clone(&store);
    provider.register_oidc_role_mappings_delete(move |context, input| {
        let store = Arc::clone(&mappings);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManageRoles),
                &input,
            )
            .map_err(rpc_error)?;
            delete_mapping(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });

    let users = Arc::clone(&store);
    provider.register_users_password_change(move |context, input| {
        let store = Arc::clone(&users);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            let login = context
                .request()
                .verified_request()
                .and_then(|request| request.caller().login_session_id.clone())
                .ok_or_else(|| rpc_error(AuthError::Denied))?;
            change_password(&store, &identity, &input, &login, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
    let providers = Arc::clone(&store);
    provider.register_oidc_providers_get(move |context, input| {
        let store = Arc::clone(&providers);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            async {
                let mut conn = store.pool().acquire().await?;
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                Ok::<_, AuthError>(AuthOIDCProviderGetResponse {
                    provider: read_provider(
                        &mut conn,
                        &requested_id(&input.provider_id, &[IdKind::OidcProvider])?,
                    )
                    .await?,
                    extra: Default::default(),
                })
            }
            .await
            .map_err(rpc_error)
        }
    });
    provider.register_oidc_providers_list(move |context, input| {
        let store = Arc::clone(&store);
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePrincipals)).map_err(rpc_error)?;
            async {
                let mut conn = store.pool().acquire().await?;
                PostgresAuthorizationStore::require_administration(
                    &mut conn,
                    &actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                read_providers(&mut conn, &input).await
            }
            .await
            .map_err(rpc_error)
        }
    });
}

/// Register provider writes with the production engine's existing sealing custody.
pub(crate) fn register_user_provider_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    engine: Arc<super::OAuthEngine>,
) {
    let resets = Arc::clone(&engine);
    provider.register_users_password_reset_create(move |context, input| {
        let engine = Arc::clone(&resets);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            let requester_session = context
                .request()
                .verified_request()
                .ok_or_else(|| rpc_error(AuthError::Denied))?
                .caller()
                .authorization_session_id
                .clone();
            super::oauth::account::create_reset(
                engine.server.store(),
                &identity,
                &input,
                &requester_session,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
    let claims = Arc::clone(&engine);
    provider.register_account_flows_claim(move |context, input| {
        let engine = Arc::clone(&claims);
        async move {
            let _ = caller(&context, None).map_err(rpc_error)?;
            let flow_id = input.flow_id.trim();
            if flow_id.is_empty() {
                return Err(rpc_error(AuthError::Invalid(
                    "flowId must not be empty".into(),
                )));
            }
            let token = super::oauth::account::claim_delivery_token(
                engine.server.store(),
                flow_id,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)?;
            Ok(
                trellis_runtime_apis::__types::trellis::AuthAccountFlowClaimResponse {
                    token,
                    extra: Default::default(),
                },
            )
        }
    });
    let links = Arc::clone(&engine);
    provider.register_users_identity_link_create(move |context, input| {
        let engine = Arc::clone(&links);
        async move {
            let identity =
                mutation(&context, &input.idempotency_key, None, &input).map_err(rpc_error)?;
            super::oauth::account::create_link(
                engine.server.store(),
                &identity,
                &input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
    provider.register_oidc_providers_put(move |context, input| {
        let engine = Arc::clone(&engine);
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePrincipals),
                &input,
            )
            .map_err(rpc_error)?;
            put_oidc_provider(
                engine.server.store().clone(),
                identity,
                input,
                crate::clock::unix_now(),
            )
            .await
            .map_err(rpc_error)
        }
    });
}

/// Handles an authorized provider Put. A retry of a request that already
/// completed gets its recorded result before Auth contacts the issuer, so an
/// issuer that went offline or changed certificates since cannot fail it.
/// Otherwise the issuer certificate pin is resolved against the live issuer
/// ([`super::oauth::oidc::issuer_pin`]) and [`put_provider`] stores the
/// change, checking the idempotency record again inside its write.
pub(super) async fn put_oidc_provider(
    storage: super::OAuthStorage,
    identity: Mutation,
    input: AuthOIDCProviderPutRequest,
    now: i64,
) -> Result<AuthOIDCProviderGetResponse, AuthError> {
    let audit = serde_json::json!({"requestDigest": identity.request_digest});
    let recorded_identity = Mutation {
        request_digest: digest(&audit)?,
        ..identity.clone()
    };
    if let Some(recorded) = storage
        .authority
        .recorded(&recorded_identity, "rpc.oidcProviders.put")
        .await?
    {
        return Ok(recorded);
    }
    let pin = super::oauth::oidc::issuer_pin(
        &input.issuer,
        input.certificate_fingerprint.as_ref(),
        input.expected_revision.0 == 0,
    )
    .await?;
    put_provider(&storage, &identity, &input, pin, now).await
}

/// Stores a provider Put. `pin` is the issuer certificate decision
/// [`super::oauth::oidc::issuer_pin`] reached for the same input.
pub(super) async fn put_provider(
    storage: &super::OAuthStorage,
    identity: &Mutation,
    input: &AuthOIDCProviderPutRequest,
    pin: super::oauth::oidc::IssuerPin,
    now: i64,
) -> Result<AuthOIDCProviderGetResponse, AuthError> {
    if identity.request_digest != digest(input)? {
        return Err(AuthError::Invalid(
            "mutation digest does not match its input".into(),
        ));
    }
    if (!input.role_claim.is_empty() && !input.role_claim.starts_with('/'))
        || matches!(
            input.prompt_after_sign_out,
            Some(AuthOIDCSignOutPrompt::Unknown(_))
        )
        || input.scopes.len() > 32
        || input.scopes.iter().any(|scope| {
            scope.is_empty()
                || scope.len() > 256
                || scope
                    .bytes()
                    .any(|byte| !(0x21..=0x7e).contains(&byte) || byte == b'"' || byte == b'\\')
        })
    {
        return Err(AuthError::Invalid(
            "invalid upstream claims or scopes".into(),
        ));
    }
    let parameters = input
        .authorization_parameters
        .as_deref()
        .unwrap_or_default();
    if parameters.len() > 16 {
        return Err(AuthError::Invalid(
            "a provider takes at most 16 custom authorization parameters".into(),
        ));
    }
    for (index, parameter) in parameters.iter().enumerate() {
        let name = parameter.name.as_str();
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
        {
            return Err(AuthError::Invalid(format!(
                "authorization parameter name {name:?} must be 1 to 64 letters, digits, \
                '-', '_' or '.'"
            )));
        }
        if matches!(
            name,
            "client_id"
                | "redirect_uri"
                | "response_type"
                | "scope"
                | "state"
                | "nonce"
                | "code_challenge"
                | "code_challenge_method"
                | "prompt"
                | "response_mode"
        ) {
            return Err(AuthError::Invalid(format!(
                "authorization parameter {name} is set by Trellis itself{}",
                match name {
                    "prompt" => "; use the provider's prompt after sign-out setting instead",
                    "response_mode" =>
                        "; the Portal reads the sign-in result from the callback query, \
                        so providers must use the default query response mode",
                    _ => "",
                }
            )));
        }
        if parameters[..index]
            .iter()
            .any(|earlier| earlier.name == name)
        {
            return Err(AuthError::Invalid(format!(
                "authorization parameter {name} is given more than once"
            )));
        }
        if parameter.value.len() > 1024 || parameter.value.chars().any(char::is_control) {
            return Err(AuthError::Invalid(format!(
                "authorization parameter {name} needs a value of at most 1024 bytes without \
                control characters"
            )));
        }
    }
    let audit = serde_json::json!({"requestDigest": identity.request_digest});
    let safe_identity = Mutation {
        request_digest: digest(&audit)?,
        ..identity.clone()
    };
    let provider = input
        .provider_id
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| IdKind::OidcProvider.generate());
    let parameters = parameters.to_vec();
    let storage_for_tx = storage.clone();
    storage
        .authority
        .mutate("rpc.oidcProviders.put", &safe_identity, &audit, now, |tx| {
            let storage = storage_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            let provider = provider.clone();
            let parameters = parameters.clone();
            let pin = pin.clone();
            Box::pin(async move {
                let sealed = input
                    .client_secret
                    .as_ref()
                    .map(|secret| {
                        storage
                            .seal_upstream_client_secret(&provider, secret)
                            .map_err(|_| AuthError::Unavailable)
                    })
                    .transpose()?;
                type PreviousOidcRow = (Option<Vec<u8>>, String, Option<Vec<u8>>);
                let previous: Option<PreviousOidcRow> = sqlx::query_as(
                    "SELECT sealed_client_secret, state, issuer_certificate \
                     FROM trellis_platform.oidc_providers \
                     WHERE provider_id = $1",
                )
                .bind(&provider)
                .fetch_optional(tx.conn())
                .await?;
                if previous
                    .as_ref()
                    .is_some_and(|(_, state, _)| state == "deleted")
                {
                    return Err(AuthError::Invalid(format!(
                        "OIDC provider {provider} is deleted; add a new provider instead"
                    )));
                }
                let (previous_secret, previous_certificate) = previous
                    .map(|(secret, _, certificate)| (secret, certificate))
                    .unwrap_or_default();
                let registration = super::lifecycle::OidcProviderRegistration {
                    provider_id: provider.clone(),
                    issuer: input.issuer.clone(),
                    display_name: input.title.to_string(),
                    client_id: input.client_id.clone(),
                    sealed_client_secret: sealed.or(previous_secret),
                    issuer_certificate: match &pin {
                        super::oauth::oidc::IssuerPin::Keep => previous_certificate,
                        super::oauth::oidc::IssuerPin::Remove => None,
                        super::oauth::oidc::IssuerPin::Set(certificate) => {
                            Some(certificate.clone())
                        }
                    },
                    config: serde_json::json!({
                        "scopes": input.scopes,
                        "roleClaim": input.role_claim,
                        "promptAfterSignOut": input
                            .prompt_after_sign_out
                            .clone()
                            .unwrap_or(AuthOIDCSignOutPrompt::Login),
                        "authorizationParameters": parameters,
                    }),
                    claim_freshness_seconds: input.claim_freshness_seconds.0,
                    expected_revision: input.expected_revision.0,
                };
                let registration_identity = Mutation {
                    request_digest: digest(&registration)?,
                    ..identity.clone()
                };
                storage
                    .authority
                    .register_oidc_provider_in_transaction(
                        tx,
                        &registration_identity,
                        &registration,
                        now,
                    )
                    .await?;
                tx.mark_oidc_changed();
                Ok(AuthOIDCProviderGetResponse {
                    provider: read_provider(tx.conn(), &provider).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// The providers `Users.IdentityLink.Create` accepts, by name.
pub(super) async fn read_link_providers(
    conn: &mut PgConnection,
) -> Result<AuthIdentityLinkProvidersResponse, AuthError> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT provider_id, display_name FROM trellis_platform.oidc_providers \
         WHERE state = 'active' \
         ORDER BY display_name, provider_id",
    )
    .fetch_all(&mut *conn)
    .await?;
    let providers = rows
        .into_iter()
        .map(|(provider, title)| {
            Ok(AuthIdentityLinkProvider {
                provider_id: provider.parse().map_err(|_| AuthError::Unavailable)?,
                title,
                extra: Default::default(),
            })
        })
        .collect::<Result<Vec<_>, AuthError>>()?;
    Ok(AuthIdentityLinkProvidersResponse {
        providers,
        extra: Default::default(),
    })
}

pub(super) async fn read_identities(
    conn: &mut PgConnection,
    actor: &str,
    input: &AuthPageRequest,
) -> Result<AuthUserIdentitiesListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let rows: Vec<(String, String, String, String, i64)> = sqlx::query_as(
        "SELECT i.identity_id, i.provider, o.issuer, i.provider_subject, i.linked_at \
         FROM trellis_platform.provider_identities i \
         JOIN trellis_platform.oidc_providers o ON o.provider_id = i.provider \
         WHERE i.principal_id = $1 \
           AND i.identity_id > $2 \
           AND ($3::TEXT IS NULL \
             OR strpos(lower(i.provider_subject), lower($3)) > 0 \
             OR strpos(lower(o.display_name), lower($3)) > 0) \
         ORDER BY i.identity_id \
         LIMIT $4",
    )
    .bind(actor)
    .bind(cursor)
    .bind(input.search.as_deref())
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let mut items = rows
        .into_iter()
        .map(|(identity, provider, issuer, subject, linked)| {
            Ok(AuthUserIdentity {
                identity_id: identity.parse().map_err(|_| AuthError::Unavailable)?,
                provider_id: provider.parse().map_err(|_| AuthError::Unavailable)?,
                issuer,
                subject,
                linked_at: timestamp(linked)?,
                extra: Default::default(),
            })
        })
        .collect::<Result<Vec<_>, AuthError>>()?;
    let next_cursor = (items.len() > limit).then(|| items[limit - 1].identity_id.to_string());
    items.truncate(limit);
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) async fn unlink_identity(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserIdentityUnlinkRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.userIdentities.unlink", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let identity_id = requested_id(&input.identity_id, &[IdKind::LinkedSignIn])?;
                let row: Option<(String, String)> = sqlx::query_as(
                    "SELECT provider, provider_subject \
                     FROM trellis_platform.provider_identities \
                     WHERE identity_id = $1 \
                       AND principal_id = $2 \
                       AND provider != 'local'",
                )
                .bind(&identity_id)
                .bind(&identity.actor)
                .fetch_optional(tx.conn())
                .await?;
                let (provider, subject) = row.ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "your account has no OIDC sign-in {}",
                        input.identity_id
                    ))
                })?;
                let protected: bool = sqlx::query_scalar(
                    "SELECT COALESCE(bootstrap_admin_principal_id = $1, FALSE) \
                     FROM trellis_platform.installation \
                     WHERE id = 1",
                )
                .bind(&identity.actor)
                .fetch_one(tx.conn())
                .await?;
                if protected {
                    return Err(AuthError::Invalid(
                        "the default administrator's OIDC sign-ins cannot be disconnected".into(),
                    ));
                }
                remove_identity(
                    &store,
                    tx,
                    &identity,
                    &identity.actor,
                    &identity_id,
                    (&provider, &subject),
                    now,
                )
                .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(1.into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// Remove one linked OIDC sign-in from `principal`, unless it is the account's
/// only way to sign in: it then needs a password or another sign-in through an
/// enabled provider. The sign-ins made with it end, and the profile drops what
/// that provider said.
async fn remove_identity(
    store: &PostgresAuthorizationStore,
    tx: &mut PgTx<'_>,
    identity: &Mutation,
    principal: &str,
    identity_id: &str,
    (provider, subject): (&str, &str),
    now: i64,
) -> Result<(), AuthError> {
    let alternative: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 FROM trellis_platform.local_credentials WHERE principal_id = $1 \
             UNION ALL \
             SELECT 1 FROM trellis_platform.provider_identities i \
             JOIN trellis_platform.oidc_providers o ON o.provider_id = i.provider \
             WHERE i.principal_id = $1 AND i.identity_id != $2 AND o.state = 'active' \
         )",
    )
    .bind(principal)
    .bind(identity_id)
    .fetch_one(tx.conn())
    .await?;
    if !alternative {
        return Err(AuthError::Invalid(
            "this is the account's only way to sign in; set a password or connect \
            another OIDC sign-in first"
                .into(),
        ));
    }
    let logins: Vec<String> = sqlx::query_scalar(
        "SELECT login_session_id \
         FROM trellis_platform.login_sessions \
         WHERE principal_id = $1 \
           AND provider_id = $2 \
           AND upstream_subject = $3 \
           AND revoked_at IS NULL",
    )
    .bind(principal)
    .bind(provider)
    .bind(subject)
    .fetch_all(tx.conn())
    .await?;
    for login in logins {
        let scope = EnforcementScope::Login(login);
        let root = Mutation {
            actor: identity.actor.clone(),
            request_id: IdKind::Request.generate(),
            request_digest: digest(&scope)?,
            session: identity.session.clone(),
        };
        store
            .revoke_root_in_transaction(tx, &root, &scope, now)
            .await?;
    }
    sqlx::query(
        "DELETE FROM trellis_platform.provider_identities \
         WHERE identity_id = $1 AND principal_id = $2",
    )
    .bind(identity_id)
    .bind(principal)
    .execute(tx.conn())
    .await?;
    super::profiles::write(tx.conn(), principal, None, now).await?;
    enqueue_scope(
        tx,
        store.tenant_id(),
        &EnforcementScope::Principal(principal.to_owned()),
        now,
    )
    .await?;
    Ok(())
}

/// Whether `principal` already has the OIDC sign-in `identity`, after checking
/// that its provider is enabled and that no other account has it. The subject
/// is matched exactly, as `Users.Find` and sign-in match it.
async fn has_identity(
    conn: &mut PgConnection,
    principal: &str,
    identity: &AuthUserFindIdentity,
) -> Result<bool, AuthError> {
    if identity.subject.is_empty() {
        return Err(AuthError::Invalid("the subject must not be empty".into()));
    }
    let provider = identity.provider_id.to_string();
    let state: Option<String> = sqlx::query_scalar(
        "SELECT state FROM trellis_platform.oidc_providers WHERE provider_id = $1",
    )
    .bind(&provider)
    .fetch_optional(&mut *conn)
    .await?;
    match state.as_deref() {
        Some("active") => {}
        Some("disabled") => {
            return Err(AuthError::Invalid(
                "that OIDC provider is turned off; turn it on first".into(),
            ))
        }
        _ => return Err(AuthError::Invalid("no OIDC provider has that ID".into())),
    }
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT principal_id FROM trellis_platform.provider_identities \
         WHERE provider = $1 AND provider_subject = $2",
    )
    .bind(&provider)
    .bind(&identity.subject)
    .fetch_optional(&mut *conn)
    .await?;
    match owner {
        Some(owner) if owner == principal => Ok(true),
        Some(_) => Err(AuthError::IdentityTaken),
        None => Ok(false),
    }
}

/// Check that an account is at `expected_revision` and move it on, so another
/// change made against the same revision fails.
async fn advance_account_revision(
    conn: &mut PgConnection,
    principal: &str,
    expected_revision: u64,
    now: i64,
) -> Result<(), AuthError> {
    let expected = i64::try_from(expected_revision).map_err(|_| AuthError::Denied)?;
    let changed = sqlx::query(
        "UPDATE trellis_platform.principals \
         SET version = version + 1, updated_at = $1 \
         WHERE principal_id = $2 \
           AND kind = 'user' \
           AND version = $3 \
           AND state != 'revoked'",
    )
    .bind(now)
    .bind(principal)
    .bind(expected)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if changed != 1 {
        let state: Option<String> = sqlx::query_scalar(
            "SELECT state FROM trellis_platform.principals \
             WHERE principal_id = $1 AND kind = 'user'",
        )
        .bind(principal)
        .fetch_optional(&mut *conn)
        .await?;
        return Err(match state.as_deref() {
            None => AuthError::NotFound(format!("no user {principal}")),
            Some("revoked") => AuthError::Invalid(format!("user {principal} is deleted")),
            Some(_) => changed_since(&format!("user {principal}"), expected_revision),
        });
    }
    Ok(())
}

/// An administrator changes the sign-ins of every account in reach but the
/// default administrator's, their own included, as for password resets.
async fn require_identity_administration(
    conn: &mut PgConnection,
    actor: &str,
    principal: &str,
) -> Result<(), AuthError> {
    PostgresAuthorizationStore::require_account_access(&mut *conn, actor, principal).await?;
    let protected: bool = sqlx::query_scalar(
        "SELECT COALESCE(bootstrap_admin_principal_id = $1, FALSE) \
         FROM trellis_platform.installation \
         WHERE id = 1",
    )
    .bind(principal)
    .fetch_one(&mut *conn)
    .await?;
    if protected {
        return Err(AuthError::Denied);
    }
    Ok(())
}

/// The account and its linked sign-ins, as `Users.Find` returns them.
async fn account_with_identities(
    store: &PostgresAuthorizationStore,
    conn: &mut PgConnection,
    principal: &str,
) -> Result<AuthUserFindMatch, AuthError> {
    find_user(
        store,
        conn,
        &AuthUserFindRequest {
            user_id: Some(principal.parse().map_err(|_| AuthError::Unavailable)?),
            identity: None,
            extra: Default::default(),
        },
    )
    .await?
    .found
    .ok_or_else(|| AuthError::NotFound(format!("no user {principal}")))
}

/// Link an OIDC sign-in to an enabled account. One the account already has is
/// a success that changes nothing, whatever revision it names, so a script can
/// run again. The identity has no upstream claims until its first sign-in, so
/// until then it adds no name, email or verification to the profile.
pub(super) async fn link_user_identity(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserIdentitiesLinkRequest,
    now: i64,
) -> Result<AuthUserFindMatch, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.users.identities.link", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let principal = requested_id(&input.user_id, &[IdKind::User])?;
                require_identity_administration(tx.conn(), &identity.actor, &principal).await?;
                let user = read_user(&store, tx.conn(), &principal, true).await?;
                if !user
                    .account
                    .as_ref()
                    .is_some_and(|account| account.principal.enabled)
                {
                    return Err(AuthError::Invalid(
                        "the account is turned off; turn it on first".into(),
                    ));
                }
                if !has_identity(tx.conn(), &principal, &input.identity).await? {
                    advance_account_revision(
                        tx.conn(),
                        &principal,
                        input.expected_revision.0 .0,
                        now,
                    )
                    .await?;
                    PostgresAuthorizationStore::link_oidc_identity_in(
                        tx.conn(),
                        &principal,
                        &input.identity.provider_id.to_string(),
                        &input.identity.subject,
                        now,
                    )
                    .await?;
                }
                account_with_identities(&store, tx.conn(), &principal).await
            })
        })
        .await
}

/// Remove an OIDC sign-in from an account, as its owner can, and end the
/// sign-ins made with it.
pub(super) async fn unlink_user_identity(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserIdentitiesUnlinkRequest,
    now: i64,
) -> Result<AuthUserFindMatch, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.users.identities.unlink", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let principal = requested_id(&input.user_id, &[IdKind::User])?;
                require_identity_administration(tx.conn(), &identity.actor, &principal).await?;
                read_user(&store, tx.conn(), &principal, true).await?;
                let provider = input.identity.provider_id.to_string();
                let identity_id: Option<String> = sqlx::query_scalar(
                    "SELECT identity_id FROM trellis_platform.provider_identities \
                     WHERE principal_id = $1 \
                       AND provider = $2 \
                       AND provider_subject = $3 \
                       AND provider != 'local'",
                )
                .bind(&principal)
                .bind(&provider)
                .bind(&input.identity.subject)
                .fetch_optional(tx.conn())
                .await?;
                let identity_id = identity_id.ok_or_else(|| {
                    AuthError::NotFound(format!(
                        "user {principal} has no OIDC sign-in {} from provider {provider}",
                        input.identity.subject
                    ))
                })?;
                advance_account_revision(tx.conn(), &principal, input.expected_revision.0 .0, now)
                    .await?;
                remove_identity(
                    &store,
                    tx,
                    &identity,
                    &principal,
                    &identity_id,
                    (&provider, &input.identity.subject),
                    now,
                )
                .await?;
                account_with_identities(&store, tx.conn(), &principal).await
            })
        })
        .await
}

pub(super) async fn directory_account_access(
    conn: &mut PgConnection,
    actor: &str,
    delegated: bool,
) -> Result<bool, AuthError> {
    if !delegated {
        return Ok(false);
    }
    match PostgresAuthorizationStore::require_administration(
        conn,
        actor,
        Administration::ManageAccounts,
    )
    .await
    {
        Ok(()) => Ok(true),
        Err(AuthError::Denied) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Find one user, enabled or not, by ID or by the exact provider and subject of
/// a linked OIDC sign-in. A miss is an empty result, not an error.
pub(super) async fn find_user(
    store: &PostgresAuthorizationStore,
    conn: &mut PgConnection,
    input: &AuthUserFindRequest,
) -> Result<AuthUserFindResponse, AuthError> {
    let principal: Option<String> = match (&input.user_id, &input.identity) {
        (Some(user), None) => Some(requested_id(user, &[IdKind::User])?),
        (None, Some(identity)) => {
            sqlx::query_scalar(
                "SELECT principal_id FROM trellis_platform.provider_identities \
                 WHERE provider = $1 AND provider_subject = $2 AND provider != 'local'",
            )
            .bind(requested_id(
                &identity.provider_id,
                &[IdKind::OidcProvider],
            )?)
            .bind(&identity.subject)
            .fetch_optional(&mut *conn)
            .await?
        }
        _ => {
            return Err(AuthError::Invalid(
                "give exactly one of userId and identity".into(),
            ))
        }
    };
    let user = match principal {
        None => None,
        Some(principal) => match read_user(store, &mut *conn, &principal, true).await {
            Ok(user) => Some(user),
            Err(AuthError::NotFound(_)) => None,
            Err(error) => return Err(error),
        },
    };
    let Some(user) = user else {
        return Ok(AuthUserFindResponse {
            found: None,
            extra: Default::default(),
        });
    };
    let rows: Vec<(String, String, String, String, i64)> = sqlx::query_as(
        "SELECT i.identity_id, i.provider, o.issuer, i.provider_subject, i.linked_at \
         FROM trellis_platform.provider_identities i \
         JOIN trellis_platform.oidc_providers o ON o.provider_id = i.provider \
         WHERE i.principal_id = $1 \
         ORDER BY i.identity_id",
    )
    .bind(user.principal_id.to_string())
    .fetch_all(&mut *conn)
    .await?;
    let identities = rows
        .into_iter()
        .map(|(identity, provider, issuer, subject, linked)| {
            Ok(AuthUserIdentity {
                identity_id: identity.parse().map_err(|_| AuthError::Unavailable)?,
                provider_id: provider.parse().map_err(|_| AuthError::Unavailable)?,
                issuer,
                subject,
                linked_at: timestamp(linked)?,
                extra: Default::default(),
            })
        })
        .collect::<Result<Vec<_>, AuthError>>()?;
    Ok(AuthUserFindResponse {
        found: Some(AuthUserFindMatch {
            user,
            identities,
            extra: Default::default(),
        }),
        extra: Default::default(),
    })
}

pub(super) async fn read_user(
    store: &PostgresAuthorizationStore,
    conn: &mut PgConnection,
    principal: &str,
    account: bool,
) -> Result<AuthUser, AuthError> {
    let row: Option<(String, i64, i64, String, bool)> = sqlx::query_as(
        "SELECT p.state, p.version, p.created_at, \
                COALESCE(c.normalized_username, \
                    (SELECT i.provider_subject \
                     FROM trellis_platform.provider_identities i \
                     WHERE i.principal_id = p.principal_id AND i.provider = 'local'), \
                    ''), \
                c.password_hash IS NOT NULL \
         FROM trellis_platform.principals p \
         LEFT JOIN trellis_platform.local_credentials c USING (principal_id) \
         WHERE p.principal_id = $1 \
           AND p.kind = 'user' \
           AND p.state != 'revoked' \
           AND ($2 OR p.state = 'active')",
    )
    .bind(principal)
    .bind(account)
    .fetch_optional(&mut *conn)
    .await?;
    let (state, revision, created, username, password) =
        row.ok_or_else(|| AuthError::NotFound(format!("no user {principal}")))?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    let profile = super::profiles::read(&mut *conn, principal).await?;
    let avatar_url = if state == "active" {
        super::avatars::avatar_url(store, &mut *conn, principal, &profile).await
    } else {
        None
    };
    Ok(AuthUser {
        principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
        account: if account {
            Some(AuthUserAccountDetails {
                principal: AuthPrincipal {
                    principal_id: principal.parse().map_err(|_| AuthError::Unavailable)?,
                    kind: AuthPrincipalKind::User,
                    enabled: state == "active",
                    revision: AuthRevision(revision.into()),
                    created_at: timestamp(created)?,
                    title: profile.display_name.clone(),
                    extra: Default::default(),
                },
                username,
                has_local_password: password,
                profile_revision: AuthRevision(profile.revision.into()),
                picture_provider_id: profile
                    .picture_provider
                    .as_deref()
                    .map(str::parse)
                    .transpose()
                    .map_err(|_| AuthError::Unavailable)?,
                extra: Default::default(),
            })
        } else {
            None
        },
        display_name: profile.display_name,
        given_name: profile.given_name,
        family_name: profile.family_name,
        email: profile.email,
        email_verified: profile.email_verified,
        avatar_url,
        extra: Default::default(),
    })
}

/// Insert an active user and give it the roles an administrator marked for new
/// users. Marking them was the policy decision, so this needs no role rights.
pub(super) async fn insert_user(
    conn: &mut PgConnection,
    principal: &str,
    now: i64,
) -> Result<(), AuthError> {
    sqlx::query(
        "INSERT INTO trellis_platform.principals \
             (principal_id, kind, state, created_at, updated_at, version) \
         VALUES ($1, 'user', 'active', $2, $2, 1)",
    )
    .bind(principal)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    let defaults: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT tenant_id, role_id, identity_generation \
         FROM trellis_platform.roles \
         WHERE state = 'active' AND assign_to_new_users = TRUE",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (tenant_id, role, generation) in defaults {
        sqlx::query(
            "INSERT INTO trellis_platform.role_assignments \
                 (assignment_id, tenant_id, principal_id, role_id, role_generation, \
                  revision, expires_at, created_at) \
             VALUES ($1, $2, $3, $4, $5, 1, NULL, $6)",
        )
        .bind(IdKind::RoleAssignment.generate())
        .bind(&tenant_id)
        .bind(principal)
        .bind(&role)
        .bind(generation)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Reserve a new user's normalized username, store its password hash when it
/// has one, and write its profile. A taken username is a conflict.
pub(super) async fn insert_local_account(
    conn: &mut PgConnection,
    principal: &str,
    username: &str,
    hash: Option<&str>,
    profile: &AuthUserProfileUpdateRequest,
    now: i64,
) -> Result<(), AuthError> {
    let taken: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 FROM trellis_platform.local_credentials WHERE normalized_username = $1 \
             UNION ALL \
             SELECT 1 FROM trellis_platform.provider_identities \
             WHERE provider = 'local' AND provider_subject = $1 \
         )",
    )
    .bind(username)
    .fetch_one(&mut *conn)
    .await?;
    if taken {
        return Err(AuthError::Conflict(format!(
            "username {username} is already taken"
        )));
    }
    let profile = AuthUserProfileUpdateRequest {
        expected_revision: AuthRevision(
            super::profiles::read(&mut *conn, principal)
                .await?
                .revision
                .into(),
        ),
        ..profile.clone()
    };
    super::profiles::write(&mut *conn, principal, Some(&profile), now).await?;
    // The local identity reserves the normalized username even before an
    // account establishes a password. It is not itself a sign-in credential.
    sqlx::query(
        "INSERT INTO trellis_platform.provider_identities \
             (identity_id, provider, provider_subject, principal_id, linked_at, last_seen_at) \
         VALUES ($1, 'local', $2, $3, $4, $4)",
    )
    .bind(IdKind::LinkedSignIn.generate())
    .bind(username)
    .bind(principal)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    if let Some(hash) = hash {
        sqlx::query(
            "INSERT INTO trellis_platform.local_credentials \
                 (principal_id, normalized_username, password_hash, hash_profile, \
                  password_changed_at, updated_at, version) \
             VALUES ($1, $2, $3, 1, $4, $4, 1)",
        )
        .bind(principal)
        .bind(username)
        .bind(hash)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

pub(super) async fn create_user(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserCreateRequest,
    now: i64,
) -> Result<AuthUserGetResponse, AuthError> {
    if identity.request_digest != digest(input)? {
        return Err(AuthError::Invalid(
            "mutation digest does not match its input".into(),
        ));
    }
    let username = input.username.trim().to_lowercase();
    if username.is_empty()
        || username.len() > 256
        || input.username.trim() != input.username.as_str()
        || input.display_name.trim().is_empty()
    {
        return Err(AuthError::Invalid("invalid user profile".into()));
    }
    // The audit owner serializes its domain input. Keep all credential material,
    // including hashes, out of that input while binding replay to the exact RPC.
    // The OIDC sign-ins it links carry no credential, and the audit names them.
    // A creation without them keeps the digest it had before they existed, so
    // a retry of one recorded then still gets its result.
    let audit = match input.identities.as_deref() {
        Some(linked) if !linked.is_empty() => serde_json::json!({
            "requestDigest": identity.request_digest,
            "identities": linked,
        }),
        _ => serde_json::json!({"requestDigest": identity.request_digest}),
    };
    let safe_identity = Mutation {
        request_digest: digest(&audit)?,
        ..identity.clone()
    };
    // The caller is already authorized. A retry of a creation that completed
    // gets its recorded result before the password meets the current minimum,
    // which an administrator may have raised since. The write checks again.
    if let Some(previous) = store.recorded(&safe_identity, "rpc.users.create").await? {
        return Ok(previous);
    }
    let hash = match &input.password {
        Some(password) => {
            let minimum = {
                let mut conn = store.pool().acquire().await?;
                super::sign_in::read(&mut conn).await?.password_min_length.0
            };
            let password = password.as_str().to_owned();
            let hashed = tokio::task::spawn_blocking(move || hash_password(&password, minimum))
                .await
                .map_err(|_| AuthError::Unavailable)??;
            Some(hashed)
        }
        None => None,
    };
    let store_for_tx = store.clone();
    store
        .mutate("rpc.users.create", &safe_identity, &audit, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            let username = username.clone();
            let hash = hash.clone();
            Box::pin(async move {
                let is_system_account_admin =
                    PostgresAuthorizationStore::holds_system_administration(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManageAccounts,
                    )
                    .await?;
                let allowed_tenants = if is_system_account_admin {
                    std::collections::BTreeSet::new()
                } else {
                    let tenants = PostgresAuthorizationStore::administered_tenants_for(
                        tx.conn(),
                        &identity.actor,
                        Administration::ManagePrincipals,
                    )
                    .await?;
                    if tenants.is_empty() {
                        return Err(AuthError::Denied);
                    }
                    if let Some(tid) = input.tenant_id.as_ref() {
                        if !tenants.contains(tid.as_ref()) {
                            return Err(AuthError::Denied);
                        }
                    }
                    tenants
                };
                // A chosen ID keeps a user's identity from another installation.
                // A revoked principal's row stays as the audit's tombstone, so an
                // ID any principal ever had is refused, never reused.
                let principal = match &input.user_id {
                    Some(chosen) => {
                        if !chosen.is_one_of(&[IdKind::User]) {
                            return Err(AuthError::Invalid(format!("{chosen} is not a user ID")));
                        }
                        let chosen = chosen.to_string();
                        let taken: bool = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM trellis_platform.principals \
                             WHERE principal_id = $1)",
                        )
                        .bind(&chosen)
                        .fetch_one(tx.conn())
                        .await?;
                        if taken {
                            return Err(AuthError::InUse(format!(
                                "user ID {chosen} is already in use in this installation"
                            )));
                        }
                        chosen
                    }
                    None => IdKind::User.generate(),
                };
                insert_user(tx.conn(), &principal, now).await?;
                insert_local_account(
                    tx.conn(),
                    &principal,
                    &username,
                    hash.as_deref(),
                    &AuthUserProfileUpdateRequest {
                        display_name: Some(input.display_name.clone()),
                        given_name: input.given_name.clone(),
                        family_name: input.family_name.clone(),
                        clear_given_name: None,
                        clear_family_name: None,
                        email: input.email.clone(),
                        clear_email: None,
                        picture_provider_id: None,
                        use_gravatar: None,
                        expected_revision: AuthRevision(1u64.into()),
                        idempotency_key: input.idempotency_key.clone(),
                        extra: Default::default(),
                    },
                    now,
                )
                .await?;
                // Any refused sign-in rolls the whole creation back.
                for linked in input.identities.iter().flatten() {
                    if !has_identity(tx.conn(), &principal, linked).await? {
                        PostgresAuthorizationStore::link_oidc_identity_in(
                            tx.conn(),
                            &principal,
                            &linked.provider_id.to_string(),
                            &linked.subject,
                            now,
                        )
                        .await?;
                    }
                }
                if let Some(initial_roles) = input.initial_role_ids.as_deref() {
                    if !initial_roles.is_empty() {
                        let target_tenant = input
                            .tenant_id
                            .as_ref()
                            .map(|t| t.as_ref().to_owned())
                            .unwrap_or_else(|| DEFAULT_TENANT_ID.into());
                        if !is_system_account_admin
                            && (target_tenant == "system"
                                || !allowed_tenants.contains(&target_tenant))
                        {
                            return Err(AuthError::Denied);
                        }
                        for role_id in initial_roles {
                            let role_id_str = requested_id(role_id, &[IdKind::Role])?;
                            let role_tenant: Option<String> = sqlx::query_scalar(
                                "SELECT tenant_id FROM trellis_platform.roles \
                                 WHERE role_id = $1 AND state = 'active'",
                            )
                            .bind(&role_id_str)
                            .fetch_optional(tx.conn())
                            .await?;
                            let Some(role_tenant) = role_tenant else {
                                return Err(AuthError::NotFound(format!(
                                    "no active role {role_id_str}"
                                )));
                            };
                            if !is_system_account_admin && role_tenant != target_tenant {
                                return Err(AuthError::Denied);
                            }
                            let (gen_id, _): (u64, u64) =
                                super::policy::role(tx.conn(), &role_id_str).await?;
                            let gen_id =
                                i64::try_from(gen_id).map_err(|_| AuthError::Unavailable)?;
                            sqlx::query(
                                "INSERT INTO trellis_platform.role_assignments \
                                     (assignment_id, tenant_id, principal_id, role_id, \
                                      role_generation, revision, expires_at, created_at) \
                                 VALUES ($1, $2, $3, $4, $5, 1, NULL, $6) \
                                 ON CONFLICT (tenant_id, principal_id, role_id, role_generation) \
                                 DO NOTHING",
                            )
                            .bind(IdKind::RoleAssignment.generate())
                            .bind(&role_tenant)
                            .bind(&principal)
                            .bind(&role_id_str)
                            .bind(gen_id)
                            .bind(now)
                            .execute(tx.conn())
                            .await?;
                        }
                    }
                }
                Ok(AuthUserGetResponse {
                    user: read_user(&store, tx.conn(), &principal, is_system_account_admin).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn update_user(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserUpdateRequest,
    now: i64,
) -> Result<AuthUserGetResponse, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.users.update", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let principal = requested_id(&input.user_id, &[IdKind::User])?;
                read_user(&store, tx.conn(), &principal, true).await?;
                apply_policy_in_transaction(
                    tx,
                    &identity,
                    &PolicyMutation::PrincipalState {
                        principal_id: principal.clone(),
                        expected_revision: input.expected_revision.0 .0,
                        state: if input.enabled { "active" } else { "disabled" }.into(),
                    },
                    now,
                )
                .await?;
                if input.display_name.is_some()
                    || input.given_name.is_some()
                    || input.family_name.is_some()
                    || input.clear_given_name.is_some()
                    || input.clear_family_name.is_some()
                    || input.email.is_some()
                    || input.clear_email.is_some()
                {
                    let patch = AuthUserProfileUpdateRequest {
                        display_name: input.display_name.clone(),
                        given_name: input.given_name.clone(),
                        family_name: input.family_name.clone(),
                        clear_given_name: input.clear_given_name,
                        clear_family_name: input.clear_family_name,
                        email: input.email.clone(),
                        clear_email: input.clear_email,
                        picture_provider_id: None,
                        use_gravatar: None,
                        expected_revision: input.expected_profile_revision.ok_or_else(|| {
                            AuthError::Invalid("profile revision required".into())
                        })?,
                        idempotency_key: input.idempotency_key.clone(),
                        extra: Default::default(),
                    };
                    super::profiles::write(tx.conn(), &principal, Some(&patch), now).await?;
                }
                Ok(AuthUserGetResponse {
                    user: read_user(&store, tx.conn(), &principal, true).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// Delete an account: revoke the principal, which signs it out everywhere, then
/// remove its sign-ins, profile and access. The principal row stays behind as
/// a tombstone for the security audit that names it, and its username is free
/// for a new account.
pub(super) async fn delete_user(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.users.delete", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let principal = requested_id(&input.user_id, &[IdKind::User])?;
                read_user(&store, tx.conn(), &principal, true).await?;
                let revision = apply_policy_in_transaction(
                    tx,
                    &identity,
                    &PolicyMutation::PrincipalState {
                        principal_id: principal.clone(),
                        expected_revision: input.expected_revision.0 .0,
                        state: "revoked".into(),
                    },
                    now,
                )
                .await?;
                sqlx::query(
                    "UPDATE trellis_platform.principals \
                     SET profile_json = NULL, avatar_cache_json = NULL, avatar_bytes = NULL \
                     WHERE principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.local_credentials WHERE principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.provider_identities WHERE principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.role_assignments WHERE principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.direct_capabilities WHERE principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.remembered_consent WHERE principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                sqlx::query(
                    "DELETE FROM trellis_platform.account_flows WHERE target_principal_id = $1",
                )
                .bind(&principal)
                .execute(tx.conn())
                .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) async fn update_profile(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthUserProfileUpdateRequest,
    now: i64,
) -> Result<AuthUserGetResponse, AuthError> {
    let store_for_tx = store.clone();
    store
        .mutate("rpc.users.profile.update", identity, input, now, |tx| {
            let store = store_for_tx.clone();
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let active: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 \
                     FROM trellis_platform.principals \
                     WHERE principal_id = $1 AND kind = 'user' AND state = 'active')",
                )
                .bind(&identity.actor)
                .fetch_one(tx.conn())
                .await?;
                if !active {
                    return Err(AuthError::Denied);
                }
                super::profiles::write(tx.conn(), &identity.actor, Some(&input), now).await?;
                Ok(AuthUserGetResponse {
                    user: read_user(&store, tx.conn(), &identity.actor, true).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

/// Hashes a new local password at least `minimum` characters long.
///
/// Characters are Unicode scalar values, the unit the Portal and Console count.
/// The separate 4096-byte cap bounds the hashing work a request can cause.
pub(super) fn hash_password(password: &str, minimum: u32) -> Result<String, AuthError> {
    if password.len() > 4096 || password.chars().count() < minimum as usize {
        return Err(AuthError::Invalid("invalid password length".into()));
    }
    Ok(Argon2::default()
        .hash_password(password.as_bytes())
        .map_err(|_| AuthError::Unavailable)?
        .to_string())
}

pub(super) async fn change_password(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthPasswordChangeRequest,
    login: &str,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    if identity.request_digest != digest(input)? {
        return Err(AuthError::Invalid(
            "mutation digest does not match its input".into(),
        ));
    }
    let audit = serde_json::json!({"requestDigest": identity.request_digest});
    let safe_identity = Mutation {
        request_digest: digest(&audit)?,
        ..identity.clone()
    };
    if let Some(previous) = store
        .recorded(&safe_identity, "rpc.users.password.change")
        .await?
    {
        return Ok(previous);
    }
    let (hash, version): (String, u64) = {
        let mut conn = store.pool().acquire().await?;
        let row: Option<(String, i64)> = sqlx::query_as(
            "SELECT c.password_hash, c.version \
             FROM trellis_platform.local_credentials c \
             JOIN trellis_platform.principals p USING (principal_id) \
             JOIN trellis_platform.login_sessions l USING (principal_id) \
             WHERE c.principal_id = $1 \
               AND c.password_hash IS NOT NULL \
               AND p.state = 'active' \
               AND l.login_session_id = $2 \
               AND l.revoked_at IS NULL \
               AND l.expires_at > $3",
        )
        .bind(&identity.actor)
        .bind(login)
        .bind(now)
        .fetch_optional(&mut *conn)
        .await?;
        let (hash, version) = row.ok_or(AuthError::Denied)?;
        let version = u64::try_from(version).map_err(|_| AuthError::Unavailable)?;
        (hash, version)
    };
    if input.current_password.len() > 4096 {
        return Err(AuthError::Denied);
    }
    let current_password = input.current_password.as_str().to_owned();
    let hash_for_verify = hash.clone();
    tokio::task::spawn_blocking(move || {
        Argon2::default()
            .verify_password(
                current_password.as_bytes(),
                &PasswordHash::new(&hash_for_verify).map_err(|_| AuthError::Unavailable)?,
            )
            .map_err(|_| AuthError::Denied)
    })
    .await
    .map_err(|_| AuthError::Unavailable)??;
    let minimum = {
        let mut conn = store.pool().acquire().await?;
        super::sign_in::read(&mut conn).await?.password_min_length.0
    };
    let new_password = input.new_password.as_str().to_owned();
    let replacement = tokio::task::spawn_blocking(move || hash_password(&new_password, minimum))
        .await
        .map_err(|_| AuthError::Unavailable)??;
    let store_for_tx = store.clone();
    let login_owned = login.to_owned();
    store
        .mutate(
            "rpc.users.password.change",
            &safe_identity,
            &audit,
            now,
            |tx| {
                let store = store_for_tx.clone();
                let identity = identity.clone();
                let login = login_owned.clone();
                let replacement = replacement.clone();
                let hash = hash.clone();
                Box::pin(async move {
                    let live: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 \
                         FROM trellis_platform.login_sessions l \
                         JOIN trellis_platform.principals p USING (principal_id) \
                         WHERE l.login_session_id = $1 \
                           AND l.principal_id = $2 \
                           AND l.revoked_at IS NULL \
                           AND l.expires_at > $3 \
                           AND p.state = 'active')",
                    )
                    .bind(&login)
                    .bind(&identity.actor)
                    .bind(now)
                    .fetch_one(tx.conn())
                    .await?;
                    if !live {
                        return Err(AuthError::Denied);
                    }
                    let version_i64 = i64::try_from(version).map_err(|_| AuthError::Unavailable)?;
                    let changed = sqlx::query(
                        "UPDATE trellis_platform.local_credentials \
                         SET password_hash = $1, \
                             version = version + 1, \
                             password_changed_at = $2, \
                             updated_at = $2, \
                             failed_attempts = 0, \
                             locked_until = NULL \
                         WHERE principal_id = $3 \
                           AND version = $4 \
                           AND password_hash = $5",
                    )
                    .bind(&replacement)
                    .bind(now)
                    .bind(&identity.actor)
                    .bind(version_i64)
                    .bind(&hash)
                    .execute(tx.conn())
                    .await?
                    .rows_affected();
                    if changed != 1 {
                        return Err(AuthError::Conflict(
                            "your password changed while this change was being made; try again"
                                .into(),
                        ));
                    }
                    let siblings: Vec<String> = sqlx::query_scalar(
                        "SELECT login_session_id \
                         FROM trellis_platform.login_sessions \
                         WHERE principal_id = $1 \
                           AND login_session_id != $2 \
                           AND revoked_at IS NULL",
                    )
                    .bind(&identity.actor)
                    .bind(&login)
                    .fetch_all(tx.conn())
                    .await?;
                    for sibling in siblings {
                        let scope = EnforcementScope::Login(sibling);
                        let root = Mutation {
                            actor: identity.actor.clone(),
                            request_id: IdKind::Request.generate(),
                            request_digest: digest(&scope)?,
                            session: identity.session.clone(),
                        };
                        store
                            .revoke_root_in_transaction(tx, &root, &scope, now)
                            .await?;
                    }
                    Ok(AuthMutationResult {
                        revision: AuthRevision((version + 1).into()),
                        enforcement: None,
                        extra: Default::default(),
                    })
                })
            },
        )
        .await
}

pub(super) async fn read_provider(
    conn: &mut PgConnection,
    provider: &str,
) -> Result<AuthOIDCProvider, AuthError> {
    #[expect(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        String,
        bool,
        Value,
        i64,
        String,
        i64,
        Option<Vec<u8>>,
    )> = sqlx::query_as(
        "SELECT issuer, display_name, client_id, sealed_client_secret IS NOT NULL, \
                config_json, claim_freshness_seconds, state, revision, issuer_certificate \
         FROM trellis_platform.oidc_providers \
         WHERE provider_id = $1 AND state != 'deleted'",
    )
    .bind(provider)
    .fetch_optional(&mut *conn)
    .await?;
    let (issuer, title, client, secret, config, freshness, state, revision, certificate) =
        row.ok_or_else(|| AuthError::NotFound(format!("no OIDC provider {provider}")))?;
    let freshness = u32::try_from(freshness).map_err(|_| AuthError::Unavailable)?;
    let revision = u64::try_from(revision).map_err(|_| AuthError::Unavailable)?;
    Ok(AuthOIDCProvider {
        provider_id: provider.parse().map_err(|_| AuthError::Unavailable)?,
        issuer,
        title,
        client_id: client,
        has_client_secret: secret,
        certificate_fingerprint: certificate
            .map(|certificate| trellis_rs::auth::certificate_fingerprint(&certificate.into())),
        scopes: config
            .get("scopes")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()?
            .unwrap_or_default(),
        role_claim: config
            .get("roleClaim")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        prompt_after_sign_out: config
            .get("promptAfterSignOut")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()?
            .unwrap_or(AuthOIDCSignOutPrompt::Login),
        authorization_parameters: config
            .get("authorizationParameters")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()?
            .unwrap_or_default(),
        claim_freshness_seconds: freshness.into(),
        enabled: state == "active",
        revision: AuthRevision(revision.into()),
        extra: Default::default(),
    })
}

pub(super) async fn read_providers(
    conn: &mut PgConnection,
    input: &AuthPageRequest,
) -> Result<AuthOIDCProvidersListResponse, AuthError> {
    let (cursor, limit) = page_bounds(input.page.as_ref())?;
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT provider_id FROM trellis_platform.oidc_providers \
         WHERE state != 'deleted' \
           AND provider_id > $1 \
           AND ($2::TEXT IS NULL \
             OR strpos(lower(display_name), lower($2)) > 0 \
             OR strpos(lower(issuer), lower($2)) > 0) \
         ORDER BY provider_id \
         LIMIT $3",
    )
    .bind(cursor)
    .bind(input.search.as_deref())
    .bind((limit + 1) as i64)
    .fetch_all(&mut *conn)
    .await?;
    let next_cursor = (ids.len() > limit).then(|| ids[limit - 1].clone());
    let mut items = Vec::with_capacity(ids.len().min(limit));
    for id in ids.into_iter().take(limit) {
        items.push(read_provider(&mut *conn, &id).await?);
    }
    Ok(CursorPage {
        items,
        page: CursorPageInfo { next_cursor },
    })
}

pub(super) async fn enable_provider(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOIDCProviderMutationRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    set_provider_state(store, identity, input, "active", now).await
}

pub(super) async fn disable_provider(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOIDCProviderMutationRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    set_provider_state(store, identity, input, "disabled", now).await
}

pub(super) async fn delete_provider(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOIDCProviderMutationRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    set_provider_state(store, identity, input, "deleted", now).await
}

async fn set_provider_state(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOIDCProviderMutationRequest,
    state: &str,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    let purpose = match state {
        "active" => "rpc.oidcProviders.active",
        "disabled" => "rpc.oidcProviders.disabled",
        _ => "rpc.oidcProviders.deleted",
    };
    let tenant_id = store.tenant_id().to_owned();
    let state_owned = state.to_owned();
    store
        .mutate(purpose, identity, input, now, |tx| {
            let tenant_id = tenant_id.clone();
            let identity = identity.clone();
            let input = input.clone();
            let state = state_owned.clone();
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePrincipals,
                )
                .await?;
                let provider = requested_id(&input.provider_id, &[IdKind::OidcProvider])?;
                let expected =
                    i64::try_from(input.expected_revision.0 .0).map_err(|_| AuthError::Denied)?;
                let changed = sqlx::query(
                    "UPDATE trellis_platform.oidc_providers \
                     SET state = $1, revision = revision + 1, updated_at = $2 \
                     WHERE provider_id = $3 \
                       AND revision = $4 \
                       AND state != 'deleted'",
                )
                .bind(&state)
                .bind(now)
                .bind(&provider)
                .bind(expected)
                .execute(tx.conn())
                .await?
                .rows_affected();
                if changed != 1 {
                    let current: Option<String> = sqlx::query_scalar(
                        "SELECT state FROM trellis_platform.oidc_providers \
                         WHERE provider_id = $1",
                    )
                    .bind(&provider)
                    .fetch_optional(tx.conn())
                    .await?;
                    return Err(match current.as_deref() {
                        None => AuthError::NotFound(format!("no OIDC provider {provider}")),
                        Some("deleted") => AuthError::Invalid(format!(
                            "OIDC provider {provider} is already deleted"
                        )),
                        Some(_) => changed_since(
                            &format!("OIDC provider {provider}"),
                            input.expected_revision.0 .0,
                        ),
                    });
                }
                // The last active provider cannot go while it is the only way in.
                super::sign_in::require_a_way_in(tx.conn(), super::sign_in::Change::Provider)
                    .await?;
                let owners: Vec<String> = sqlx::query_scalar(
                    "SELECT DISTINCT principal_id \
                     FROM trellis_platform.provider_identities \
                     WHERE provider = $1",
                )
                .bind(&provider)
                .fetch_all(tx.conn())
                .await?;
                for owner in owners {
                    super::profiles::write(tx.conn(), &owner, None, now).await?;
                }
                tx.mark_oidc_changed();
                enqueue_scope(
                    tx,
                    &tenant_id,
                    &EnforcementScope::OidcProvider(provider),
                    now,
                )
                .await?;
                Ok(AuthMutationResult {
                    revision: AuthRevision((input.expected_revision.0 .0 + 1).into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

fn page_bounds(page: Option<&CursorQuery>) -> Result<(&str, usize), AuthError> {
    let limit = page.and_then(|page| page.limit).unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AuthError::Invalid("invalid page limit".into()));
    }
    Ok((
        page.and_then(|page| page.cursor.as_deref()).unwrap_or(""),
        limit as usize,
    ))
}

fn stored_mapping_to_api(
    provider_id: &str,
    mapping: StoredOidcRoleMapping,
) -> Result<AuthOIDCRoleMapping, AuthError> {
    let mut role_ids: Vec<String> = mapping.roles.into_iter().map(|r| r.role_id).collect();
    role_ids.sort();
    Ok(AuthOIDCRoleMapping {
        mapping_id: mapping
            .mapping_id
            .parse()
            .map_err(|_| AuthError::Unavailable)?,
        provider_id: provider_id.parse().map_err(|_| AuthError::Unavailable)?,
        external_role: mapping.claim_value,
        role_ids: role_ids
            .iter()
            .map(|role| role.parse().map_err(|_| AuthError::Unavailable))
            .collect::<Result<Vec<_>, _>>()?,
        revision: AuthRevision(mapping.revision.into()),
        extra: Default::default(),
    })
}

pub(super) async fn read_mapping(
    conn: &mut PgConnection,
    mapping: &str,
) -> Result<AuthOIDCRoleMapping, AuthError> {
    let providers: Vec<(String, Value)> = sqlx::query_as(
        "SELECT provider_id, role_mappings_json FROM trellis_platform.oidc_providers",
    )
    .fetch_all(&mut *conn)
    .await?;
    for (provider_id, mappings_json) in providers {
        let stored: Vec<StoredOidcRoleMapping> = serde_json::from_value(mappings_json)?;
        if let Some(found) = stored.into_iter().find(|m| m.mapping_id == mapping) {
            return stored_mapping_to_api(&provider_id, found);
        }
    }
    Err(AuthError::NotFound(format!(
        "no OIDC role mapping {mapping}"
    )))
}

pub(super) async fn delete_mapping(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthOIDCRoleMappingDeleteRequest,
    now: i64,
) -> Result<AuthMutationResult, AuthError> {
    store
        .mutate("rpc.oidcRoleMappings.delete", identity, input, now, |tx| {
            let identity = identity.clone();
            let input = input.clone();
            Box::pin(async move {
                let revision = apply_policy_in_transaction(
                    tx,
                    &identity,
                    &PolicyMutation::OidcMappingDelete {
                        mapping_id: requested_id(&input.mapping_id, &[IdKind::OidcRoleMapping])?,
                        expected_revision: input.expected_revision.0 .0,
                    },
                    now,
                )
                .await?;
                tx.mark_oidc_changed();
                Ok(AuthMutationResult {
                    revision: AuthRevision(revision.into()),
                    enforcement: None,
                    extra: Default::default(),
                })
            })
        })
        .await
}

#[cfg(test)]
#[path = "rpc_users_tests.rs"]
mod tests;
