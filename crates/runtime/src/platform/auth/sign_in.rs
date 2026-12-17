//! How people may sign in to this installation, kept in the Auth store and
//! edited live through `Auth.SignInSettings`. Apps narrow self sign-up further
//! (`Auth.OAuthClients.SignUp.Update`); they never widen what this allows.

use std::sync::Arc;

use sqlx::PgConnection;
use trellis_rs::generated::ParticipantDescriptor;
use trellis_runtime_apis::{__types::trellis::*, apis::trellis_auth_v1::Provider};

use super::postgres::{changed_since, AuthError, Mutation, PostgresAuthorizationStore};
use super::{
    rpc::{caller, mutation, rpc_error},
    Administration,
};

// The stable generated models preserve optional extensions in their open
// fields. Older editors omit this setting, leaving the saved choice intact.
const SKIP_ACCOUNT_CONFIRMATION: &str = "skipAccountConfirmation";

/// The installation's current sign-in settings.
pub(super) async fn read(conn: &mut PgConnection) -> Result<AuthSignInSettings, AuthError> {
    let (local_users, local_sign_up, minimum, revision, skip): (bool, bool, i32, i64, bool) =
        sqlx::query_as(
            "SELECT local_users, local_sign_up, password_min_length, sign_in_revision, \
                    skip_account_confirmation \
             FROM trellis_platform.installation \
             WHERE id = 1",
        )
        .fetch_one(conn)
        .await?;
    Ok(AuthSignInSettings {
        local_users,
        local_sign_up,
        password_min_length: AuthPasswordMinLength(
            u32::try_from(minimum).map_err(|_| AuthError::Unavailable)?,
        ),
        revision: AuthRevision(
            u64::try_from(revision)
                .map_err(|_| AuthError::Unavailable)?
                .into(),
        ),
        extra: [(SKIP_ACCOUNT_CONFIRMATION.to_owned(), skip.into())]
            .into_iter()
            .collect(),
    })
}

/// The change that [`require_a_way_in`] judges, for an error that names it.
pub(super) enum Change {
    Settings,
    Provider,
}

/// Refuses a change that would leave no way to sign in fresh: with local users
/// off, some OIDC provider must stay active. Run it in the transaction making
/// the change, after the change, so concurrent edits to settings and providers
/// cannot each pass alone and together lock everyone out.
pub(super) async fn require_a_way_in(
    conn: &mut PgConnection,
    change: Change,
) -> Result<(), AuthError> {
    if read(conn).await?.local_users {
        return Ok(());
    }
    let providers: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM trellis_platform.oidc_providers WHERE state = 'active')",
    )
    .fetch_one(conn)
    .await?;
    if providers {
        return Ok(());
    }
    Err(AuthError::Invalid(
        match change {
            Change::Settings => {
                "nobody could sign in: no OIDC provider is on, so keep username and password \
                sign-in on or turn a provider on first"
            }
            Change::Provider => {
                "nobody could sign in: this is the last OIDC provider that is on and username \
                and password sign-in is off, so turn username and password on first"
            }
        }
        .into(),
    ))
}

pub(super) async fn update(
    store: &PostgresAuthorizationStore,
    identity: &Mutation,
    input: &AuthSignInSettingsUpdateRequest,
    now: i64,
) -> Result<AuthSignInSettingsGetResponse, AuthError> {
    // Sign-up creates local users.
    if input.local_sign_up && !input.local_users {
        return Err(AuthError::Invalid("local sign-up needs local users".into()));
    }
    let password_min_length = i32::try_from(input.password_min_length.0)
        .map_err(|_| AuthError::Invalid("password minimum length out of range".into()))?;
    let skip = input
        .extra
        .get(SKIP_ACCOUNT_CONFIRMATION)
        .map(|value| {
            value.as_bool().ok_or_else(|| {
                AuthError::Invalid("skipAccountConfirmation must be true or false".into())
            })
        })
        .transpose()?;
    let expected_revision = i64::try_from(input.expected_revision.0 .0)
        .map_err(|_| AuthError::Invalid("expected revision out of range".into()))?;
    store
        .mutate("rpc.signInSettings.update", identity, input, now, |tx| {
            Box::pin(async move {
                PostgresAuthorizationStore::require_administration(
                    tx.conn(),
                    &identity.actor,
                    Administration::ManagePlatform,
                )
                .await?;
                let updated = sqlx::query(
                    "UPDATE trellis_platform.installation \
                     SET local_users = $1, local_sign_up = $2, password_min_length = $3, \
                         skip_account_confirmation = COALESCE($6, skip_account_confirmation), \
                         sign_in_revision = sign_in_revision + 1, sign_in_updated_at = $4 \
                     WHERE id = 1 AND sign_in_revision = $5",
                )
                .bind(input.local_users)
                .bind(input.local_sign_up)
                .bind(password_min_length)
                .bind(now)
                .bind(expected_revision)
                .bind(skip)
                .execute(tx.conn())
                .await?;
                if updated.rows_affected() != 1 {
                    return Err(changed_since(
                        "sign-in settings",
                        input.expected_revision.0 .0,
                    ));
                }
                require_a_way_in(tx.conn(), Change::Settings).await?;
                Ok(AuthSignInSettingsGetResponse {
                    settings: read(tx.conn()).await?,
                    extra: Default::default(),
                })
            })
        })
        .await
}

pub(super) fn register_rpc<P: ParticipantDescriptor>(
    provider: &mut Provider<'_, P>,
    store: Arc<PostgresAuthorizationStore>,
) {
    let getter = store.clone();
    provider.register_sign_in_settings_get(move |context, _| {
        let store = getter.clone();
        async move {
            let actor =
                caller(&context, Some(Administration::ManagePlatform)).map_err(rpc_error)?;
            let mut conn = store
                .pool()
                .acquire()
                .await
                .map_err(|e| rpc_error(e.into()))?;
            PostgresAuthorizationStore::require_administration(
                &mut conn,
                &actor,
                Administration::ManagePlatform,
            )
            .await
            .map_err(rpc_error)?;
            let settings = read(&mut conn).await.map_err(rpc_error)?;
            Ok(AuthSignInSettingsGetResponse {
                settings,
                extra: Default::default(),
            })
        }
    });
    provider.register_sign_in_settings_update(move |context, input| {
        let store = store.clone();
        async move {
            let identity = mutation(
                &context,
                &input.idempotency_key,
                Some(Administration::ManagePlatform),
                &input,
            )
            .map_err(rpc_error)?;
            update(&store, &identity, &input, crate::clock::unix_now())
                .await
                .map_err(rpc_error)
        }
    });
}
