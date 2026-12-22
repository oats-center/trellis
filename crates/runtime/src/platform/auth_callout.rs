//! Store-backed NATS admission. Application authority is never a CONNECT token.

use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_nats::HeaderMap;
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine as _,
};
use futures_util::StreamExt as _;
use nats_jwt_rs::{
    authorization::{AuthRequest, AuthResponse},
    types::{Permission, Permissions, ResponsePermission},
    user::User,
    Claims,
};
use nkeys::{KeyPair, KeyPairType, XKey};
use serde::{Deserialize, Serialize};
use trellis_protocol::TransportAuthorizationV1;

use super::auth::{AuthError, PostgresAuthorizationStore};
use crate::{shutdown::StopHandle, supervisor::RuntimeError};

const AUTH_CALLOUT_SUBJECT: &str = "$SYS.REQ.USER.AUTH";
const DISCONNECT_SUBJECT: &str = "$SYS.ACCOUNT.*.DISCONNECT";
// Concurrent CONNECT writers can force one another to repeat the whole
// serializable admission. Leave room for signed context reads and disconnects
// in the database pool while excess requests wait on the subscription.
const MAX_CONCURRENT_REQUESTS: usize = 4;
const ADMISSION_TIMEOUT: Duration = Duration::from_secs(30);

// TLS client certificates are optional NATS telemetry, not Trellis admission
// evidence. The upstream ClientTLS model incorrectly requires them. Consume
// only that field here while Claims::decode still verifies the original JWT.
#[derive(Clone, Deserialize, Serialize)]
struct CalloutRequest {
    #[serde(default, rename = "client_tls", skip_serializing)]
    _client_tls: Option<serde::de::IgnoredAny>,
    #[serde(flatten)]
    request: AuthRequest,
}

impl nats_jwt_rs::Claim for CalloutRequest {
    fn validate() {
        <AuthRequest as nats_jwt_rs::Claim>::validate();
    }
}

#[derive(Deserialize)]
struct DisconnectEvent {
    server: Option<DisconnectedServer>,
    client: Option<DisconnectedClient>,
}
#[derive(Deserialize)]
struct DisconnectedServer {
    id: Option<String>,
}
#[derive(Deserialize)]
struct DisconnectedClient {
    id: Option<u64>,
    #[serde(alias = "user", alias = "userNkey")]
    user_nkey: Option<String>,
}

/// One tenant account registered with [`AuthCallout`].
#[derive(Clone)]
pub(crate) struct TenantCalloutTarget {
    pub(crate) tenant_id: String,
    pub(crate) account: String,
    pub(crate) signing_key: Arc<KeyPair>,
    pub(crate) store: Arc<PostgresAuthorizationStore>,
    pub(crate) enabled: bool,
}

impl std::fmt::Debug for TenantCalloutTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantCalloutTarget")
            .field("tenant_id", &self.tenant_id)
            .field("account", &self.account)
            .field("enabled", &self.enabled)
            .finish_non_exhaustive()
    }
}

/// Live-updated registry mapping NATS account public keys (`transportAudience`)
/// to their tenant [`PostgresAuthorizationStore`] and signing key.
#[derive(Clone, Debug, Default)]
pub(crate) struct CalloutRegistry {
    targets: Arc<RwLock<BTreeMap<String, TenantCalloutTarget>>>,
}

impl CalloutRegistry {
    pub(crate) fn new(default_target: TenantCalloutTarget) -> Self {
        let mut map = BTreeMap::new();
        map.insert(default_target.account.clone(), default_target);
        Self {
            targets: Arc::new(RwLock::new(map)),
        }
    }

    pub(crate) fn register(&self, target: TenantCalloutTarget) {
        let mut guard = self.targets.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(target.account.clone(), target);
    }

    pub(crate) fn register_from_seed(
        &self,
        tenant_id: String,
        account: String,
        signing_seed: &str,
        store: Arc<PostgresAuthorizationStore>,
        enabled: bool,
    ) -> Result<(), AuthError> {
        let signing_key = Arc::new(account_key(signing_seed)?);
        self.register(TenantCalloutTarget {
            tenant_id,
            account,
            signing_key,
            store,
            enabled,
        });
        Ok(())
    }

    pub(crate) fn set_enabled(&self, account: &str, enabled: bool) {
        let mut guard = self.targets.write().unwrap_or_else(|e| e.into_inner());
        if let Some(target) = guard.get_mut(account) {
            target.enabled = enabled;
        }
    }

    pub(crate) fn unregister(&self, account: &str) {
        let mut guard = self.targets.write().unwrap_or_else(|e| e.into_inner());
        guard.remove(account);
    }

    pub(crate) fn get(&self, account: &str) -> Option<TenantCalloutTarget> {
        let guard = self.targets.read().unwrap_or_else(|e| e.into_inner());
        guard.get(account).cloned()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CalloutKeys {
    auth_signing_key: Arc<KeyPair>,
    target_signing_key: Arc<KeyPair>,
    xkey: XKey,
    auth_account: String,
    target_account: String,
    sentinel_public_key: String,
}

impl CalloutKeys {
    pub(crate) fn from_secrets(
        callout: &crate::ResolvedNatsAuthCalloutConfig,
        auth_user_jwt: &str,
        target_user_jwt: &str,
    ) -> Result<Self, AuthError> {
        let auth_signing_key = account_key(&callout.issuer_signing_seed)?;
        let target_signing_key = account_key(&callout.target_signing_seed)?;
        let auth_account = issuer_account(&user_claims(auth_user_jwt)?);
        let target_account = issuer_account(&user_claims(target_user_jwt)?);
        let sentinel_public_key = callout.sentinel_public_key.clone();
        if !is_nkey(&sentinel_public_key, KeyPairType::User) {
            return Err(AuthError::Denied);
        }
        let xkey = XKey::from_seed(&callout.xkey_seed).map_err(|_| AuthError::Denied)?;
        Ok(Self {
            auth_signing_key: Arc::new(auth_signing_key),
            target_signing_key: Arc::new(target_signing_key),
            xkey,
            auth_account,
            target_account,
            sentinel_public_key,
        })
    }

    pub(crate) fn target_account(&self) -> &str {
        &self.target_account
    }

    pub(crate) fn default_registry(
        &self,
        store: Arc<PostgresAuthorizationStore>,
    ) -> CalloutRegistry {
        CalloutRegistry::new(TenantCalloutTarget {
            tenant_id: super::auth::tenants::DEFAULT_TENANT_ID.to_owned(),
            account: self.target_account.clone(),
            signing_key: Arc::clone(&self.target_signing_key),
            store,
            enabled: true,
        })
    }

    fn validate_sentinel(&self, jwt: &str) -> Result<(), AuthError> {
        let claims = Claims::<User>::decode(jwt).map_err(|_| AuthError::Denied)?;
        let permissions = &claims.payload().permissions.permissions;
        let issued_by_account =
            claims.iss == self.auth_account && claims.payload().issuer_account.is_none();
        let issued_by_signer = claims.iss == self.auth_signing_key.public_key()
            && claims.payload().issuer_account.as_deref() == Some(self.auth_account.as_str());
        if !(issued_by_account || issued_by_signer)
            || claims.sub != self.sentinel_public_key
            || claims.exp.is_some()
            || claims.payload().permissions.bearer_token != Some(true)
            || !permissions.publish.allow.is_empty()
            || permissions.publish.deny != [">"]
            || !permissions.subscribe.allow.is_empty()
            || permissions.subscribe.deny != [">"]
            || permissions.resp.is_some()
        {
            return Err(AuthError::Denied);
        }
        Ok(())
    }

    fn authorized_user_jwt_for(
        target_account: &str,
        target_signing_key: &KeyPair,
        user_nkey: &str,
        policy: &TransportAuthorizationV1,
        attachment: &str,
    ) -> Result<String, AuthError> {
        policy.validate()?;
        if policy.account != target_account {
            return Err(AuthError::Denied);
        }
        let mut claims =
            User::new_claims(format!("trellis.auth.v1:{attachment}"), user_nkey.into());
        claims.aud = Some(target_account.to_owned());
        claims.exp = policy.hard_expires_at;
        let payload = claims.payload_mut();
        payload.issuer_account = Some(target_account.to_owned());
        payload.permissions.permissions = Permissions {
            publish: Permission {
                allow: policy.publish_allow.clone(),
                deny: Vec::new(),
            },
            subscribe: Permission {
                allow: policy.subscribe_allow.clone(),
                deny: Vec::new(),
            },
            resp: policy
                .response
                .as_ref()
                .map(|response| {
                    Ok::<_, AuthError>(ResponsePermission {
                        max_messages: i64::try_from(response.max_messages)
                            .map_err(|_| AuthError::Denied)?,
                        ttl: Duration::from_millis(response.ttl_ms),
                    })
                })
                .transpose()?,
        };
        claims
            .encode(target_signing_key)
            .map_err(|_| AuthError::Unavailable)
    }

    #[cfg(test)]
    fn authorized_user_jwt(
        &self,
        user_nkey: &str,
        policy: &TransportAuthorizationV1,
        attachment: &str,
    ) -> Result<String, AuthError> {
        Self::authorized_user_jwt_for(
            &self.target_account,
            &self.target_signing_key,
            user_nkey,
            policy,
            attachment,
        )
    }

    fn response(
        &self,
        request: &AuthRequest,
        result: Result<String, &str>,
    ) -> Result<Vec<u8>, AuthError> {
        let mut claims = AuthResponse::generic_claim(request.user_nkey.clone());
        claims.aud = Some(request.server.id.clone());
        let response = claims.payload_mut();
        response.issuer_account = Some(self.auth_account.clone());
        match result {
            Ok(jwt) => response.jwt = jwt,
            Err(code) => response.error = code.into(),
        }
        Ok(claims
            .encode(&self.auth_signing_key)
            .map_err(|_| AuthError::Unavailable)?
            .into_bytes())
    }
}

pub(crate) struct AuthCallout {
    subscriber: async_nats::Subscriber,
    disconnects: async_nats::Subscriber,
    client: async_nats::Client,
    registry: CalloutRegistry,
    keys: CalloutKeys,
}

impl AuthCallout {
    pub(crate) async fn start(
        client: async_nats::Client,
        system: async_nats::Client,
        store: Arc<PostgresAuthorizationStore>,
        keys: CalloutKeys,
    ) -> Result<Self, AuthError> {
        let registry = keys.default_registry(store);
        Self::start_with_registry(client, system, registry, keys).await
    }

    pub(crate) async fn start_with_registry(
        client: async_nats::Client,
        system: async_nats::Client,
        registry: CalloutRegistry,
        keys: CalloutKeys,
    ) -> Result<Self, AuthError> {
        let subscriber = client
            .queue_subscribe(AUTH_CALLOUT_SUBJECT, "trellis".into())
            .await
            .map_err(|_| AuthError::Unavailable)?;
        let disconnects = system
            .subscribe(DISCONNECT_SUBJECT)
            .await
            .map_err(|_| AuthError::Unavailable)?;
        client.flush().await.map_err(|_| AuthError::Unavailable)?;
        system.flush().await.map_err(|_| AuthError::Unavailable)?;
        Ok(Self {
            subscriber,
            disconnects,
            client,
            registry,
            keys,
        })
    }

    pub(crate) fn registry(&self) -> &CalloutRegistry {
        &self.registry
    }

    pub(crate) async fn run(mut self, stop: StopHandle) -> Result<(), RuntimeError> {
        let mut requests = tokio::task::JoinSet::new();
        // Recording a disconnect runs beside the callouts, so one the database
        // refuses for a while is tried again without holding up sign-ins.
        let mut disconnecting = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                ()=stop.stopped()=>break,
                Some(_)=disconnecting.join_next(),if !disconnecting.is_empty()=>{}
                completed=requests.join_next(),if !requests.is_empty()=> {
                    if let Some(result) = completed {
                        if let Err(error) =
                            result.map_err(|error| RuntimeError::Platform(error.to_string()))?
                        {
                            tracing::warn!(%error,"callout request rejected or response unavailable");
                        }
                    }
                }
                message=self.subscriber.next(),if requests.len()<MAX_CONCURRENT_REQUESTS=> {
                    let Some(message) = message else {
                        return Err(RuntimeError::Platform(
                            "authorization callout subscription closed".into(),
                        ));
                    };
                    let client = self.client.clone();
                    let registry = self.registry.clone();
                    let keys = self.keys.clone();
                    requests.spawn(async move { process(client, registry, keys, message).await });
                }
                message=self.disconnects.next()=> {
                    let Some(message) = message else {
                        return Err(RuntimeError::Platform(
                            "authorization disconnect subscription closed".into(),
                        ));
                    };
                    let Ok(event) = serde_json::from_slice::<DisconnectEvent>(&message.payload)
                    else {
                        continue;
                    };
                    if let (
                        Some(DisconnectedServer { id: Some(server) }),
                        Some(DisconnectedClient {
                            id: Some(cid),
                            user_nkey: Some(key),
                        }),
                    ) = (event.server, event.client)
                    {
                        let Some(account) = message
                            .subject
                            .as_str()
                            .strip_prefix("$SYS.ACCOUNT.")
                            .and_then(|rest| rest.strip_suffix(".DISCONNECT"))
                        else {
                            continue;
                        };
                        let Some(target) = self.registry.get(account) else {
                            continue;
                        };
                        let store = target.store;
                        let now = crate::clock::unix_now();
                        disconnecting.spawn(async move {
                            let recorded = trellis_runtime_support::retry(
                                trellis_runtime_support::Backoff::default(),
                                || {
                                    let (closing, on, nkey) =
                                        (store.clone(), server.clone(), key.clone());
                                    async move {
                                        closing
                                            .disconnect_attachment(&on, cid, &nkey, now)
                                            .await
                                    }
                                },
                                AuthError::storage_failure,
                                |error, delay| {
                                    tracing::warn!(
                                        %error,
                                        retry_in_ms = delay.as_millis(),
                                        "disconnect not recorded yet; trying again"
                                    );
                                },
                                std::future::pending(),
                            )
                            .await;
                            if let Err(
                                trellis_runtime_support::Halted::Permanent(error)
                                | trellis_runtime_support::Halted::Unusable(error)
                                | trellis_runtime_support::Halted::Stopped(error),
                            ) = recorded
                            {
                                tracing::error!(
                                    %error,
                                    server_id = %server,
                                    client_id = cid,
                                    "disconnect not recorded: trying again cannot succeed"
                                );
                            }
                        });
                    }
                }
            }
        }
        if let Err(error) = self.subscriber.unsubscribe().await {
            tracing::warn!(%error, "callout unsubscribe failed during shutdown");
        }
        let drained = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(completed) = requests.join_next().await {
                match completed {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "callout request rejected or response unavailable");
                    }
                    Err(error) => {
                        return Err(RuntimeError::Platform(error.to_string()));
                    }
                }
            }
            Ok::<(), RuntimeError>(())
        })
        .await;
        disconnecting.abort_all();
        match drained {
            Ok(result) => result,
            Err(_) => {
                requests.abort_all();
                Ok(())
            }
        }
    }
}

async fn process(
    client: async_nats::Client,
    registry: CalloutRegistry,
    keys: CalloutKeys,
    message: async_nats::Message,
) -> Result<(), AuthError> {
    let Some(reply) = message.reply else {
        return Ok(());
    };
    let xkey = server_xkey(message.headers.as_ref())?;
    let decrypted = keys
        .xkey
        .open(&message.payload, &xkey)
        .map_err(|_| AuthError::Denied)?;
    let claims = Claims::<CalloutRequest>::decode(
        std::str::from_utf8(&decrypted).map_err(|_| AuthError::Denied)?,
    )
    .map_err(|_| AuthError::Denied)?;
    let request = &claims.payload().request;
    let now = crate::clock::unix_now();
    let default_skew = registry
        .get(&keys.target_account)
        .map(|target| target.store.settings.clock_skew_seconds)
        .unwrap_or(30);
    if claims.iss != request.server.id
        || claims.sub != keys.auth_account
        || claims.aud.as_deref() != Some("nats-authorization-request")
        || claims.exp.is_none_or(|expiry| expiry <= now)
        || claims.nbf.is_some_and(|time| time > now)
        || claims.iat > now.saturating_add(i64::from(default_skew)) as u64
        || request.server.xkey.as_deref() != Some(xkey.public_key().as_str())
        || request.client_info.id == 0
        || request.client_info.host.is_empty()
        || request.client_info.nonce.is_empty()
        || !is_nkey(&request.server.id, KeyPairType::Server)
        || !is_nkey(&request.user_nkey, KeyPairType::User)
    {
        return Err(AuthError::Denied);
    }
    let request = request.clone();
    let signing = keys.clone();
    let admission = async move {
        let connect = &request.connect_opts;
        let ephemeral = connect.nkey.as_deref().ok_or(AuthError::Denied)?;
        signing.validate_sentinel(connect.jwt.as_deref().ok_or(AuthError::Denied)?)?;
        verify_nats_nonce_signature(
            ephemeral,
            &request.client_info.nonce,
            connect.sig.as_deref().ok_or(AuthError::Denied)?,
        )?;
        let token = connect.auth_token.as_deref().ok_or(AuthError::Denied)?;
        let target_account = extract_transport_audience(token.as_bytes())?;
        let target = registry.get(&target_account).ok_or(AuthError::Denied)?;
        if !target.enabled {
            return Err(AuthError::Denied);
        }
        let (attachment, policy) = target
            .store
            .admit_connection(
                token.as_bytes(),
                ephemeral,
                &request.user_nkey,
                (
                    &request.server.id,
                    request.client_info.id,
                    &request.client_info.nonce,
                ),
                crate::clock::unix_now(),
            )
            .await?;
        CalloutKeys::authorized_user_jwt_for(
            &target.account,
            &target.signing_key,
            &request.user_nkey,
            &policy,
            &attachment.attachment_id,
        )
    };
    let result = match tokio::time::timeout(ADMISSION_TIMEOUT, admission).await {
        Ok(result) => result,
        Err(_) => Err(AuthError::Unavailable),
    };
    let response = match result {
        Ok(jwt) => keys.response(&claims.payload().request, Ok(jwt))?,
        Err(error) => {
            tracing::debug!(%error,"NATS admission denied");
            keys.response(&claims.payload().request, Err(denial_code(&error)))?
        }
    };
    let encrypted = keys
        .xkey
        .seal(&response, &xkey)
        .map_err(|_| AuthError::Unavailable)?;
    client
        .publish(reply, encrypted.into())
        .await
        .map_err(|_| AuthError::Unavailable)
}

fn extract_transport_audience(credential: &[u8]) -> Result<String, AuthError> {
    if credential.is_empty() || credential.len() > 64 * 1024 {
        return Err(AuthError::Denied);
    }
    let selector: serde_json::Value =
        serde_json::from_slice(credential).map_err(|_| AuthError::Denied)?;
    selector
        .pointer("/credential/transportAudience")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or(AuthError::Denied)
}

fn denial_code(error: &AuthError) -> &'static str {
    match error {
        AuthError::Denied
        | AuthError::DeniedNeeding(_)
        | AuthError::NotFound(_)
        | AuthError::Hidden(..)
        | AuthError::Retired
        | AuthError::RequiredMissing
        | AuthError::Protocol(_)
        | AuthError::Json(_) => "not_authorized",
        _ => "unavailable",
    }
}
fn server_xkey(headers: Option<&HeaderMap>) -> Result<XKey, AuthError> {
    let value = headers
        .and_then(|headers| headers.get("Nats-Server-Xkey"))
        .ok_or(AuthError::Denied)?;
    XKey::from_public_key(value.as_ref()).map_err(|_| AuthError::Denied)
}
fn verify_nats_nonce_signature(nkey: &str, nonce: &str, signature: &str) -> Result<(), AuthError> {
    let key = KeyPair::from_public_key(nkey).map_err(|_| AuthError::Denied)?;
    if key.key_pair_type() != KeyPairType::User {
        return Err(AuthError::Denied);
    }
    let signature = STANDARD
        .decode(signature)
        .or_else(|_| URL_SAFE_NO_PAD.decode(signature))
        .map_err(|_| AuthError::Denied)?;
    key.verify(nonce.as_bytes(), &signature)
        .map_err(|_| AuthError::Denied)
}
fn is_nkey(value: &str, kind: KeyPairType) -> bool {
    KeyPair::from_public_key(value).is_ok_and(|key| key.key_pair_type() == kind)
}
fn account_key(seed: &str) -> Result<KeyPair, AuthError> {
    let key = KeyPair::from_seed(seed).map_err(|_| AuthError::Denied)?;
    if key.key_pair_type() != KeyPairType::Account {
        return Err(AuthError::Denied);
    }
    Ok(key)
}
fn user_claims(jwt: &str) -> Result<Claims<User>, AuthError> {
    Claims::<User>::decode(jwt).map_err(|_| AuthError::Denied)
}
fn issuer_account(claims: &Claims<User>) -> String {
    claims
        .payload()
        .issuer_account
        .clone()
        .unwrap_or_else(|| claims.iss.clone())
}
#[cfg(test)]
mod tests {
    use super::*;
    use trellis_protocol::TRANSPORT_AUTHORIZATION_FORMAT_V1;

    #[test]
    fn decodes_go_tls_callouts_without_client_certificates(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Official github.com/nats-io/jwt/v2 v2.8.2 signed this request with
        // ClientTLS{Version: "1.3", Cipher: "TLS_AES_128_GCM_SHA256"} and no
        // mutual-TLS certificates. No private key or usable credential is retained.
        let token = include_str!("fixtures/nats_tls_callout.jwt").trim();
        let claims = Claims::<CalloutRequest>::decode(token)?;
        assert_eq!(
            claims.payload().request.connect_opts.auth_token.as_deref(),
            Some("fixture-not-a-credential")
        );

        let parts: Vec<_> = token.split('.').collect();
        let mut payload: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1])?)?;
        payload["nats"]["client_tls"]["cipher"] = "modified TLS telemetry".into();
        let tampered = format!(
            "{}.{}.{}",
            parts[0],
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload)?),
            parts[2]
        );
        assert!(Claims::<CalloutRequest>::decode(&tampered).is_err());
        Ok(())
    }

    #[test]
    fn nonce_and_account_signing_boundaries() -> Result<(), Box<dyn std::error::Error>> {
        let keys = CalloutKeys {
            auth_signing_key: Arc::new(KeyPair::new_account()),
            target_signing_key: Arc::new(KeyPair::new_account()),
            xkey: XKey::new(),
            auth_account: KeyPair::new_account().public_key(),
            target_account: KeyPair::new_account().public_key(),
            sentinel_public_key: KeyPair::new_user().public_key(),
        };
        let session = KeyPair::new_user();
        let nonce = "actual-server-nonce";
        let signature = URL_SAFE_NO_PAD.encode(session.sign(nonce.as_bytes())?);
        verify_nats_nonce_signature(&session.public_key(), nonce, &signature)?;
        assert!(verify_nats_nonce_signature(
            &session.public_key(),
            "another-server-nonce",
            &signature
        )
        .is_err());
        assert!(
            verify_nats_nonce_signature(&KeyPair::new_user().public_key(), nonce, &signature)
                .is_err()
        );
        let user = KeyPair::new_user().public_key();
        let policy = TransportAuthorizationV1 {
            format: TRANSPORT_AUTHORIZATION_FORMAT_V1.into(),
            account: keys.target_account.clone(),
            publish_allow: vec!["rpc.v1.example".into()],
            subscribe_allow: vec!["_INBOX.example.>".into()],
            response: None,
            hard_expires_at: Some(200),
        };
        let jwt = keys.authorized_user_jwt(&user, &policy, "AT01ARZ3NDEKTSV4RRFFQ69G5FAV")?;
        let decoded = Claims::<User>::decode(&jwt)?;
        assert_eq!(decoded.iss, keys.target_signing_key.public_key());
        assert_eq!(
            decoded.payload().issuer_account.as_deref(),
            Some(keys.target_account.as_str())
        );
        assert_eq!(
            decoded.payload().permissions.permissions.publish.allow,
            policy.publish_allow
        );
        let mut request = AuthRequest {
            user_nkey: user,
            ..Default::default()
        };
        request.server.id = KeyPair::new_server().public_key();
        let response = keys.response(&request, Ok(jwt))?;
        let response = std::str::from_utf8(&response)?;
        let (signed, signature) = response.rsplit_once('.').unwrap();
        KeyPair::from_public_key(&keys.auth_signing_key.public_key())?
            .verify(signed.as_bytes(), &URL_SAFE_NO_PAD.decode(signature)?)?;
        let (_, payload) = signed.split_once('.').unwrap();
        let decoded: serde_json::Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload)?)?;
        assert_eq!(decoded["iss"], keys.auth_signing_key.public_key());
        assert_eq!(decoded["aud"], request.server.id);
        assert_eq!(decoded["nats"]["issuer_account"], keys.auth_account);
        Ok(())
    }
}
