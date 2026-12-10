//! Shared HMAC DPoP nonce window derived from a secret persisted in
//! `trellis_platform.installation.sealed_dpop_nonce_secret`.
//!
//! All active-active replicas derive identical 60-second nonce buckets from
//! the same installation secret without per-request database writes, accepting
//! both the current and immediately preceding 60-second buckets.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ring::hmac;

use super::super::postgres::{AuthError, PostgresAuthorizationStore};
use super::super::queries::installation::{
    ensure_sealed_dpop_nonce_secret, load_sealed_dpop_nonce_secret,
};

/// AEAD kind used to seal `installation.sealed_dpop_nonce_secret`.
pub(super) const DPOP_NONCE_SEAL_KIND: &str = "dpop_nonce_secret";
/// AEAD key used to seal `installation.sealed_dpop_nonce_secret`.
pub(super) const DPOP_NONCE_SEAL_KEY: &str = "installation";

const NONCE_WINDOW_SECONDS: i64 = 60;
const NONCE_DOMAIN_PREFIX: &[u8] = b"trellis.dpop.nonce.v1:";

/// Shared HMAC DPoP nonce validator and challenger across all replicas.
pub(super) struct DpopNonces {
    key: hmac::Key,
}

impl DpopNonces {
    /// Loads the shared 32-byte HMAC secret from `trellis_platform.installation`
    /// or atomically initializes it on first startup.
    pub(super) async fn load_or_init(
        store: &PostgresAuthorizationStore,
    ) -> Result<Self, AuthError> {
        let mut conn = store.pool().acquire().await?;
        let sealed = match load_sealed_dpop_nonce_secret(&mut conn).await? {
            Some(existing) => existing,
            None => {
                let mut candidate = [0u8; 32];
                getrandom::fill(&mut candidate).map_err(|_| AuthError::Unavailable)?;
                let sealed_candidate =
                    store.seal_bytes(DPOP_NONCE_SEAL_KIND, DPOP_NONCE_SEAL_KEY, &candidate)?;
                ensure_sealed_dpop_nonce_secret(&mut conn, &sealed_candidate).await?
            }
        };
        let secret = store.unseal_bytes(DPOP_NONCE_SEAL_KIND, DPOP_NONCE_SEAL_KEY, &sealed)?;
        let secret: [u8; 32] = secret.try_into().map_err(|_| AuthError::Unavailable)?;
        Ok(Self::from_secret(&secret))
    }

    /// Constructs a nonce validator from a 32-byte shared HMAC secret.
    pub(super) fn from_secret(secret: &[u8; 32]) -> Self {
        Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, secret),
        }
    }

    fn nonce_for_bucket(&self, bucket: i64) -> String {
        let mut ctx = hmac::Context::with_key(&self.key);
        ctx.update(NONCE_DOMAIN_PREFIX);
        ctx.update(&bucket.to_be_bytes());
        URL_SAFE_NO_PAD.encode(ctx.sign().as_ref())
    }

    /// Returns the current 60-second bucket's DPoP nonce for `now_secs`.
    pub(super) fn current(&self, now_secs: i64) -> String {
        self.nonce_for_bucket(now_secs.div_euclid(NONCE_WINDOW_SECONDS))
    }

    /// Returns a challenge only for an absent or expired nonce. This operation
    /// never claims a proof identifier or changes OAuth artifact state.
    pub(super) fn check(&self, nonce: Option<&str>, now_secs: i64) -> Option<String> {
        let bucket = now_secs.div_euclid(NONCE_WINDOW_SECONDS);
        let current = self.nonce_for_bucket(bucket);
        let previous = self.nonce_for_bucket(bucket - 1);
        let accepted = nonce.is_some_and(|candidate| {
            let bytes = candidate.as_bytes();
            ct_eq(bytes, current.as_bytes()) || ct_eq(bytes, previous.as_bytes())
        });
        (!accepted).then_some(current)
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicas_with_same_secret_share_nonces_and_bounded_overlap() {
        let secret = [0x42u8; 32];
        let replica_a = DpopNonces::from_secret(&secret);
        let replica_b = DpopNonces::from_secret(&secret);

        let start = 1_700_000_040i64; // bucket N (offset 0 within 60s window)
        let first = replica_a.check(None, start).unwrap();
        assert_eq!(URL_SAFE_NO_PAD.decode(&first).unwrap().len(), 32);
        // Second replica accepts the first replica's nonce in the same bucket
        // and throughout the next 60s overlap bucket.
        assert!(replica_b.check(Some(&first), start).is_none());
        assert!(replica_b.check(Some(&first), start + 60).is_none());
        assert!(replica_b.check(Some(&first), start + 119).is_none());

        let second = replica_b.check(None, start + 60).unwrap();
        assert_ne!(first, second);
        assert!(replica_a.check(Some(&second), start + 60).is_none());
        assert!(replica_a.check(Some(&second), start + 120).is_none());

        // After two full 60s windows, the first nonce is rejected.
        let third = replica_a.check(Some(&first), start + 120).unwrap();
        assert_ne!(third, second);
        assert!(replica_b.check(Some(&second), start + 120).is_none());
        assert!(replica_b.check(Some(&second), start + 180).is_some());
    }
}
