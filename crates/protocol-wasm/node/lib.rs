//! Node-API bindings for signature verification and Live DATA signing.
use napi::bindgen_prelude::Uint8Array;
use napi_derive::napi;

#[path = "../src/proof.rs"]
mod proof;

/// Check one signature over its domain-separated digest.
#[napi]
pub fn verify_proof_digest(
    proof: String,
    digest: Uint8Array,
    public_key: String,
) -> napi::Result<()> {
    proof::verify_proof_digest(&proof, &digest, &public_key).map_err(napi::Error::from_reason)
}

/// A session-scoped Ed25519 key for signing Live DATA digests.
#[napi]
pub struct LiveDataSigner(ed25519_dalek::SigningKey);

#[napi]
impl LiveDataSigner {
    /// Import the provider's ephemeral session seed once.
    #[napi(constructor)]
    pub fn new(seed: Uint8Array) -> napi::Result<Self> {
        let seed = seed
            .as_ref()
            .try_into()
            .map_err(|_| napi::Error::from_reason("expected a 32-byte session seed"))?;
        Ok(Self(ed25519_dalek::SigningKey::from_bytes(seed)))
    }

    /// Sign the exact domain-separated digest supplied by the provider.
    #[napi]
    pub fn sign_digest(&self, digest: Uint8Array) -> napi::Result<napi::bindgen_prelude::Buffer> {
        use ed25519_dalek::Signer as _;
        if digest.len() != 32 {
            return Err(napi::Error::from_reason("expected a 32-byte proof digest"));
        }
        Ok(self.0.sign(&digest).to_bytes().to_vec().into())
    }
}
