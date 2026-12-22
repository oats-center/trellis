pub(crate) fn verify_proof_digest(
    proof: &str,
    digest: &[u8],
    public_key: &str,
) -> Result<(), &'static str> {
    // One parsed public key per worker. A hit saves point decoding only:
    // the exact key bytes and each individual signature are still checked.
    use ed25519_dalek::VerifyingKey;
    use std::cell::Cell;
    thread_local! {
        static LAST_KEY: Cell<Option<VerifyingKey>> = const { Cell::new(None) };
    }
    let bytes = decode_proof_field(public_key, "public key must be canonical base64url")?;
    let key = match LAST_KEY.get() {
        Some(key) if key.as_bytes() == &bytes => key,
        _ => {
            let parsed =
                VerifyingKey::from_bytes(&bytes).map_err(|_| "invalid Ed25519 public key")?;
            LAST_KEY.set(Some(parsed));
            parsed
        }
    };
    verify_provider_proof(proof, digest, &key)
}

fn decode_proof_field<const N: usize>(
    value: &str,
    error: &'static str,
) -> Result<[u8; N], &'static str> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    // NO_PAD also rejects noncanonical trailing bits. Decode directly
    // into the key or signature without allocating or re-encoding it.
    let mut bytes = [0; N];
    if URL_SAFE_NO_PAD.decode_slice(value, &mut bytes) != Ok(N) {
        return Err(error);
    }
    Ok(bytes)
}

pub(crate) fn verify_provider_proof(
    proof: &str,
    digest: &[u8],
    key: &ed25519_dalek::VerifyingKey,
) -> Result<(), &'static str> {
    let digest: [u8; 32] = digest
        .try_into()
        .map_err(|_| "proof digest must be 32 bytes")?;
    let signature = decode_proof_field(proof, "proof must be canonical base64url")?;
    key.verify_strict(&digest, &ed25519_dalek::Signature::from_bytes(&signature))
        .map_err(|_| "provider signature verification failed")
}
