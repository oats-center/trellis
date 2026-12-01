//! Direct CONNECT identity possession and target/runtime isolation.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;
use sha2::{Digest as _, Sha256};
use trellis_protocol::{
    sign_provisioned_admission, verify_provisioned_admission, ProvisionedAdmission,
    TransportPublicKey, PROVISIONED_ADMISSION_FORMAT_V1,
};

#[test]
fn provisioned_possession_cannot_move_to_another_installation_account_or_runtime_key() {
    let identity = SigningKey::from_bytes(&[11; 32]);
    let public = URL_SAFE_NO_PAD.encode(identity.verifying_key().as_bytes());
    let session = nkeys::KeyPair::new_user();
    let expected_key = TransportPublicKey::nkey_ed25519(session.public_key());
    let instance = "IN01JY0000000000000000000001";
    let credential = ProvisionedAdmission {
        format: PROVISIONED_ADMISSION_FORMAT_V1.into(),
        trellis_instance_id: instance.into(),
        transport_audience: "application-account".into(),
        credential_id: URL_SAFE_NO_PAD.encode(Sha256::digest(identity.verifying_key().as_bytes())),
        runtime_id: URL_SAFE_NO_PAD.encode([17; 16]),
        transport_public_key: expected_key.clone(),
        issued_at: 1_000,
        expires_at: 1_060,
    };
    let signed = sign_provisioned_admission(credential.clone(), &identity).unwrap();
    let bytes = serde_json::to_vec(&signed).unwrap();
    let verify =
        |bytes: &[u8],
         public: &str,
         instance: &str,
         audience: &str,
         key: &TransportPublicKey,
         now| { verify_provisioned_admission(bytes, public, instance, audience, key, now) };
    assert!(verify(
        &bytes,
        &public,
        instance,
        "application-account",
        &expected_key,
        1_000
    )
    .is_ok());
    let raw_key_pair = SigningKey::from_bytes(&[13; 32]);
    let ed25519_key = TransportPublicKey::ed25519(
        URL_SAFE_NO_PAD.encode(raw_key_pair.verifying_key().as_bytes()),
    );
    let mtls_key = TransportPublicKey::mtls(
        URL_SAFE_NO_PAD.encode(Sha256::digest(raw_key_pair.verifying_key().as_bytes())),
    );
    for scheme_key in [&ed25519_key, &mtls_key] {
        let mut scheme_credential = credential.clone();
        scheme_credential.transport_audience = "https://gateway.example".into();
        scheme_credential.transport_public_key = scheme_key.clone();
        let scheme_signed = sign_provisioned_admission(scheme_credential, &identity).unwrap();
        let scheme_bytes = serde_json::to_vec(&scheme_signed).unwrap();
        assert!(verify(
            &scheme_bytes,
            &public,
            instance,
            "https://gateway.example",
            scheme_key,
            1_000
        )
        .is_ok());
        // Cross-scheme presentation with the wrong variant must fail even with identical bytes.
        let cross_scheme = match scheme_key {
            TransportPublicKey::Ed25519 { public_key } => {
                TransportPublicKey::mtls(public_key.clone())
            }
            TransportPublicKey::Mtls { thumbprint_sha256 } => {
                TransportPublicKey::ed25519(thumbprint_sha256.clone())
            }
            other => other.clone(),
        };
        assert!(verify(
            &scheme_bytes,
            &public,
            instance,
            "https://gateway.example",
            &cross_scheme,
            1_000
        )
        .is_err());
    }
    for (target, audience, key) in [
        (
            "IN01JY0000000000000000000002",
            "application-account",
            expected_key.clone(),
        ),
        (instance, "other-account", expected_key.clone()),
        (
            instance,
            "application-account",
            TransportPublicKey::nkey_ed25519(nkeys::KeyPair::new_user().public_key()),
        ),
        (instance, "application-account", ed25519_key.clone()),
    ] {
        assert!(verify(&bytes, &public, target, audience, &key, 1_000).is_err());
    }
    let attacker = SigningKey::from_bytes(&[12; 32]);
    let forged = sign_provisioned_admission(credential.clone(), &attacker).unwrap();
    assert!(verify(
        &serde_json::to_vec(&forged).unwrap(),
        &public,
        instance,
        "application-account",
        &expected_key,
        1_000
    )
    .is_err());
    assert!(verify(
        &bytes,
        &public,
        instance,
        "application-account",
        &expected_key,
        1_060
    )
    .is_err());
    let mut replay = signed;
    replay.credential.runtime_id = URL_SAFE_NO_PAD.encode([18; 16]);
    assert!(verify(
        &serde_json::to_vec(&replay).unwrap(),
        &public,
        instance,
        "application-account",
        &expected_key,
        1_000
    )
    .is_err());

    // Invalid keys, weak Ed25519 keys, unknown schemes, extra fields, and legacy keys are rejected.
    let weak_ed25519 = URL_SAFE_NO_PAD.encode([0; 32]);
    for bad_key in [
        TransportPublicKey::nkey_ed25519(nkeys::KeyPair::new_account().public_key()),
        TransportPublicKey::ed25519(weak_ed25519),
        TransportPublicKey::ed25519("not-base64"),
        TransportPublicKey::mtls("too-short"),
    ] {
        let mut bad = credential.clone();
        bad.transport_public_key = bad_key;
        assert!(sign_provisioned_admission(bad, &identity).is_err());
    }
    let mut wire = serde_json::to_value(&credential).unwrap();
    wire["transportPublicKey"] = serde_json::json!({
        "scheme": "unknown-scheme",
        "publicKey": "abc"
    });
    assert!(serde_json::from_value::<ProvisionedAdmission>(wire.clone()).is_err());
    wire["transportPublicKey"] = serde_json::json!({
        "scheme": "nkey-ed25519",
        "publicKey": session.public_key(),
        "extra": true
    });
    assert!(serde_json::from_value::<ProvisionedAdmission>(wire).is_err());
    let legacy = serde_json::json!({
        "format": PROVISIONED_ADMISSION_FORMAT_V1,
        "trellisInstanceId": instance,
        "audienceNatsAccount": "application-account",
        "credentialId": credential.credential_id,
        "runtimeId": credential.runtime_id,
        "ephemeralNkey": session.public_key(),
        "issuedAt": 1_000,
        "expiresAt": 1_060,
    });
    assert!(serde_json::from_value::<ProvisionedAdmission>(legacy).is_err());
}
