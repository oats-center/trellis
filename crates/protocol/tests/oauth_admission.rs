//! Native OAuth signatures must retain their meaning across the packaged WASM boundary.

use std::{fs, path::PathBuf, process::Command};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::SigningKey;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use trellis_protocol::{
    sign_oauth_admission, verify_oauth_admission, AuthorityIssuerKey, AuthorityIssuerState,
    OAuthAdmission, OAuthAdmissionBinding, TransportPublicKey, OAUTH_ADMISSION_FORMAT_V1,
};

#[test]
fn native_oauth_admission_authenticates_scope_time_and_identity_in_packaged_wasm() {
    let signing_key = SigningKey::from_bytes(&[29; 32]);
    let issuer = AuthorityIssuerKey {
        key_id: URL_SAFE_NO_PAD.encode(Sha256::digest(signing_key.verifying_key().as_bytes())),
        public_key: URL_SAFE_NO_PAD.encode(signing_key.verifying_key().as_bytes()),
        state: AuthorityIssuerState::Active,
    };
    let instance = "IN01JY0000000000000000000001";
    let account = nkeys::KeyPair::new_account().public_key();
    let ephemeral_nkey = nkeys::KeyPair::new_user().public_key();
    let transport_public_key = TransportPublicKey::nkey_ed25519(ephemeral_nkey);
    let jkt = URL_SAFE_NO_PAD.encode([31; 32]);
    let base_admission = OAuthAdmission {
        format: OAUTH_ADMISSION_FORMAT_V1.into(),
        issuer_key_id: issuer.key_id.clone(),
        trellis_instance_id: instance.into(),
        transport_audience: account.clone(),
        oauth_grant_id: "OG01JY0000000000000000000002".into(),
        refresh_family_id: "refresh-family".into(),
        login_session_id: "SE01JY0000000000000000000003".into(),
        principal_id: "U01JY0000000000000000000004".into(),
        client_id: "https://app.example/native.json".into(),
        binding: OAuthAdmissionBinding::Native {
            native_dpop_jkt: jkt.clone(),
        },
        persistent_dpop_jkt: jkt,
        runtime_id: URL_SAFE_NO_PAD.encode([37; 16]),
        transport_public_key: transport_public_key.clone(),
        issued_at: 1_000,
        not_before: 1_000,
        expires_at: 1_060,
    };
    let signed = sign_oauth_admission(base_admission.clone(), &signing_key).unwrap();
    let bytes = serde_json::to_vec(&signed).unwrap();
    assert_eq!(
        verify_oauth_admission(
            &bytes,
            &issuer,
            instance,
            &account,
            &transport_public_key,
            1_000,
            60
        )
        .unwrap(),
        signed
    );
    // Client clocks up to 5 seconds behind the server's `not_before` still verify.
    for skewed_now in [999, 995] {
        assert_eq!(
            verify_oauth_admission(
                &bytes,
                &issuer,
                instance,
                &account,
                &transport_public_key,
                skewed_now,
                60,
            )
            .unwrap(),
            signed
        );
    }
    assert!(verify_oauth_admission(
        &bytes,
        &issuer,
        instance,
        &account,
        &transport_public_key,
        994,
        60,
    )
    .is_err());
    let ed25519_key = TransportPublicKey::ed25519(
        URL_SAFE_NO_PAD.encode(SigningKey::from_bytes(&[41; 32]).verifying_key().as_bytes()),
    );
    let ed25519_signed = sign_oauth_admission(
        OAuthAdmission {
            transport_audience: "https://gateway.example".into(),
            transport_public_key: ed25519_key.clone(),
            ..base_admission.clone()
        },
        &signing_key,
    )
    .unwrap();
    assert_eq!(
        verify_oauth_admission(
            &serde_json::to_vec(&ed25519_signed).unwrap(),
            &issuer,
            instance,
            "https://gateway.example",
            &ed25519_key,
            1_000,
            60,
        )
        .unwrap(),
        ed25519_signed
    );
    let mtls_key = TransportPublicKey::mtls(URL_SAFE_NO_PAD.encode([43; 32]));
    let mtls_signed = sign_oauth_admission(
        OAuthAdmission {
            transport_audience: "spiffe://cluster.local/gateway".into(),
            transport_public_key: mtls_key.clone(),
            ..base_admission
        },
        &signing_key,
    )
    .unwrap();
    assert_eq!(
        verify_oauth_admission(
            &serde_json::to_vec(&mtls_signed).unwrap(),
            &issuer,
            instance,
            "spiffe://cluster.local/gateway",
            &mtls_key,
            1_000,
            60,
        )
        .unwrap(),
        mtls_signed
    );
    let mut forged = signed.clone();
    forged.credential.principal_id = "U01JY0000000000000000000005".into();
    assert!(verify_oauth_admission(
        &serde_json::to_vec(&forged).unwrap(),
        &issuer,
        instance,
        &account,
        &transport_public_key,
        1_000,
        60,
    )
    .is_err());

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let directory = root
        .join(".local/protocol-interop")
        .join(ulid::Ulid::generate().to_string());
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join("oauth-admission.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "signed": signed,
            "verification": {
                "issuer": issuer,
                "trellisInstanceId": instance,
                "transportAudience": account,
                "transportPublicKey": transport_public_key,
                "nowUnixSeconds": 1_000,
                "maximumLifetimeSeconds": 60,
            },
            "ed25519": {
                "signed": ed25519_signed,
                "verification": {
                    "issuer": issuer,
                    "trellisInstanceId": instance,
                    "transportAudience": "https://gateway.example",
                    "transportPublicKey": ed25519_key,
                    "nowUnixSeconds": 1_000,
                    "maximumLifetimeSeconds": 60,
                },
            },
            "mtls": {
                "signed": mtls_signed,
                "verification": {
                    "issuer": issuer,
                    "trellisInstanceId": instance,
                    "transportAudience": "spiffe://cluster.local/gateway",
                    "transportPublicKey": mtls_key,
                    "nowUnixSeconds": 1_000,
                    "maximumLifetimeSeconds": 60,
                },
            },
        }))
        .unwrap(),
    )
    .unwrap();
    let output = Command::new("node")
        .current_dir(&root)
        .arg("crates/protocol/tests/oauth_admission_wasm.ts")
        .arg(&path)
        .output()
        .unwrap();
    fs::remove_dir_all(&directory).unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
