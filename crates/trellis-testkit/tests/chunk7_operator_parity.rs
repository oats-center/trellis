//! Live end-to-end verification for Chunk 7 operator parity:
//! - Persistent `FileNativeOAuthCustody` + `NativeOAuthClient::open_with_custody`
//! - `Auth.Audit.Query` keyset pagination over live NATS RPC
//! - `trellis.cli` `jobs` capabilities (`jobs.inspect`, `deadLetters.read`)
//! - Online `trellis-server secrets rotate-storage-key` under concurrent RPC load
//!   followed by live refresh-token `resume()` without restarting `trellis-server`.

use std::ffi::OsStr;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use serde_json::{json, Value};
use trellis_rs::auth::{
    discover_native_oauth, FileNativeOAuthCustody, NativeCredentialScope, NativeOAuthClient,
};
use trellis_rs::client::UserConnectOptions;
use trellis_rs::generated::Client;
use trellis_runtime_apis::apis::trellis_auth_v1;
use trellis_runtime_apis::CursorQuery;
use trellis_testkit::TrellisTestRuntime;

fn wire<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn find_secrets_toml(root: &std::path::Path) -> std::path::PathBuf {
    for candidate in [
        root.join("secrets.toml"),
        root.join("config").join("secrets.toml"),
        root.join("server").join("secrets.toml"),
    ] {
        if candidate.exists() {
            return candidate;
        }
    }
    panic!("secrets.toml not found under {}", root.display());
}

#[tokio::test]
async fn chunk7_audit_jobs_file_custody_and_online_storage_key_rotation() {
    let mut runtime = TrellisTestRuntime::builder().start().await.unwrap();
    let server = discover_native_oauth(runtime.trellis_url(), &runtime.trust_roots())
        .await
        .unwrap();

    // 1. Open persistent FileNativeOAuthCustody for `trellis.cli` requesting
    //    audit.read + users.manage + jobs.inspect + deadLetters.read.
    let custody_dir_1 = runtime.workdir().join("custody-1").join("oauth");
    let scope_1 = NativeCredentialScope {
        issuer: server.issuer.clone(),
        instance_id: server.trust.instance_id.clone(),
        account: server.trust.account.clone(),
        client_id: "trellis.cli".into(),
        credential_handle: ulid::Ulid::generate(),
    };
    let client_1 = NativeOAuthClient::open_with_custody(
        FileNativeOAuthCustody::new(&custody_dir_1),
        scope_1.clone(),
        server.trust.clone(),
    )
    .await
    .unwrap();
    let device_1 = client_1
        .start_device(&json!([{
            "type": "trellis_capabilities",
            "required": [
                "trellis.auth.v1:users.manage",
                "trellis.auth.v1:audit.read",
                "trellis.jobs.v1:jobs.query",
                "trellis.jobs.v1:jobs.inspect",
                "trellis.jobs.v1:deadLetters.read"
            ],
            "optional": []
        }]))
        .await
        .unwrap();
    runtime
        .approve_device_login("trellis.cli", device_1.user_code())
        .await
        .unwrap();
    let session_1 = device_1.complete().await.unwrap();
    let conn_1 = Client::connect_user(UserConnectOptions::new(
        server.nats_servers.clone(),
        30_000,
        session_1,
    ))
    .await
    .unwrap();
    let auth_1 = trellis_auth_v1::Client::from_generated(conn_1.clone());
    let cli_1 = trellis_runtime_apis::apps::trellis_cli::Client::from_generated(conn_1.clone());
    let jobs_1 = cli_1.trellis_jobs_v1();

    // 2. Trigger a real audited mutation and verify Auth.Audit.Query keyset pagination.
    runtime.create_user("chunk7-audited-user").await.unwrap();
    let page_1 = auth_1
        .audit_query(
            &trellis_runtime_apis::__types::trellis::AuthAuditQueryRequest {
                tenant_id: None,
                page: Some(CursorQuery {
                    cursor: None,
                    limit: Some(1),
                }),
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(page_1.items.len(), 1);
    let next_cursor = page_1
        .page
        .next_cursor
        .expect("expected next cursor for audit pagination");
    let page_2 = auth_1
        .audit_query(
            &trellis_runtime_apis::__types::trellis::AuthAuditQueryRequest {
                tenant_id: None,
                page: Some(CursorQuery {
                    cursor: Some(next_cursor),
                    limit: Some(1),
                }),
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(page_2.items.len(), 1);
    assert_ne!(
        page_1.items[0].audit_id.to_string(),
        page_2.items[0].audit_id.to_string()
    );

    // 3. Verify `trellis.cli` jobs capabilities live against the Jobs subsystem.
    let _jobs_page = jobs_1.query(&wire(json!({}))).await.unwrap();
    let _dlq_page = jobs_1.list_dlq(&wire(json!({}))).await.unwrap();

    // Release custody_dir_1's exclusive lock (keeping its pre-rotation refresh grant on disk).
    drop(auth_1);
    drop(jobs_1);
    drop(cli_1);
    drop(conn_1);

    // 4. Open a second session to drive concurrent RPCs while rotating oauth_storage_key online.
    let custody_dir_2 = runtime.workdir().join("custody-2").join("oauth");
    let scope_2 = NativeCredentialScope {
        issuer: server.issuer.clone(),
        instance_id: server.trust.instance_id.clone(),
        account: server.trust.account.clone(),
        client_id: "trellis.cli".into(),
        credential_handle: ulid::Ulid::generate(),
    };
    let client_2 = NativeOAuthClient::open_with_custody(
        FileNativeOAuthCustody::new(&custody_dir_2),
        scope_2,
        server.trust.clone(),
    )
    .await
    .unwrap();
    let device_2 = client_2
        .start_device(&json!([{
            "type": "trellis_capabilities",
            "required": ["trellis.auth.v1:audit.read"],
            "optional": []
        }]))
        .await
        .unwrap();
    runtime
        .approve_device_login("trellis.cli", device_2.user_code())
        .await
        .unwrap();
    let conn_2 = Client::connect_user(UserConnectOptions::new(
        server.nats_servers.clone(),
        30_000,
        device_2.complete().await.unwrap(),
    ))
    .await
    .unwrap();
    let auth_2 = trellis_auth_v1::Client::from_generated(conn_2);

    let secrets_path = find_secrets_toml(runtime.workdir());
    let secrets_before = std::fs::read_to_string(&secrets_path).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicUsize::new(0));
    let errors = Arc::new(AtomicUsize::new(0));
    let stop_bg = Arc::clone(&stop);
    let completed_bg = Arc::clone(&completed);
    let errors_bg = Arc::clone(&errors);
    let rpc_task = tokio::spawn(async move {
        while !stop_bg.load(Ordering::Relaxed) {
            let res = auth_2
                .audit_query(
                    &trellis_runtime_apis::__types::trellis::AuthAuditQueryRequest {
                        tenant_id: None,
                        page: Some(CursorQuery {
                            cursor: None,
                            limit: Some(5),
                        }),
                        actor_principal_id: None,
                        kind: None,
                        target_id: None,
                        since: None,
                        until: None,
                        search: None,
                        extra: Default::default(),
                    },
                )
                .await;
            match res {
                Ok(_) => {
                    completed_bg.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    errors_bg.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    });

    // Give the concurrent RPC loop a moment to warm up, then rotate oauth_storage_key online!
    tokio::time::sleep(Duration::from_millis(100)).await;
    let status = runtime
        .server_command(&[OsStr::new("secrets"), OsStr::new("rotate-storage-key")])
        .status()
        .unwrap();
    assert!(
        status.success(),
        "online secrets rotate-storage-key must succeed"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.store(true, Ordering::Relaxed);
    rpc_task.await.unwrap();

    assert!(
        completed.load(Ordering::Relaxed) > 0,
        "expected concurrent RPCs to complete during online key rotation"
    );
    assert_eq!(
        errors.load(Ordering::Relaxed),
        0,
        "expected 0 RPC errors during online oauth_storage_key rotation"
    );

    let secrets_after = std::fs::read_to_string(&secrets_path).unwrap();
    assert_ne!(
        secrets_before, secrets_after,
        "secrets.toml oauth_storage_key must rotate"
    );
    assert!(
        !secrets_after.contains("previous_oauth_storage_keys"),
        "previous_oauth_storage_keys should be retired after reseal completes"
    );

    // 5. Reopen custody_dir_1 and call resume() against the STILL-RUNNING server
    //    (without restarting trellis-server!) to prove on-demand keyring reload
    //    on BOTH decode AND encode (writing a new rotated refresh token).
    let resumed_client = NativeOAuthClient::open_with_custody(
        FileNativeOAuthCustody::new(&custody_dir_1),
        scope_1.clone(),
        server.trust.clone(),
    )
    .await
    .unwrap();
    let resumed_session = resumed_client.resume().await.unwrap();
    let resumed_conn = Client::connect_user(UserConnectOptions::new(
        server.nats_servers.clone(),
        30_000,
        resumed_session,
    ))
    .await
    .unwrap();
    let resumed_auth = trellis_auth_v1::Client::from_generated(resumed_conn.clone());
    let after_page = resumed_auth
        .audit_query(
            &trellis_runtime_apis::__types::trellis::AuthAuditQueryRequest {
                tenant_id: None,
                page: Some(CursorQuery {
                    cursor: None,
                    limit: Some(1),
                }),
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(after_page.items.len(), 1);
    drop(resumed_auth);
    drop(resumed_conn);

    // 6. Restart trellis-server and resume() AGAIN to prove the row written by
    //    the running server after rotation was sealed under the NEW key (not
    //    the retired old key) and startup authenticated stored ciphertext.
    runtime.restart().await.unwrap();
    let after_restart_client = NativeOAuthClient::open_with_custody(
        FileNativeOAuthCustody::new(&custody_dir_1),
        scope_1,
        server.trust.clone(),
    )
    .await
    .unwrap();
    let after_restart_session = after_restart_client.resume().await.unwrap();
    let after_restart_conn = Client::connect_user(UserConnectOptions::new(
        server.nats_servers,
        30_000,
        after_restart_session,
    ))
    .await
    .unwrap();
    let after_restart_auth = trellis_auth_v1::Client::from_generated(after_restart_conn);
    let restart_page = after_restart_auth
        .audit_query(
            &trellis_runtime_apis::__types::trellis::AuthAuditQueryRequest {
                tenant_id: None,
                page: Some(CursorQuery {
                    cursor: None,
                    limit: Some(1),
                }),
                actor_principal_id: None,
                kind: None,
                target_id: None,
                since: None,
                until: None,
                search: None,
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(restart_page.items.len(), 1);

    runtime.shutdown().await.unwrap();
}
