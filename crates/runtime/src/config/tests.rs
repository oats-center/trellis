use std::fs;

use tempfile::tempdir;

use super::{
    AuthCalloutSecrets, ConfigError, NatsSecrets, NatsUser, NatsUsers, RuntimeConfig,
    RuntimePathDefaults, Secrets,
};
use crate::RuntimeMode;

/// Every secret an installation needs, as placeholders config resolution
/// carries through without checking.
fn secrets() -> Secrets {
    let user = |name: &str| {
        Some(NatsUser {
            jwt: format!("{name}.jwt"),
            seed: format!("{name}.seed"),
        })
    };
    Secrets {
        nats: NatsSecrets {
            accounts: Default::default(),
            users: NatsUsers {
                system: user("system"),
                auth: user("auth"),
                trellis: user("trellis"),
            },
            auth_callout: AuthCalloutSecrets {
                issuer_signing_seed: Some("issuer".into()),
                target_signing_seed: Some("target".into()),
                xkey_seed: Some("xkey".into()),
                sentinel_public_key: Some("sentinel".into()),
                sentinel_jwt: None,
            },
        },
        ..Secrets::default()
    }
}

/// Parses `source` as an installation whose `secrets.toml` has every secret.
fn from_toml(source: &str) -> Result<RuntimeConfig, ConfigError> {
    RuntimeConfig::from_toml_str(source).map(|mut config| {
        config.secrets = secrets();
        config
    })
}

const COMPLETE_CONFIG: &str = r#"
instance_name = "Trellis"

[http]
port = 39123

[nats]
servers = "nats://127.0.0.1:4222"

[auth]
instance_id = "IN01ARZ3NDEKTSV4RRFFQ69G5FAV"

[auth.authorization]
context_lifetime_seconds = 300
allowed_clock_skew_seconds = 30

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"

[leases]
replicas = 1
"#;

#[test]
fn loads_toml_config_from_path() {
    let directory = tempdir().expect("create temp directory");
    let path = directory.path().join("config.toml");
    fs::write(&path, COMPLETE_CONFIG).expect("write config");

    let config = RuntimeConfig::load_from_path(&path).expect("load config");

    assert_eq!(config.instance_name.as_deref(), Some("Trellis"));
    assert_eq!(config.http_port(), 39123);
    let storage = config.resolve_storage().expect("postgres storage");
    assert_eq!(storage.url, "postgres://trellis@127.0.0.1:5432/trellis");
}

fn path_defaults(root: &std::path::Path) -> RuntimePathDefaults {
    RuntimePathDefaults {
        data: root.join("default-data"),
        state: root.join("default-state"),
        cache: root.join("default-cache"),
        runtime: root.join("default-runtime"),
        logs: root.join("default-logs"),
    }
}

#[test]
fn resolves_every_path_root_override_against_profile_or_config() {
    type Getter = fn(&RuntimePathDefaults) -> &std::path::Path;
    let directory = tempdir().expect("create temp directory");
    let config = directory.path().join("config.toml");
    let defaults = path_defaults(directory.path());
    let fields: [(&str, Getter); 5] = [
        ("data", |paths| &paths.data),
        ("state", |paths| &paths.state),
        ("cache", |paths| &paths.cache),
        ("runtime", |paths| &paths.runtime),
        ("logs", |paths| &paths.logs),
    ];

    fs::write(&config, "").expect("write omitted config");
    let (_, omitted) = RuntimeConfig::load_from_path_with_defaults(&config, defaults.clone())
        .expect("load omitted paths");
    assert_eq!(omitted, defaults);

    for (field, get) in fields {
        fs::write(
            &config,
            format!("[paths]\n{field} = \"relative/{field}\"\n"),
        )
        .expect("write relative config");
        let (_, relative) = RuntimeConfig::load_from_path_with_defaults(&config, defaults.clone())
            .expect("load relative path");
        assert_eq!(
            get(&relative),
            directory.path().join("relative").join(field)
        );

        let absolute = directory.path().join("absolute").join(field);
        fs::write(
            &config,
            format!("[paths]\n{field} = {:?}\n", absolute.display().to_string()),
        )
        .expect("write absolute config");
        let (_, resolved) = RuntimeConfig::load_from_path_with_defaults(&config, defaults.clone())
            .expect("load absolute path");
        assert_eq!(get(&resolved), absolute);
    }
}

/// A URL here would make every relayed WebSocket upgrade fail with a 502, so
/// startup refuses it instead of running without browser sign-in.
#[test]
fn nats_websocket_upstream_must_be_host_and_port() {
    for upstream in [
        "https://trellis.example.com",
        "trellis-nats",
        "ws://trellis-nats:8080",
    ] {
        let source = COMPLETE_CONFIG.replace(
            "port = 39123\n",
            &format!("port = 39123\nnats_websocket_upstream = \"{upstream}\"\n"),
        );
        let config = from_toml(&source).expect("parse config");
        assert!(
            matches!(
                config.validate_for_mode(RuntimeMode::All),
                Err(ConfigError::InvalidNatsConfig {
                    field: "nats_websocket_upstream",
                    ..
                })
            ),
            "{upstream}"
        );
    }
    let source = COMPLETE_CONFIG.replace(
        "port = 39123\n",
        "port = 39123\nnats_websocket_upstream = \"trellis-nats:8080\"\n",
    );
    let config = from_toml(&source).expect("parse config");
    assert!(!matches!(
        config.validate_for_mode(RuntimeMode::All),
        Err(ConfigError::InvalidNatsConfig {
            field: "nats_websocket_upstream",
            ..
        })
    ));
}

#[test]
fn retention_settings_are_validated_where_they_are_read() {
    let with = |section: &str, line: &str| {
        from_toml(&format!("{COMPLETE_CONFIG}\n[{section}]\n{line}\n"))
            .expect("parse config")
            .validate_for_mode(RuntimeMode::All)
    };
    with("events", "history_retention_days = 365").expect("a longer event history");
    with(
        "events",
        "history_retention_days = 17\ndead_letter_retention_days = 17",
    )
    .expect("the journal can expire at the same time as the original");
    assert!(matches!(
        with("events", "history_retention_days = 200000"),
        Err(ConfigError::InvalidRetention {
            field: "history_retention_days",
            ..
        })
    ));
    // A dead letter removed while its original can still be delivered would
    // be recorded again instead of deduplicated.
    let error = with(
        "events",
        "history_retention_days = 17\ndead_letter_retention_days = 16",
    )
    .unwrap_err();
    assert!(matches!(
        error,
        ConfigError::InvalidRetention {
            section: "events",
            field: "dead_letter_retention_days",
            ..
        }
    ));
    assert!(matches!(
        with("jobs", "history_retention_days = 0"),
        Err(ConfigError::InvalidRetention {
            section: "jobs",
            field: "history_retention_days",
            ..
        })
    ));
    // A setting in a section that never reads it would silently do nothing.
    assert!(matches!(
        with("jobs", "dead_letter_retention_days = 30"),
        Err(ConfigError::InvalidRetention {
            section: "jobs",
            field: "dead_letter_retention_days",
            ..
        })
    ));
}

#[test]
fn postgres_storage_enforces_tls_on_non_loopback_unless_private_network() {
    let non_loopback_plain = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = "postgres://trellis:supersecret@db.example.com:5432/trellis"
tls_mode = "disable"

[leases]
replicas = 1
"#,
    )
    .expect("parse config");
    assert!(matches!(
        non_loopback_plain.resolve_storage(),
        Err(ConfigError::InvalidStorage {
            section: "storage",
            ..
        })
    ));
    let debug = format!("{:?}", non_loopback_plain.storage);
    assert!(
        !debug.contains("supersecret"),
        "storage Debug must redact URL passwords: {debug}"
    );

    let private_net = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = "postgres://trellis@postgres:5432/trellis"
tls_mode = "disable"
private_network = true

[leases]
replicas = 1
"#,
    )
    .expect("parse private network config");
    let resolved = private_net
        .resolve_storage()
        .expect("private_network allows plaintext");
    assert_eq!(
        resolved.tls_mode,
        trellis_runtime_support::postgres::PostgresTlsMode::Disable
    );
}

#[test]
fn console_serves_on_the_trellis_origin_or_a_distinct_one_of_the_same_scheme() {
    let config = from_toml(COMPLETE_CONFIG).unwrap();
    assert_eq!(
        config.resolve_console_origin().unwrap(),
        "http://localhost:39123"
    );
    let own = format!("{COMPLETE_CONFIG}\n[console]\norigin = \"http://127.0.0.1:39123/\"\n");
    assert_eq!(
        from_toml(&own).unwrap().resolve_console_origin().unwrap(),
        "http://127.0.0.1:39123"
    );
    for (before, after) in [
        ("instance_id = \"IN01ARZ3NDEKTSV4RRFFQ69G5FAV\"", ""),
        (
            "IN01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "in01arz3ndektsv4rrffq69g5fav",
        ),
        ("IN01ARZ3NDEKTSV4RRFFQ69G5FAV", "01ARZ3NDEKTSV4RRFFQ69G5FAV"),
        ("nats://127.0.0.1:4222", "nats://broker.example:4222"),
        ("nats://127.0.0.1:4222", "ws://broker.example:4222"),
        ("nats://127.0.0.1:4222", "nats://192.168.1.1:4222"),
        ("nats://127.0.0.1:4222", "https://broker.example:4222"),
        ("http://127.0.0.1:39123/", "http://localhost:39123"),
        ("http://127.0.0.1:39123/", "https://127.0.0.1:39123"),
        ("http://127.0.0.1:39123/", "http://127.0.0.1:39123/console"),
        ("[console]\n", "[console]\nenabled = false\n"),
    ] {
        let config = from_toml(&own.replace(before, after)).unwrap();
        assert!(
            config.resolve_console_origin().is_err(),
            "accepted unsafe configuration: {before} -> {after}"
        );
    }
}

#[test]
fn a_managed_broker_replaces_only_the_configured_servers() {
    let config = from_toml("[nats]\nservers = \"nats://127.0.0.1:4222\"\n").expect("parse config");
    let nats = config.resolve_nats_runtime().expect("resolve nats");
    let overridden = config
        .resolve_nats_runtime_with(Some("nats://127.0.0.1:4223"))
        .expect("resolve nats with override");
    assert_eq!(overridden.servers, "nats://127.0.0.1:4223");
    assert_eq!(overridden.trellis_creds, nats.trellis_creds);
}

#[test]
fn resolves_relative_paths_against_config_directory() {
    // Named relative to the working directory, as `--config dir/config.toml`.
    let working = std::env::current_dir().expect("working directory");
    let directory = tempfile::tempdir_in(&working).expect("create temp directory");
    let path = directory
        .path()
        .strip_prefix(&working)
        .expect("relative")
        .join("trellis.toml");
    let directory = std::path::absolute(directory.path()).expect("absolute");
    fs::write(
        &path,
        r#"
[paths]
data = "./data"

[nats]
servers = "nats://127.0.0.1:4222"
ca_certificate = "./tls/ca.crt"

[auth]
instance_id = "IN01ARZ3NDEKTSV4RRFFQ69G5FAV"

[auth.authorization]
context_lifetime_seconds = 300
allowed_clock_skew_seconds = 30

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"
ca_cert_file = "./tls/pg-ca.crt"
"#,
    )
    .expect("write config");

    let config = RuntimeConfig::load_from_path(&path).expect("load config");

    assert_eq!(
        config
            .storage
            .as_ref()
            .and_then(|storage| storage.ca_cert_file.as_ref()),
        Some(&directory.join("tls/pg-ca.crt"))
    );
    assert_eq!(
        config
            .nats
            .as_ref()
            .and_then(|nats| nats.ca_certificate.as_ref()),
        Some(&directory.join("tls/ca.crt"))
    );
}

#[test]
fn authorization_config_rejects_root_seed_and_invalid_policy() {
    let config = from_toml(
        r#"
[auth.authorization]
context_lifetime_seconds = 30
allowed_clock_skew_seconds = 30
"#,
    )
    .expect("parse authorization config");
    assert!(matches!(
        config.resolve_authorization(),
        Err(ConfigError::InvalidAuthorizationConfig {
            field: "allowed_clock_skew_seconds",
            ..
        })
    ));
}

#[test]
fn oauth_admission_lifetime_defaults_and_enforces_bounds() {
    let source = r#"
[auth.authorization]
context_lifetime_seconds = 60
allowed_clock_skew_seconds = 2
"#;
    let parse = |value: Option<u64>| {
        let configured = match value {
            Some(seconds) => format!("{source}\noauth_admission_lifetime_seconds = {seconds}"),
            None => source.to_owned(),
        };
        let config = from_toml(&configured).expect("valid TOML");
        config
            .resolve_authorization()
            .map(|auth| auth.oauth_admission_lifetime_seconds)
    };
    assert_eq!(parse(None).expect("old config remains valid"), 300);
    assert_eq!(parse(Some(18)).expect("short admission is valid"), 18);
    for value in [0, 301] {
        assert!(matches!(
            parse(Some(value)),
            Err(ConfigError::InvalidAuthorizationConfig {
                field: "oauth_admission_lifetime_seconds",
                ..
            })
        ));
    }
}

#[test]
fn rejects_non_toml_config_path() {
    let directory = tempdir().expect("create temp directory");
    let path = directory.path().join("config.jsonc");
    fs::write(&path, "{}").expect("write config");

    let error = RuntimeConfig::load_from_path(&path).expect_err("reject config");

    assert!(matches!(error, ConfigError::UnsupportedFormat { .. }));
}

#[test]
fn validates_postgres_storage_for_all_modes() {
    let config = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[auth]
instance_id = "IN01ARZ3NDEKTSV4RRFFQ69G5FAV"

[auth.authorization]
context_lifetime_seconds = 300
allowed_clock_skew_seconds = 30

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"

[leases]
replicas = 1
"#,
    )
    .expect("parse config");

    config
        .validate_for_mode(RuntimeMode::Jobs)
        .expect("jobs config is valid");
    config
        .validate_for_mode(RuntimeMode::All)
        .expect("all config is valid");
}

#[test]
fn rejects_invalid_storage_fields() {
    let config = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = ""

[leases]
replicas = 1
"#,
    )
    .expect("parse config");

    assert!(matches!(
        config.validate_for_mode(RuntimeMode::Health),
        Err(ConfigError::InvalidStorage {
            section: "storage",
            reason: "url must not be empty"
        })
    ));

    let config = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = "mysql://user@127.0.0.1/trellis"

[leases]
replicas = 1
"#,
    )
    .expect("parse config");

    assert!(matches!(
        config.validate_for_mode(RuntimeMode::Health),
        Err(ConfigError::InvalidStorage {
            section: "storage",
            ..
        })
    ));
}

#[test]
fn every_mode_needs_its_nats_users_and_platform_needs_callout_keys() {
    let source = r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"

[leases]
replicas = 1
"#;
    let mut config = from_toml(source).expect("parse config");
    config.secrets.nats.users.trellis = None;
    assert!(matches!(
        config.validate_for_mode(RuntimeMode::Jobs),
        Err(ConfigError::MissingSecret {
            name: "nats.users.trellis"
        })
    ));

    // A split role elsewhere holds only the Trellis user; the platform also
    // needs the auth and system users and the callout keys.
    for missing in ["nats.users.system", "nats.auth_callout.xkey_seed"] {
        let mut config = from_toml(source).expect("parse config");
        match missing {
            "nats.users.system" => config.secrets.nats.users.system = None,
            _ => config.secrets.nats.auth_callout.xkey_seed = None,
        }
        config
            .validate_for_mode(RuntimeMode::Jobs)
            .expect("jobs needs neither");
        assert!(matches!(
            config.validate_for_mode(RuntimeMode::Platform),
            Err(ConfigError::MissingSecret { name }) if name == missing
        ));
    }
}

#[test]
fn all_modes_require_nats_servers() {
    let config = from_toml(
        r#"
[nats]

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"
"#,
    )
    .expect("parse config");

    assert!(matches!(
        config.validate_for_mode(RuntimeMode::Jobs),
        Err(ConfigError::InvalidNatsConfig {
            section: "nats",
            field: "servers",
            reason: "must not be missing or empty"
        })
    ));
}

#[test]
fn runtime_modes_require_leases_section_and_replicas_field() {
    let config = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"
"#,
    )
    .expect("parse config");

    assert!(matches!(
        config.validate_for_mode(RuntimeMode::Jobs),
        Err(ConfigError::MissingSection { section: "leases" })
    ));

    let config = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"

[leases]
bucket = "trellis_runtime_leases"
"#,
    )
    .expect("parse config");

    assert!(matches!(
        config.validate_for_mode(RuntimeMode::Jobs),
        Err(ConfigError::InvalidLeasesConfig {
            section: "leases",
            field: "replicas",
            reason: "must be configured explicitly"
        })
    ));
}

#[test]
fn lease_replica_validation_requires_presence_only() {
    let config = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[auth]
instance_id = "IN01ARZ3NDEKTSV4RRFFQ69G5FAV"

[auth.authorization]
context_lifetime_seconds = 300
allowed_clock_skew_seconds = 30

[storage]
url = "postgres://trellis@127.0.0.1:5432/trellis"

[leases]
replicas = 0
"#,
    )
    .expect("parse config");

    config
        .validate_for_mode(RuntimeMode::Jobs)
        .expect("replica acceptability is delegated to NATS");
}

#[cfg(unix)]
#[test]
fn secrets_readable_by_others_or_behind_a_link_are_refused() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempdir().expect("create temp directory");
    let config = directory.path().join("config.toml");
    fs::write(&config, "").expect("write config");
    let secrets = directory.path().join(super::SECRETS_FILE);
    fs::write(&secrets, "oauth_storage_key = \"key\"\n").expect("write secrets");
    let load = || RuntimeConfig::load_from_path(&config);

    for mode in [0o644, 0o640] {
        fs::set_permissions(&secrets, fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            matches!(load(), Err(ConfigError::Secrets { .. })),
            "{mode:o}"
        );
    }
    fs::set_permissions(&secrets, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        load().unwrap().secrets.oauth_storage_key.as_deref(),
        Some("key")
    );

    let elsewhere = directory.path().join("elsewhere.toml");
    fs::rename(&secrets, &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &secrets).unwrap();
    assert!(matches!(load(), Err(ConfigError::Secrets { .. })));
}

/// A mistyped `secrets.toml` is rejected without its keys reaching the error,
/// which goes to the terminal and the journal, yet the error still says where.
#[test]
fn a_malformed_secrets_file_is_reported_without_its_keys() {
    const MARKER: &str = "SUPERSECRETSEEDMARKER";
    let directory = tempdir().expect("create temp directory");
    let path = directory.path().join("secrets.toml");
    for (source, line) in [
        // The closing quote is missing.
        (
            format!("oauth_storage_key = \"x\"\nauthorization_issuer_seed = \"{MARKER}\n"),
            2,
        ),
        // A seed where a user's table belongs.
        (format!("[nats.users]\n\ntrellis = \"{MARKER}\"\n"), 3),
        // The same, with quotes of its own.
        (format!("[nats.users]\ntrellis = '\"{MARKER}\"'\n"), 2),
        // A key pasted where a field name belongs.
        (format!("oauth_storage_key = \"x\"\n{MARKER} = \"x\"\n"), 2),
    ] {
        fs::write(&path, source).expect("write secrets");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("chmod");
        }
        let error = Secrets::load(&path)
            .expect_err("malformed secrets load")
            .to_string();
        assert!(!error.contains(MARKER), "the error exposed a key: {error}");
        assert!(
            error.contains(&format!("line {line}")),
            "no location: {error}"
        );
    }
}

#[test]
fn config_rejects_unknown_fields() {
    let directory = tempdir().expect("create temp directory");
    let config = directory.path().join("config.toml");
    for source in [
        "bogus_top_level = true\n",
        "[http]\npublic_orgin = \"https://trellis.example\"\n",
        "[leases]\nreplicas = 1\nfuture_lease_option = { enabled = true }\n",
        "[auth]\noauth_storage_key_file = \"./auth/oauth.key\"\n",
        "[nats]\nunknown_option = 1\n",
        "[storage]\nurl = \"postgres://trellis@127.0.0.1:5432/trellis\"\nbogus = 1\n",
    ] {
        let error = RuntimeConfig::from_toml_str(source).unwrap_err();
        assert!(
            matches!(error, ConfigError::Parse(_)),
            "expected ConfigError::Parse for:\n{source}\ngot: {error}"
        );
        fs::write(&config, source).expect("write invalid config");
        let load_error =
            RuntimeConfig::load_from_path_with_defaults(&config, path_defaults(directory.path()))
                .unwrap_err();
        assert!(
            matches!(load_error, ConfigError::Parse(_)),
            "expected ConfigError::Parse on load for:\n{source}\ngot: {load_error}"
        );
    }
}

#[test]
fn nats_replicas_propagates_to_jetstream_and_leases_and_rejects_invalid_values() {
    let directory = tempdir().expect("create temp directory");
    let config_path = directory.path().join("config.toml");
    fs::write(
        &config_path,
        r#"
[nats]
servers = "nats://127.0.0.1:4222,nats://127.0.0.1:4223,nats://127.0.0.1:4224"
replicas = 3
"#,
    )
    .expect("write config");

    let (config, _) =
        RuntimeConfig::load_from_path_with_defaults(&config_path, path_defaults(directory.path()))
            .expect("load config");
    assert_eq!(config.jetstream_replicas(), 3);
    assert_eq!(
        config.resolve_leases().expect("leases").replicas,
        3,
        "[leases] replicas should default from [nats] replicas when omitted"
    );

    let fallback = from_toml(
        r#"
[nats]
servers = "nats://127.0.0.1:4222"

[leases]
replicas = 2
"#,
    )
    .expect("parse fallback config");
    assert_eq!(fallback.jetstream_replicas(), 2);

    for (source, expected_reason) in [
        (
            "[nats]\nservers = \"nats://127.0.0.1:4222\"\nreplicas = 0\n",
            "must be between 1 and 5",
        ),
        (
            "[nats]\nservers = \"nats://127.0.0.1:4222\"\nreplicas = 6\n",
            "must be between 1 and 5",
        ),
        (
            "[nats]\nmanaged = true\nservers = \"nats://127.0.0.1:4222\"\nreplicas = 3\n",
            "managed NATS runs a single server and supports only replicas = 1",
        ),
    ] {
        let config = from_toml(source).expect("parse config");
        let error = config
            .resolve_nats_runtime()
            .expect_err("invalid replicas must fail resolution");
        assert!(
            matches!(
                error,
                ConfigError::InvalidNatsConfig {
                    section: "nats",
                    field: "replicas",
                    reason,
                } if reason == expected_reason
            ),
            "unexpected error for:\n{source}\ngot: {error}"
        );
    }
}
