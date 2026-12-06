use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::{Host, Url};

use crate::{RuntimeMode, SubsystemName};

mod secrets;
pub(crate) use secrets::require as secrets_require;
pub use secrets::{
    AuthCalloutSecrets, LiveProviderSeeds, NatsSecrets, NatsUser, NatsUsers, Secrets, SECRETS_FILE,
};

/// Days the Events projection keeps recorded events when `[events]` does not say.
pub const DEFAULT_EVENTS_HISTORY_DAYS: u32 = 90;
/// Days settled dead letters are kept when `[events]` does not say.
pub const DEFAULT_DEAD_LETTER_RETENTION_DAYS: u32 = 90;
/// Days of job lifecycle kept when `[jobs]` does not say.
pub const DEFAULT_JOBS_HISTORY_DAYS: u32 = 30;
/// Days the `trellis` event stream keeps events.
pub const EVENT_STREAM_RETENTION_DAYS: u32 = 7;

/// TOML runtime configuration for `trellis-server`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    /// Human-readable Trellis instance name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_name: Option<String>,
    /// Authorization-context digest bound into Trellis-owned runtime event proofs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_context_digest_file: Option<PathBuf>,
    /// Host path-root overrides. Relative values resolve against this config file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paths: Option<RuntimePathsConfig>,
    /// The Trellis listener: sign-in, OAuth, discovery and health.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpConfig>,
    /// The bundled Console's own listener, an app beside the Trellis origin.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub console: Option<ConsoleConfig>,
    /// Installation TLS metadata shared by every runtime listener.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConfig>,
    /// NATS server and runtime identity configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nats: Option<NatsConfig>,
    /// Browser/client connection hints.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientConfig>,
    /// Runtime lease configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leases: Option<LeasesConfig>,
    /// Authentication configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
    /// Platform subsystem configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<SubsystemConfig>,
    /// Jobs subsystem configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jobs: Option<SubsystemConfig>,
    /// Health subsystem configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health: Option<SubsystemConfig>,
    /// Event log subsystem configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub events: Option<SubsystemConfig>,
    /// Private keys from `secrets.toml` beside the config file; never written
    /// back into `config.toml`.
    #[serde(skip)]
    pub secrets: Secrets,
    /// Path to `secrets.toml` when loaded from disk, used for on-demand key
    /// rotation reloads.
    #[serde(skip)]
    pub secrets_path: Option<PathBuf>,
}

impl RuntimeConfig {
    /// Loads a runtime configuration from a TOML file on disk.
    ///
    /// This function intentionally accepts only `.toml` paths. JSONC and other
    /// legacy runtime config formats are not supported by the Rust runtime.
    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = absolute_config_path(path.as_ref())?;
        let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
        let defaults = RuntimePathDefaults {
            data: base_dir.to_path_buf(),
            state: base_dir.to_path_buf(),
            cache: base_dir.to_path_buf(),
            runtime: base_dir.to_path_buf(),
            logs: base_dir.join("log"),
        };
        Self::load_from_path_with_defaults(&path, defaults).map(|(config, _)| config)
    }

    /// Loads a runtime configuration and applies host-selected defaults to omitted mutable paths.
    pub fn load_from_path_with_defaults(
        path: impl AsRef<Path>,
        defaults: RuntimePathDefaults,
    ) -> Result<(Self, RuntimePathDefaults), ConfigError> {
        let path = path.as_ref();
        if path.extension().and_then(|extension| extension.to_str()) != Some("toml") {
            return Err(ConfigError::UnsupportedFormat {
                path: path.to_path_buf(),
            });
        }

        let contents = fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;

        let mut config = Self::from_toml_str(&contents)?;
        // Defaults are joined to this folder and then resolved with every
        // other path, so it must already be absolute or a relative --config
        // is applied twice.
        let path = absolute_config_path(path)?;
        let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
        let effective = config.resolve_path_defaults(base_dir, defaults);
        config.fill_defaults();
        config.apply_mutable_path_defaults(&effective);
        config.resolve_relative_paths(base_dir);
        let secrets_path = base_dir.join(SECRETS_FILE);
        config.secrets = Secrets::load(&secrets_path)?;
        config.secrets_path = Some(secrets_path);
        Ok((config, effective))
    }

    /// Parses a runtime configuration from TOML source text.
    pub fn from_toml_str(contents: &str) -> Result<Self, ConfigError> {
        toml::from_str(contents).map_err(ConfigError::Parse)
    }

    /// Validates that this configuration contains the sections needed by `mode`.
    ///
    pub fn validate_for_mode(&self, mode: RuntimeMode) -> Result<(), ConfigError> {
        self.validate_distinct_sqlite_paths()?;
        self.validate_http_listener()?;
        let nats = self.resolve_nats_runtime()?;
        self.resolve_leases()?;
        if matches!(mode, RuntimeMode::All | RuntimeMode::Platform) {
            nats.platform_creds()?;
            self.resolve_nats_auth_callout()?;
        }

        for subsystem in mode.subsystems() {
            match subsystem {
                SubsystemName::Platform => {
                    self.validate_subsystem(SubsystemName::Platform, self.platform.as_ref())?
                }
                SubsystemName::Jobs => {
                    self.validate_subsystem(SubsystemName::Jobs, self.jobs.as_ref())?
                }
                SubsystemName::Health => {
                    self.validate_subsystem(SubsystemName::Health, self.health.as_ref())?
                }
                SubsystemName::Events => {
                    self.validate_subsystem(SubsystemName::Events, self.events.as_ref())?
                }
            }
        }
        if matches!(mode, RuntimeMode::All | RuntimeMode::Platform) {
            self.resolve_console_origin()?;
        }
        if matches!(mode, RuntimeMode::All | RuntimeMode::Platform) {
            self.resolve_authorization()?;
        }

        Ok(())
    }

    /// Whether Trellis serves the Console and signs people in to it.
    pub fn console_enabled(&self) -> bool {
        self.console
            .as_ref()
            .and_then(|console| console.enabled)
            .unwrap_or(true)
    }

    /// Resolves the Console's origin and checks installation identity.
    ///
    /// The Console is served at `/console` on the Trellis origin unless
    /// `[console] origin` names a hostname of its own, served by the same
    /// listener. A disabled Console keeps the Trellis origin, where its client
    /// stays registered for when it is turned back on.
    pub fn resolve_console_origin(&self) -> Result<String, ConfigError> {
        let auth = self
            .auth
            .as_ref()
            .ok_or(ConfigError::MissingSection { section: "auth" })?;
        let instance = auth
            .instance_id
            .as_deref()
            .ok_or(ConfigError::MissingSection {
                section: "auth.instance_id",
            })?;
        if trellis_protocol::model::parse_id(
            instance,
            &[trellis_protocol::model::IdKind::Installation],
        )
        .is_err()
        {
            return Err(invalid_authorization(
                "instance_id",
                "must be the installation ID (IN and a ULID) provisioned at initialization",
            ));
        }
        let invalid = |reason| ConfigError::InvalidConsole { reason };
        let trellis = Url::parse(&self.public_origin())
            .map_err(|_| invalid("needs a valid [http] public_origin beside it"))?;
        let console = match self.console.as_ref() {
            Some(ConsoleConfig {
                enabled: Some(false),
                origin: Some(_),
            }) => return Err(invalid("origin names where a served Console runs; drop it")),
            Some(ConsoleConfig {
                origin: Some(origin),
                ..
            }) => {
                let origin =
                    Url::parse(origin).map_err(|_| invalid("origin must be an absolute origin"))?;
                if origin.host().is_none()
                    || !origin.username().is_empty()
                    || origin.password().is_some()
                    || origin.path() != "/"
                    || origin.query().is_some()
                    || origin.fragment().is_some()
                {
                    return Err(invalid(
                        "origin must not contain credentials, a path, a query, or a fragment",
                    ));
                }
                // One listener serves both, so they share its transport.
                if origin.scheme() != trellis.scheme() {
                    return Err(invalid("origin must use the Trellis origin's scheme"));
                }
                if trellis.origin() == origin.origin() {
                    return Err(invalid(
                        "origin must differ from the Trellis origin; leave it out to serve the \
                        Console there",
                    ));
                }
                warn_oauth_cookie_isolation(&trellis, &origin);
                origin.origin().ascii_serialization()
            }
            _ => trellis.origin().ascii_serialization(),
        };
        let private_network = self.nats.as_ref().is_some_and(|nats| nats.private_network);
        if let Some(servers) = self.nats.as_ref().and_then(|nats| nats.servers.as_deref()) {
            for server in servers.split(',') {
                let endpoint = Url::parse(server.trim()).map_err(|_| {
                    invalid_authorization("nats.servers", "must contain absolute NATS endpoints")
                })?;
                let loopback = match endpoint.host() {
                    Some(Host::Domain(host)) => {
                        host == "localhost"
                            || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
                    }
                    Some(Host::Ipv4(ip)) => ip.is_loopback(),
                    Some(Host::Ipv6(ip)) => ip.is_loopback(),
                    _ => false,
                };
                if endpoint.host_str().is_none()
                    || !endpoint.username().is_empty()
                    || endpoint.password().is_some()
                    || !matches!(endpoint.path(), "" | "/")
                    || endpoint.query().is_some()
                    || endpoint.fragment().is_some()
                    // Plaintext never leaves this machine: only another process here
                    // could read loopback or a private container network's
                    // traffic, and it could read secrets.toml too.
                    || !(matches!(endpoint.scheme(), "tls" | "wss")
                        || ((loopback || private_network)
                            && matches!(endpoint.scheme(), "nats" | "ws")))
                {
                    return Err(invalid_authorization(
                        "nats.servers",
                        "requires TLS; plaintext is restricted to loopback or a private network",
                    ));
                }
            }
        }
        Ok(console)
    }

    fn validate_distinct_sqlite_paths(&self) -> Result<(), ConfigError> {
        let path_identity = |path: &PathBuf| {
            let mut candidate = path.clone();
            for _ in 0..40 {
                if !std::fs::symlink_metadata(&candidate)
                    .is_ok_and(|metadata| metadata.file_type().is_symlink())
                {
                    break;
                }
                let Ok(target) = std::fs::read_link(&candidate) else {
                    break;
                };
                candidate = if target.is_absolute() {
                    target
                } else {
                    candidate
                        .parent()
                        .unwrap_or_else(|| std::path::Path::new("."))
                        .join(target)
                };
            }
            let normalized = candidate
                .canonicalize()
                .or_else(|_| {
                    candidate
                        .parent()
                        .unwrap_or_else(|| std::path::Path::new("."))
                        .canonicalize()
                        .map(|parent| {
                            candidate
                                .file_name()
                                .map_or(parent.clone(), |name| parent.join(name))
                        })
                })
                .or_else(|_| std::path::absolute(&candidate))
                .unwrap_or(candidate.clone());
            #[cfg(unix)]
            let file_identity = {
                use std::os::unix::fs::MetadataExt;
                std::fs::metadata(&candidate)
                    .ok()
                    .map(|metadata| (metadata.dev(), metadata.ino()))
            };
            #[cfg(not(unix))]
            let file_identity: Option<()> = None;
            (normalized, file_identity)
        };
        let subsystems = [
            ("platform", self.platform.as_ref()),
            ("jobs", self.jobs.as_ref()),
            ("health", self.health.as_ref()),
            ("events", self.events.as_ref()),
        ];
        for (index, (left_name, left)) in subsystems.iter().enumerate() {
            let Some(left_path) = left
                .and_then(|subsystem| subsystem.storage.as_ref())
                .filter(|storage| storage.kind.trim() == "sqlite")
                .and_then(|storage| storage.path.as_ref())
            else {
                continue;
            };
            let left_identity = path_identity(left_path);
            for (right_name, right) in &subsystems[index + 1..] {
                if right
                    .and_then(|subsystem| subsystem.storage.as_ref())
                    .filter(|storage| storage.kind.trim() == "sqlite")
                    .and_then(|storage| storage.path.as_ref())
                    .is_some_and(|right_path| {
                        let right_identity = path_identity(right_path);
                        right_identity.0 == left_identity.0
                            || left_identity
                                .1
                                .is_some_and(|identity| right_identity.1 == Some(identity))
                    })
                {
                    return Err(ConfigError::SharedSqlitePath {
                        path: left_path.clone(),
                        first: left_name,
                        second: right_name,
                    });
                }
            }
        }
        Ok(())
    }

    /// Returns the configured HTTP port, or the documented local default.
    #[must_use]
    pub fn http_port(&self) -> u16 {
        self.http
            .as_ref()
            .and_then(|http| http.port)
            .unwrap_or(3000)
    }

    /// Returns the configured HTTP bind address.
    ///
    /// An omitted address binds loopback for plaintext development and the
    /// unspecified IPv4 address for TLS or proxy transport.
    #[must_use]
    pub fn http_bind_address(&self) -> IpAddr {
        self.http
            .as_ref()
            .and_then(|http| http.bind_address)
            .unwrap_or(match self.http_transport() {
                ListenerTransport::LoopbackDevelopment => IpAddr::V4(Ipv4Addr::LOCALHOST),
                _ => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            })
    }

    /// Returns the broker WebSocket listener the Trellis listener relays
    /// WebSocket upgrades to, when configured.
    #[must_use]
    pub fn nats_websocket_upstream(&self) -> Option<&str> {
        self.http
            .as_ref()
            .and_then(|http| http.nats_websocket_upstream.as_deref())
    }

    /// The NATS WebSocket URL on the Trellis origin, advertised whenever the
    /// Trellis listener relays the broker's WebSocket.
    #[must_use]
    pub fn same_origin_websocket_url(&self) -> Option<String> {
        self.nats_websocket_upstream()?;
        let origin = self.public_origin();
        let scheme = if origin.starts_with("https://") {
            "wss"
        } else {
            "ws"
        };
        let (_, authority) = origin.split_once("://")?;
        Some(format!("{scheme}://{}", authority.trim_end_matches('/')))
    }

    /// Returns the Trellis listener transport; omission selects loopback development.
    #[must_use]
    pub fn http_transport(&self) -> &ListenerTransport {
        self.http
            .as_ref()
            .and_then(|http| http.transport.as_ref())
            .unwrap_or(&ListenerTransport::LoopbackDevelopment)
    }

    /// Proxies in front of a TLS Trellis listener whose `X-Forwarded-For` names the client.
    #[must_use]
    pub fn http_trusted_proxies(&self) -> &[ipnet::IpNet] {
        self.http
            .as_ref()
            .map_or(&[], |http| http.trusted_proxies.as_slice())
    }

    /// Resolves the canonical public browser origin, defaulting to loopback HTTP.
    #[must_use]
    pub fn public_origin(&self) -> String {
        self.http
            .as_ref()
            .and_then(|http| http.public_origin.as_deref())
            .map(str::trim)
            .filter(|origin| !origin.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("http://localhost:{}", self.http_port()))
    }

    /// Validates that the Trellis listener's transport can protect its public
    /// origin and the Console's, and that broker endpoints use TLS outside
    /// loopback development, without reading any referenced file.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] naming the listener or endpoint that is unsafe.
    pub fn validate_listeners(&self) -> Result<(), ConfigError> {
        self.validate_http_listener()?;
        self.resolve_console_origin().map(|_| ())
    }

    /// Rejects an application listener whose transport cannot protect its public origin.
    fn validate_http_listener(&self) -> Result<(), ConfigError> {
        let public_origin = self.public_origin();
        let origin = Url::parse(&public_origin)
            .ok()
            .filter(|url| CanonicalOrigin::parse(url.as_str()).is_some())
            .ok_or_else(|| ConfigError::InvalidPublicOrigin {
                origin: public_origin.clone(),
            })?;
        // The listener opens a plain TCP connection here for every WebSocket
        // upgrade, so a URL in its place would fail each one with a 502.
        if let Some(upstream) = self.nats_websocket_upstream() {
            let address = Url::parse(&format!("tcp://{upstream}")).ok();
            if upstream.contains("://")
                || !address.is_some_and(|address| {
                    address.host_str().is_some()
                        && address.port().is_some()
                        && address.username().is_empty()
                        && address.path().is_empty()
                        && address.query().is_none()
                        && address.fragment().is_none()
                })
            {
                return Err(ConfigError::InvalidNatsConfig {
                    section: "http",
                    field: "nats_websocket_upstream",
                    reason: "must be the NATS WebSocket listener as host:port, such as \
                        \"trellis-nats:8080\"",
                });
            }
        }
        validate_listener_transport(&origin, self.http_bind_address(), self.http_transport())
            .map_err(|reason| ConfigError::InvalidHttpTransport {
                origin: public_origin,
                reason,
            })
    }

    /// Resolves validated storage for the platform subsystem.
    pub fn platform_storage_backend(&self) -> Result<StorageBackend, ConfigError> {
        self.subsystem_storage_backend(SubsystemName::Platform, self.platform.as_ref())
    }

    /// Resolves validated storage for the jobs subsystem.
    pub fn jobs_storage_backend(&self) -> Result<StorageBackend, ConfigError> {
        self.subsystem_storage_backend(SubsystemName::Jobs, self.jobs.as_ref())
    }

    /// Resolves validated storage for the health subsystem.
    pub fn health_storage_backend(&self) -> Result<StorageBackend, ConfigError> {
        self.subsystem_storage_backend(SubsystemName::Health, self.health.as_ref())
    }

    /// Resolves validated storage for the Events subsystem.
    pub fn events_storage_backend(&self) -> Result<StorageBackend, ConfigError> {
        self.subsystem_storage_backend(SubsystemName::Events, self.events.as_ref())
    }

    /// Resolves runtime NATS connection settings into required, non-optional values.
    pub fn resolve_nats_runtime(&self) -> Result<ResolvedRuntimeNatsConfig, ConfigError> {
        let nats = self
            .nats
            .as_ref()
            .ok_or(ConfigError::MissingSection { section: "nats" })?;
        if nats
            .replicas
            .is_some_and(|replicas| replicas == 0 || replicas > 5)
        {
            return Err(ConfigError::InvalidNatsConfig {
                section: "nats",
                field: "replicas",
                reason: "must be between 1 and 5",
            });
        }
        if nats.managed && nats.replicas.is_some_and(|replicas| replicas > 1) {
            return Err(ConfigError::InvalidNatsConfig {
                section: "nats",
                field: "replicas",
                reason: "managed NATS runs a single server and supports only replicas = 1",
            });
        }
        let users = &self.secrets.nats.users;
        Ok(ResolvedRuntimeNatsConfig {
            servers: require_string("nats", "servers", nats.servers.as_deref())?,
            ca_certificate: nats.ca_certificate.clone(),
            trellis_creds: users.trellis.as_ref().map(NatsUser::creds).ok_or(
                ConfigError::MissingSecret {
                    name: "nats.users.trellis",
                },
            )?,
            auth_creds: users.auth.as_ref().map(NatsUser::creds),
            system_creds: users.system.as_ref().map(NatsUser::creds),
            tls_server_name: None,
        })
    }

    /// Resolves runtime NATS connection settings, optionally replacing the configured
    /// server list with `servers_override` (the managed local NATS server used by
    /// `trellis-server`). Everything else resolves identically to
    /// [`RuntimeConfig::resolve_nats_runtime`].
    pub fn resolve_nats_runtime_with(
        &self,
        servers_override: Option<&str>,
    ) -> Result<ResolvedRuntimeNatsConfig, ConfigError> {
        let mut resolved = self.resolve_nats_runtime()?;
        if let Some(servers) = servers_override {
            // The managed broker's certificate names the host clients reach it
            // by, not the loopback address the runtime dials.
            resolved.tls_server_name = resolved
                .servers
                .split(',')
                .next()
                .and_then(|server| Url::parse(server.trim()).ok())
                .filter(|server| server.scheme() == "tls")
                .and_then(|server| match server.host()? {
                    Host::Domain(name) => Some(name.to_owned()),
                    Host::Ipv4(address) => Some(address.to_string()),
                    Host::Ipv6(address) => Some(address.to_string()),
                });
            resolved.servers = servers.to_string();
        }
        Ok(resolved)
    }

    /// Resolves the NATS auth-callout keys from `secrets.toml`.
    pub fn resolve_nats_auth_callout(&self) -> Result<ResolvedNatsAuthCalloutConfig, ConfigError> {
        let callout = &self.secrets.nats.auth_callout;
        let key = |value: Option<&String>, name| secrets::require(value, name).map(str::to_owned);
        Ok(ResolvedNatsAuthCalloutConfig {
            sentinel_public_key: key(
                callout.sentinel_public_key.as_ref(),
                "nats.auth_callout.sentinel_public_key",
            )?,
            issuer_signing_seed: key(
                callout.issuer_signing_seed.as_ref(),
                "nats.auth_callout.issuer_signing_seed",
            )?,
            target_signing_seed: key(
                callout.target_signing_seed.as_ref(),
                "nats.auth_callout.target_signing_seed",
            )?,
            xkey_seed: key(callout.xkey_seed.as_ref(), "nats.auth_callout.xkey_seed")?,
        })
    }

    /// Resolves runtime lease settings with defaults applied.
    pub fn resolve_leases(&self) -> Result<ResolvedLeasesConfig, ConfigError> {
        let leases = self
            .leases
            .as_ref()
            .ok_or(ConfigError::MissingSection { section: "leases" })?;
        leases.resolve()
    }

    /// JetStream replica count for Trellis-managed streams, KV buckets, and object stores.
    ///
    /// Prefers `[nats] replicas`, falls back to `[leases] replicas` when
    /// configured, and defaults to `1`.
    pub fn jetstream_replicas(&self) -> usize {
        let configured = self
            .nats
            .as_ref()
            .and_then(|nats| nats.replicas)
            .or_else(|| self.leases.as_ref().and_then(|leases| leases.replicas))
            .unwrap_or(1);
        usize::from(configured.max(1))
    }

    /// Resolves and validates authorization trust/context configuration.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when the authorization section is missing or a
    /// trust path, policy bound, bucket name, or replica count is invalid.
    pub fn resolve_authorization(&self) -> Result<&AuthorizationConfig, ConfigError> {
        let authorization = self
            .auth
            .as_ref()
            .and_then(|auth| auth.authorization.as_ref())
            .ok_or(ConfigError::MissingSection {
                section: "auth.authorization",
            })?;
        authorization.validate()?;
        Ok(authorization)
    }

    fn validate_subsystem(
        &self,
        name: SubsystemName,
        subsystem: Option<&SubsystemConfig>,
    ) -> Result<(), ConfigError> {
        let subsystem = subsystem.ok_or(ConfigError::MissingSection {
            section: name.as_str(),
        })?;
        let storage = subsystem
            .storage
            .as_ref()
            .ok_or(ConfigError::MissingSection {
                section: storage_section_name(name),
            })?;

        storage.resolve_backend(storage_section_name(name))?;

        let section = name.as_str();
        let invalid = |field: &'static str, reason: String| ConfigError::InvalidRetention {
            section,
            field,
            reason,
        };
        let (history, transport, dead_letters, platform_retention) = match name {
            SubsystemName::Platform => (false, false, false, true),
            SubsystemName::Jobs => (true, false, false, false),
            SubsystemName::Health => (true, true, false, false),
            SubsystemName::Events => (true, false, true, false),
        };
        for (field, read, set) in [
            (
                "history_retention_days",
                history,
                subsystem.history_retention_days.is_some(),
            ),
            (
                "transport_retention_hours",
                transport,
                subsystem.transport_retention_hours.is_some(),
            ),
            (
                "transport_max_bytes",
                transport,
                subsystem.transport_max_bytes.is_some(),
            ),
            (
                "dead_letter_retention_days",
                dead_letters,
                subsystem.dead_letter_retention_days.is_some(),
            ),
            (
                "terminal_operation_retention_seconds",
                platform_retention,
                subsystem.terminal_operation_retention_seconds.is_some(),
            ),
            (
                "audit_retention_days",
                platform_retention,
                subsystem.audit_retention_days.is_some(),
            ),
        ] {
            if set && !read {
                return Err(invalid(field, "is not read in this section".to_owned()));
            }
        }
        for (field, zero) in [
            (
                "history_retention_days",
                subsystem.history_retention_days == Some(0),
            ),
            (
                "transport_retention_hours",
                subsystem.transport_retention_hours == Some(0),
            ),
            (
                "transport_max_bytes",
                subsystem.transport_max_bytes == Some(0),
            ),
            (
                "terminal_operation_retention_seconds",
                subsystem.terminal_operation_retention_seconds == Some(0),
            ),
            (
                "audit_retention_days",
                subsystem.audit_retention_days == Some(0),
            ),
        ] {
            if zero {
                return Err(invalid(field, "must be greater than zero".to_owned()));
            }
        }
        // A removed dead letter must not be recorded again: its original
        // event stays deliverable for the event stream's whole retention, and
        // the journal entry is what makes a repeated exhaustion a duplicate.
        if subsystem
            .dead_letter_retention_days
            .is_some_and(|days| days < EVENT_STREAM_RETENTION_DAYS)
        {
            return Err(invalid(
                "dead_letter_retention_days",
                format!(
                    "must be at least {EVENT_STREAM_RETENTION_DAYS}, the event stream's \
                    retention, so a removed dead letter cannot be recorded again"
                ),
            ));
        }

        Ok(())
    }

    /// Days the Events projection keeps recorded events.
    pub fn events_history_retention_days(&self) -> u32 {
        self.events
            .as_ref()
            .and_then(|events| events.history_retention_days)
            .unwrap_or(DEFAULT_EVENTS_HISTORY_DAYS)
    }

    /// Days a resolved or dismissed dead letter and an unconsumed replay are kept.
    pub fn dead_letter_retention_days(&self) -> u32 {
        self.events
            .as_ref()
            .and_then(|events| events.dead_letter_retention_days)
            .unwrap_or(DEFAULT_DEAD_LETTER_RETENTION_DAYS)
    }

    /// Days of job lifecycle the Jobs streams and settled job rows are kept.
    pub fn jobs_history_retention_days(&self) -> u32 {
        self.jobs
            .as_ref()
            .and_then(|jobs| jobs.history_retention_days)
            .unwrap_or(DEFAULT_JOBS_HISTORY_DAYS)
    }

    /// Seconds terminal (`completed`, `failed`, `cancelled`) operation records
    /// are kept in `KV_trellis_operations_<deployment>` before GC purges them.
    pub fn terminal_operation_retention_seconds(&self) -> u64 {
        self.platform
            .as_ref()
            .and_then(|platform| platform.terminal_operation_retention_seconds)
            .unwrap_or(7 * 86_400)
    }

    /// Days security audit rows remain in SQLite before signed archive compaction.
    pub fn audit_retention_days(&self) -> u32 {
        self.platform
            .as_ref()
            .and_then(|platform| platform.audit_retention_days)
            .unwrap_or(90)
    }

    fn subsystem_storage_backend(
        &self,
        name: SubsystemName,
        subsystem: Option<&SubsystemConfig>,
    ) -> Result<StorageBackend, ConfigError> {
        let subsystem = subsystem.ok_or(ConfigError::MissingSection {
            section: name.as_str(),
        })?;
        let storage = subsystem
            .storage
            .as_ref()
            .ok_or(ConfigError::MissingSection {
                section: storage_section_name(name),
            })?;
        storage.resolve_backend(storage_section_name(name))
    }

    fn resolve_relative_paths(&mut self, base_dir: &Path) {
        resolve_path(base_dir, &mut self.event_context_digest_file);
        if let Some(tls) = &mut self.tls {
            resolve_path(base_dir, &mut tls.generated_ca_certificate);
        }
        if let Some(nats) = &mut self.nats {
            resolve_path(base_dir, &mut nats.ca_certificate);
            resolve_path(base_dir, &mut nats.system_credentials);
            resolve_path(base_dir, &mut nats.operator_signing_key);
        }
        if let Some(ListenerTransport::Tls {
            certificate_chain,
            private_key,
        }) = self.http.as_mut().and_then(|http| http.transport.as_mut())
        {
            resolve_required_path(base_dir, certificate_chain);
            resolve_required_path(base_dir, private_key);
        }
        for storage in [
            self.platform
                .as_mut()
                .and_then(|subsystem| subsystem.storage.as_mut()),
            self.jobs
                .as_mut()
                .and_then(|subsystem| subsystem.storage.as_mut()),
            self.health
                .as_mut()
                .and_then(|subsystem| subsystem.storage.as_mut()),
            self.events
                .as_mut()
                .and_then(|subsystem| subsystem.storage.as_mut()),
        ]
        .into_iter()
        .flatten()
        {
            resolve_path(base_dir, &mut storage.path);
        }
    }

    fn resolve_path_defaults(
        &mut self,
        base_dir: &Path,
        defaults: RuntimePathDefaults,
    ) -> RuntimePathDefaults {
        let paths = self.paths.get_or_insert_with(RuntimePathsConfig::default);
        for path in [
            &mut paths.data,
            &mut paths.state,
            &mut paths.cache,
            &mut paths.runtime,
            &mut paths.logs,
        ] {
            resolve_path(base_dir, path);
        }
        RuntimePathDefaults {
            data: paths.data.clone().unwrap_or(defaults.data),
            state: paths.state.clone().unwrap_or(defaults.state),
            cache: paths.cache.clone().unwrap_or(defaults.cache),
            runtime: paths.runtime.clone().unwrap_or(defaults.runtime),
            logs: paths.logs.clone().unwrap_or(defaults.logs),
        }
    }

    /// Gives every section a person may leave out the value Trellis uses
    /// when they do, so `config.toml` holds only what differs per installation.
    pub fn fill_defaults(&mut self) {
        let sqlite = || StorageConfig {
            kind: "sqlite".to_string(),
            path: None,
            url: None,
            journal_mode: Some("wal".to_string()),
            busy_timeout_ms: Some(5_000),
            single_writer: Some(true),
        };
        let subsystem =
            |history: Option<u32>, hours: Option<u32>, bytes: Option<u64>, days: Option<u32>| {
                SubsystemConfig {
                    storage: Some(sqlite()),
                    history_retention_days: history,
                    transport_retention_hours: hours,
                    transport_max_bytes: bytes,
                    dead_letter_retention_days: days,
                    terminal_operation_retention_seconds: None,
                    audit_retention_days: None,
                }
            };
        for (section, retention) in [
            (&mut self.platform, (None, None, None, None)),
            (
                &mut self.jobs,
                (Some(DEFAULT_JOBS_HISTORY_DAYS), None, None, None),
            ),
            (&mut self.health, (Some(30), Some(24), None, None)),
            (
                &mut self.events,
                (
                    Some(DEFAULT_EVENTS_HISTORY_DAYS),
                    None,
                    None,
                    Some(DEFAULT_DEAD_LETTER_RETENTION_DAYS),
                ),
            ),
        ] {
            let (history, hours, bytes, days) = retention;
            let filled = section.get_or_insert_with(|| subsystem(history, hours, bytes, days));
            let storage = filled.storage.get_or_insert_with(sqlite);
            if storage.kind.trim() == "sqlite" {
                storage
                    .journal_mode
                    .get_or_insert_with(|| "wal".to_string());
                storage.busy_timeout_ms.get_or_insert(5_000);
                storage.single_writer.get_or_insert(true);
            }
        }
        let default_replicas = self
            .nats
            .as_ref()
            .and_then(|nats| nats.replicas)
            .unwrap_or(1);
        let leases = self.leases.get_or_insert_with(|| LeasesConfig {
            bucket: Some("trellis_runtime_leases".to_string()),
            replicas: Some(default_replicas),
            ttl_ms: Some(30_000),
            renew_ms: Some(5_000),
        });
        if leases.replicas.is_none() {
            leases.replicas = Some(default_replicas);
        }
        let auth = self.auth.get_or_insert_with(|| AuthConfig {
            avatar: None,
            instance_id: None,
            authorization: None,
            administration: AdministrationConfig::default(),
            tenant_base_domain: None,
        });
        auth.authorization.get_or_insert(AuthorizationConfig {
            context_lifetime_seconds: 300,
            allowed_clock_skew_seconds: 30,
            oauth_admission_lifetime_seconds: 300,
            issuer_activation_delay_seconds: default_issuer_activation_delay_seconds(),
        });
    }

    fn apply_mutable_path_defaults(&mut self, paths: &RuntimePathDefaults) {
        if self.event_context_digest_file.is_none() {
            self.event_context_digest_file = Some(paths.state.join("event-context.digest"));
        }
        for (name, subsystem) in [
            ("platform", self.platform.as_mut()),
            ("jobs", self.jobs.as_mut()),
            ("health", self.health.as_mut()),
            ("events", self.events.as_mut()),
        ] {
            let Some(storage) = subsystem.and_then(|subsystem| subsystem.storage.as_mut()) else {
                continue;
            };
            if storage.kind.trim() == "sqlite" && storage.path.is_none() {
                storage.path = Some(paths.data.join(format!("{name}.sqlite")));
            }
        }
    }
}

/// Origins isolate JavaScript, but cookies are hostname-scoped, not port-scoped.
/// A loopback host is a development installation where every server on it is
/// the operator's own, so sharing it is expected and not reported.
///
/// Config validation and every client registration check the same pairs, so
/// each pair is reported once per process.
pub(crate) fn warn_oauth_cookie_isolation(oauth: &Url, application: &Url) {
    static WARNED: std::sync::Mutex<std::collections::BTreeSet<(String, String)>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    let loopback = match oauth.host() {
        Some(Host::Domain(host)) => host == "localhost",
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    };
    if loopback
        || oauth.host_str() != application.host_str()
        || oauth.origin() == application.origin()
    {
        return;
    }
    let pair = (
        oauth.origin().ascii_serialization(),
        application.origin().ascii_serialization(),
    );
    if WARNED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(pair)
    {
        tracing::warn!(
            security_event = "oauth_cookie_isolation_at_risk",
            oauth_origin = %oauth.origin().ascii_serialization(),
            application_origin = %application.origin().ascii_serialization(),
            "SECURITY WARNING: OAuth login cookies can be sent to application \
            servers on this shared hostname. Different ports and HttpOnly do NOT \
            isolate these cookies. A compromised application server could steal a \
            portal session. Use a dedicated OAuth hostname."
        );
    }
}

/// Optional host path-root overrides from the `[paths]` config section.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimePathsConfig {
    /// Default root for subsystem databases and other durable data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<PathBuf>,
    /// Default root for mutable runtime state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<PathBuf>,
    /// Default root for downloaded and reusable cache entries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache: Option<PathBuf>,
    /// Default root for process-lifetime files such as pid files.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime: Option<PathBuf>,
    /// Default root for server and managed-child logs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs: Option<PathBuf>,
}

/// Effective mutable path roots selected by the host profile and runtime config.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimePathDefaults {
    /// Root for durable subsystem data.
    pub data: PathBuf,
    /// Root for mutable runtime state.
    pub state: PathBuf,
    /// Root for reusable cache entries.
    pub cache: PathBuf,
    /// Root for process-lifetime files.
    pub runtime: PathBuf,
    /// Root for log files.
    pub logs: PathBuf,
}

impl RuntimePathDefaults {
    /// Resolve Linux system/FHS mutable roots for server and offline administration.
    ///
    /// # Errors
    /// Fails on platforms where the system host profile is unsupported.
    pub fn system_profile() -> Result<Self, std::io::Error> {
        #[cfg(not(target_os = "linux"))]
        return Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "--system is supported only on Linux",
        ));
        #[cfg(target_os = "linux")]
        Ok(Self {
            data: "/var/lib/trellis".into(),
            state: "/var/lib/trellis".into(),
            cache: "/var/cache/trellis".into(),
            runtime: "/run/trellis".into(),
            logs: "/var/log/trellis".into(),
        })
    }

    /// Reads a folder variable such as `XDG_STATE_HOME` or `HOME` through
    /// `get`. An empty or relative value counts as unset, as the XDG base
    /// directory specification requires, so no default folder depends on the
    /// working directory.
    pub fn user_folder(
        get: impl Fn(&str) -> Option<std::ffi::OsString>,
        variable: &str,
    ) -> Option<PathBuf> {
        get(variable)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    }

    /// Resolve the ordinary user host's mutable roots for both server startup
    /// and offline administration, using the same XDG environment policy.
    ///
    /// Process-lifetime files go in `$XDG_RUNTIME_DIR/trellis`, or without it
    /// in the state folder's `run`, never the shared temp directory. An empty
    /// or relative variable counts as unset.
    ///
    /// # Errors
    /// Fails when a folder's XDG variable is unset and neither HOME nor
    /// USERPROFILE identifies the user profile; the message names the
    /// variables to set.
    pub fn user_profile(
        get: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Self, std::io::Error> {
        let folder = |variable: &str| Self::user_folder(&get, variable);
        let home = folder("HOME").or_else(|| folder("USERPROFILE"));
        let root = |variable: &str, fallback: &str| {
            folder(variable)
                .or_else(|| home.as_ref().map(|home| home.join(fallback)))
                .map(|path| path.join("trellis"))
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "cannot find the user's Trellis folders: set {variable} or HOME \
                            to an absolute path"
                        ),
                    )
                })
        };
        let state = root("XDG_STATE_HOME", ".local/state");
        let runtime = match folder("XDG_RUNTIME_DIR") {
            Some(value) => value.join("trellis"),
            None => state.as_ref().map(|state| state.join("run")).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "cannot find the user's Trellis folders: set XDG_RUNTIME_DIR, \
                        XDG_STATE_HOME or HOME to an absolute path",
                )
            })?,
        };
        let state = state?;
        Ok(Self {
            data: root("XDG_DATA_HOME", ".local/share")?,
            logs: state.join("log"),
            state,
            cache: Self::user_cache(&get)?,
            runtime,
        })
    }

    /// The user's shared Trellis cache, `$XDG_CACHE_HOME/trellis` or else
    /// `~/.cache/trellis`, which a self-contained bundle also uses so bundles
    /// download NATS once. It needs no other user folder. An empty or relative
    /// variable counts as unset.
    ///
    /// # Errors
    /// Fails when neither XDG_CACHE_HOME nor HOME or USERPROFILE is an
    /// absolute path; the message names the variables to set.
    pub fn user_cache(
        get: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<PathBuf, std::io::Error> {
        let folder = |variable: &str| Self::user_folder(&get, variable);
        folder("XDG_CACHE_HOME")
            .or_else(|| {
                folder("HOME")
                    .or_else(|| folder("USERPROFILE"))
                    .map(|home| home.join(".cache"))
            })
            .map(|path| path.join("trellis"))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "cannot find the user's Trellis folders: set XDG_CACHE_HOME or HOME \
                    to an absolute path",
                )
            })
    }
}

/// HTTP listener configuration for the runtime.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    /// TCP port for the HTTP server.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// Address the HTTP listener binds to. Absent binds the unspecified IPv4 address.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_address: Option<IpAddr>,
    /// The Trellis origin: sign-in's issuer and the address clients use.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_origin: Option<String>,
    /// Listener transport. Absent selects loopback-only plaintext development.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<ListenerTransport>,
    /// `host:port` of the broker's plaintext WebSocket listener. When set, the
    /// listener relays every WebSocket upgrade to it, whatever its path, so
    /// clients reach NATS on this origin with this listener's certificate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nats_websocket_upstream: Option<String>,
    /// Reverse-proxy addresses or CIDR ranges whose `X-Forwarded-For` header
    /// identifies the client for request admission, for a proxy in front of a
    /// TLS listener, such as one that re-encrypts. A `proxy` transport already
    /// serves only its own trusted proxies and presents the forwarded client.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trusted_proxies: Vec<ipnet::IpNet>,
}

/// A canonical `scheme://host[:port]` browser origin.
struct CanonicalOrigin;

impl CanonicalOrigin {
    /// Accepts only an HTTP(S) origin without credentials, query, or fragment.
    fn parse(value: &str) -> Option<Self> {
        let url = Url::parse(value.trim()).ok()?;
        (matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none())
        .then_some(Self)
    }
}

/// NATS configuration for runtime connections and auth callout material.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NatsConfig {
    /// `trellis-server` starts and stops the NATS server described by
    /// `nats.conf` beside the config file. Off, it connects to `servers`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub managed: bool,
    /// NATS server URL or comma-separated URLs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub servers: Option<String>,
    /// Additional PEM CA trusted for runtime NATS TLS connections.
    ///
    /// Required when the broker certificate chains to a private CA, including the
    /// Trellis-generated installation CA. Publicly trusted brokers omit it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_certificate: Option<PathBuf>,
    /// `servers` is reached over a network only this installation uses, such
    /// as a Quadlet's container network, so it may be plaintext `nats://`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub private_network: bool,
    /// The NATS system account user's `.creds` file. With
    /// `operator_signing_key`, Trellis creates its own accounts and users on
    /// the NATS servers when it starts, and updates them on later starts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_credentials: Option<PathBuf>,
    /// A NATS operator signing key seed (`SO...`) the operator made for
    /// Trellis; it signs the accounts Trellis creates.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operator_signing_key: Option<PathBuf>,
    /// JetStream replica count for Trellis-managed streams, KV buckets, and object stores.
    ///
    /// Defaults to `1` for a single NATS server; set `3` for a three-node cluster.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicas: Option<u16>,
}

/// Resolved runtime NATS credential configuration.
#[derive(Clone, Eq, PartialEq)]
pub struct ResolvedRuntimeNatsConfig {
    /// NATS server URL or comma-separated URLs.
    pub servers: String,
    /// Additional PEM CA trusted for NATS TLS connections.
    pub ca_certificate: Option<PathBuf>,
    /// Trellis-account runtime user, as a `.creds` file's contents.
    pub trellis_creds: String,
    /// Auth-account runtime user, which only the platform role needs.
    pub auth_creds: Option<String>,
    /// System-account runtime user, which only the platform role needs.
    pub system_creds: Option<String>,
    /// The name the broker's certificate carries when `servers` reaches it by
    /// another address: the configured host, for a managed broker at loopback.
    pub tls_server_name: Option<String>,
}

impl ResolvedRuntimeNatsConfig {
    /// Each URL in `servers`, which a connection tries in turn.
    pub fn server_urls(&self) -> Vec<String> {
        self.servers
            .split(',')
            .map(|server| server.trim().to_owned())
            .collect()
    }

    /// The auth and system users the platform role connects as.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::MissingSecret`] when `secrets.toml` lacks either.
    pub fn platform_creds(&self) -> Result<(&str, &str), ConfigError> {
        Ok((
            self.auth_creds
                .as_deref()
                .ok_or(ConfigError::MissingSecret {
                    name: "nats.users.auth",
                })?,
            self.system_creds
                .as_deref()
                .ok_or(ConfigError::MissingSecret {
                    name: "nats.users.system",
                })?,
        ))
    }
}

impl std::fmt::Debug for ResolvedRuntimeNatsConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResolvedRuntimeNatsConfig")
            .field("servers", &self.servers)
            .field("ca_certificate", &self.ca_certificate)
            .field("tls_server_name", &self.tls_server_name)
            .finish_non_exhaustive()
    }
}

/// Resolved NATS auth-callout signing and encryption keys.
#[derive(Clone, Eq, PartialEq)]
pub struct ResolvedNatsAuthCalloutConfig {
    /// Public key of the sentinel user.
    pub sentinel_public_key: String,
    /// Auth issuer signing seed.
    pub issuer_signing_seed: String,
    /// Trellis target signing seed.
    pub target_signing_seed: String,
    /// Auth-callout xkey seed.
    pub xkey_seed: String,
}

impl std::fmt::Debug for ResolvedNatsAuthCalloutConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResolvedNatsAuthCalloutConfig")
            .field("sentinel_public_key", &self.sentinel_public_key)
            .finish_non_exhaustive()
    }
}

/// Browser/client connection hints emitted by the runtime.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    /// WebSocket NATS server URLs for browser clients.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ws_nats_servers: Option<Vec<String>>,
    /// NATS server URLs for non-browser clients.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nats_servers: Option<Vec<String>>,
}

/// Runtime lease configuration.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LeasesConfig {
    /// NATS KV bucket used for runtime leases.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    /// NATS KV replica count for runtime lease durability.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicas: Option<u16>,
    /// Lease time-to-live in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
    /// Lease renewal interval in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renew_ms: Option<u64>,
}

impl LeasesConfig {
    /// Resolves this raw lease config with defaults applied.
    pub(crate) fn resolve(&self) -> Result<ResolvedLeasesConfig, ConfigError> {
        let ttl_ms = self.ttl_ms.unwrap_or(30_000);
        let renew_ms = self.renew_ms.unwrap_or(5_000);
        if ttl_ms == 0 {
            return Err(ConfigError::InvalidLeasesConfig {
                section: "leases",
                field: "ttl_ms",
                reason: "must be greater than zero",
            });
        }
        if renew_ms == 0
            || renew_ms
                .checked_mul(3)
                .is_none_or(|interval| interval > ttl_ms)
        {
            return Err(ConfigError::InvalidLeasesConfig {
                section: "leases",
                field: "renew_ms",
                reason: "must be greater than zero and at most one third of ttl_ms",
            });
        }
        Ok(ResolvedLeasesConfig {
            bucket: self
                .bucket
                .as_deref()
                .unwrap_or("trellis_runtime_leases")
                .to_owned(),
            replicas: self.replicas.ok_or(ConfigError::InvalidLeasesConfig {
                section: "leases",
                field: "replicas",
                reason: "must be configured explicitly",
            })?,
            ttl_ms,
            renew_ms,
        })
    }
}

/// Resolved runtime lease configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedLeasesConfig {
    /// NATS KV bucket used for runtime leases.
    pub bucket: String,
    /// NATS KV replica count for runtime lease durability.
    pub replicas: u16,
    /// Lease time-to-live in milliseconds.
    pub ttl_ms: u64,
    /// Lease renewal interval in milliseconds.
    pub renew_ms: u64,
}

/// Runtime authentication configuration.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Optional external profile-image resolution policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar: Option<AvatarConfig>,
    /// Stable installation ULID, provisioned once and retained across key rotations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    /// Authorization trust and short-lived context runtime configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorization: Option<AuthorizationConfig>,
    /// Safeguards on delegating administrative capabilities to apps.
    #[serde(default)]
    pub administration: AdministrationConfig,
    /// Optional base domain for subdomain tenant routing (e.g., `trellis.example.com`
    /// allows `krishi-dev.trellis.example.com` as an alias for `/t/krishi-dev`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_base_domain: Option<String>,
}

/// Safeguards on delegating `trellis.*` administrative capabilities to an app.
/// Every safeguard is on unless the operator turns it off.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AdministrationConfig {
    /// Consent asks for a separate confirmation that the app may manage this
    /// Trellis installation.
    pub confirm_on_consent: bool,
    /// Only OAuth clients an administrator registered may receive
    /// administrative capabilities.
    pub registered_clients_only: bool,
}

impl Default for AdministrationConfig {
    fn default() -> Self {
        Self {
            confirm_on_consent: true,
            registered_clients_only: true,
        }
    }
}

/// External image policy. Disabling immediately prevents serving remote-derived
/// images, including already cached ones. Local initials remain available.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AvatarConfig {
    /// Fetch public HTTPS OIDC, owner-override and verified-email Gravatar images.
    pub external_fetch_enabled: bool,
}

/// Where the bundled Console is served. Without this section, the Console is
/// served at `/console` on the Trellis origin.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConsoleConfig {
    /// `false` serves no Console at all: its pages are absent and sign-in
    /// refuses its client. Defaults to `true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// A hostname of the Console's own, distinct from the Trellis origin and
    /// served by the Trellis listener. Its pages then run apart from sign-in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
}

/// Transport for a runtime HTTP listener; failed TLS never becomes plaintext.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum ListenerTransport {
    /// HTTPS using PEM certificate and key files, generated or operator-supplied.
    ///
    /// The runtime reloads replaced files without restarting.
    Tls {
        /// PEM leaf certificate followed by intermediates.
        certificate_chain: PathBuf,
        /// PEM private key matching the certificate.
        private_key: PathBuf,
    },
    /// Plaintext behind an HTTPS-terminating reverse proxy.
    ///
    /// The public origin remains HTTPS. With `trusted_proxies`, only peers
    /// inside them are served, and only their `X-Forwarded-For` entries
    /// identify the client. Without them, every peer is served and the client
    /// is the last `X-Forwarded-For` entry, so the network in front must let
    /// only the proxy reach the port.
    Proxy {
        /// Networks of the reverse proxies allowed to connect.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        trusted_proxies: Vec<ipnet::IpNet>,
    },
    /// HTTPS with a CA and certificate Trellis creates and renews itself, in
    /// `tls/` under the data folder. For development and tests only: browsers
    /// and clients trust the CA only when told to, and Trellis warns about it
    /// in its logs, the Console and the Portal.
    Generated,
    /// Explicitly insecure development mode restricted to loopback.
    LoopbackDevelopment,
}

/// Checks that `transport` can protect `origin` when bound at `bind_address`.
pub(crate) fn validate_listener_transport(
    origin: &Url,
    bind_address: IpAddr,
    transport: &ListenerTransport,
) -> Result<(), &'static str> {
    match transport {
        ListenerTransport::Tls {
            certificate_chain,
            private_key,
        } => {
            if origin.scheme() != "https"
                || certificate_chain.as_os_str().is_empty()
                || private_key.as_os_str().is_empty()
            {
                return Err("tls requires an HTTPS origin and certificate/key paths");
            }
        }
        ListenerTransport::Proxy { .. } => {
            if origin.scheme() != "https" {
                return Err("proxy requires an HTTPS public origin");
            }
        }
        ListenerTransport::Generated => {
            if origin.scheme() != "https" {
                return Err("generated requires an HTTPS public origin");
            }
        }
        ListenerTransport::LoopbackDevelopment => {
            let local = match origin.host() {
                Some(Host::Ipv4(ip)) => ip.is_loopback(),
                Some(Host::Ipv6(ip)) => ip.is_loopback(),
                Some(Host::Domain(host)) => host == "localhost",
                None => false,
            };
            if origin.scheme() != "http" || !local || !bind_address.is_loopback() {
                return Err(
                    "plaintext is restricted to loopback development: use an HTTP loopback \
                    origin and a loopback bind address, or select tls or proxy transport",
                );
            }
        }
    }
    Ok(())
}

/// Installation TLS metadata.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// Certificate of the Trellis-generated installation CA.
    ///
    /// Present only when Trellis generated the serving certificates. The runtime
    /// then warns operators and every Console user, and reports the CA
    /// fingerprint and leaf expiry so trust can be verified out of band.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generated_ca_certificate: Option<PathBuf>,
}

/// Authorization context-runtime policy. The issuer's signing seed is
/// `authorization_issuer_seed` in `secrets.toml`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorizationConfig {
    /// Maximum newly issued context lifetime in seconds.
    pub context_lifetime_seconds: u64,
    /// Verification clock skew in seconds.
    pub allowed_clock_skew_seconds: u64,
    /// Maximum signed OAuth admission lifetime in seconds.
    #[serde(default = "default_oauth_admission_lifetime_seconds")]
    pub oauth_admission_lifetime_seconds: u64,
    /// Seconds between announcing a rotated-in issuer key, with its chain link
    /// published, and signing with it.
    #[serde(default = "default_issuer_activation_delay_seconds")]
    pub issuer_activation_delay_seconds: u64,
}

fn default_oauth_admission_lifetime_seconds() -> u64 {
    300
}

/// Long enough for the chain link to reach every NATS node, including a
/// lagging replica, before anything the new key signs does.
fn default_issuer_activation_delay_seconds() -> u64 {
    60
}

impl AuthorizationConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.context_lifetime_seconds == 0 || self.context_lifetime_seconds > 3_600 {
            return Err(invalid_authorization(
                "context_lifetime_seconds",
                "must be between 1 and 3600",
            ));
        }
        if self.allowed_clock_skew_seconds > 300
            || self.allowed_clock_skew_seconds >= self.context_lifetime_seconds
        {
            return Err(invalid_authorization(
                "allowed_clock_skew_seconds",
                "must not exceed 300 and must be less than context_lifetime_seconds",
            ));
        }
        if !(1..=300).contains(&self.oauth_admission_lifetime_seconds) {
            return Err(invalid_authorization(
                "oauth_admission_lifetime_seconds",
                "must be between 1 and 300",
            ));
        }
        // Participants refuse a chain link announcing its key further ahead.
        if self.issuer_activation_delay_seconds == 0
            || self.issuer_activation_delay_seconds
                > trellis_protocol::MAX_ISSUER_ACTIVATION_DELAY_SECONDS.unsigned_abs()
        {
            return Err(invalid_authorization(
                "issuer_activation_delay_seconds",
                "must be between 1 and 3600",
            ));
        }
        Ok(())
    }
}

/// Configuration for a built-in runtime subsystem.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SubsystemConfig {
    /// Storage configuration for the subsystem.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageConfig>,
    /// Days of SQL history kept: health intervals and metric buckets, recorded
    /// events, or settled job history. For `[jobs]` it is also how long a job
    /// waits for a worker, and the Jobs streams keep one day more.
    /// Read by `[health]`, `[events]` and `[jobs]`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history_retention_days: Option<u32>,
    /// Health transport replay retention in hours. Read by `[health]` only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport_retention_hours: Option<u32>,
    /// Health transport maximum retained bytes. Unset, the stream has no size
    /// bound, so JetStream reserves no storage for it. Read by `[health]` only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport_max_bytes: Option<u64>,
    /// Days a resolved or dismissed dead letter, and an unconsumed replay, is
    /// kept. Read by `[events]` only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_letter_retention_days: Option<u32>,
    /// Seconds terminal (`completed`, `failed`, `cancelled`) operation records
    /// are kept in `KV_trellis_operations_<deployment>` before GC purges them.
    /// Read by `[platform]` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_operation_retention_seconds: Option<u64>,
    /// Days security audit rows remain in SQLite before signed archive
    /// compaction. Read by `[platform]` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_retention_days: Option<u32>,
}

/// Storage configuration for a built-in runtime subsystem.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    /// Storage backend kind. Only `sqlite` is implemented today.
    pub kind: String,
    /// SQLite database path. Required when `kind` is `sqlite`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    /// Postgres connection URL. Reserved for the future Postgres backend.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// SQLite journal mode, commonly `wal`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub journal_mode: Option<String>,
    /// SQLite busy timeout in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub busy_timeout_ms: Option<u64>,
    /// Whether the runtime should treat this SQLite store as single-writer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub single_writer: Option<bool>,
}

impl StorageConfig {
    /// Resolves this raw storage config into the currently implemented backend.
    pub fn resolve_backend(&self, section: &'static str) -> Result<StorageBackend, ConfigError> {
        match self.kind.trim() {
            "sqlite" => {
                let path = self
                    .path
                    .as_ref()
                    .filter(|path| !path.as_os_str().is_empty())
                    .ok_or(ConfigError::InvalidStorage {
                        section,
                        reason: "sqlite storage requires path",
                    })?;
                if self.url.is_some() {
                    return Err(ConfigError::InvalidStorage {
                        section,
                        reason: "sqlite storage must not set url",
                    });
                }
                Ok(StorageBackend::Sqlite(SqliteStorageConfig {
                    path: path.clone(),
                    journal_mode: Some(
                        self.journal_mode
                            .clone()
                            .unwrap_or_else(|| "wal".to_string()),
                    ),
                    busy_timeout_ms: self.busy_timeout_ms,
                    single_writer: self.single_writer,
                }))
            }
            "postgres" => Err(ConfigError::UnsupportedStorageBackend {
                section,
                backend: "postgres",
            }),
            "" => Err(ConfigError::InvalidStorage {
                section,
                reason: "kind must not be empty",
            }),
            _ => Err(ConfigError::InvalidStorage {
                section,
                reason: "kind must be sqlite",
            }),
        }
    }
}

/// Resolved storage backend for a subsystem.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StorageBackend {
    /// SQLite storage backend.
    Sqlite(SqliteStorageConfig),
}

/// Resolved SQLite storage configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqliteStorageConfig {
    /// SQLite database path.
    pub path: PathBuf,
    /// SQLite journal mode, commonly `wal`.
    pub journal_mode: Option<String>,
    /// SQLite busy timeout in milliseconds.
    pub busy_timeout_ms: Option<u64>,
    /// Whether the runtime should treat this SQLite store as single-writer.
    pub single_writer: Option<bool>,
}

impl SqliteStorageConfig {
    /// How long a connection waits for a lock another connection holds before
    /// failing with "database is locked": `busy_timeout_ms`, or five seconds.
    pub fn busy_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.busy_timeout_ms.unwrap_or(5_000))
    }
}

/// Error returned while loading or validating runtime configuration.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// The config path does not use the TOML extension.
    #[error("runtime config must be a TOML file: {path}")]
    UnsupportedFormat {
        /// Path that used an unsupported extension.
        path: std::path::PathBuf,
    },
    /// The config file could not be read.
    #[error("failed to read runtime config {path}: {source}")]
    Read {
        /// Path that could not be read.
        path: std::path::PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// The config file was not valid TOML for the runtime config schema.
    #[error("failed to parse runtime config TOML: {0}")]
    Parse(#[source] toml::de::Error),
    /// A required config section is missing for the selected runtime mode.
    #[error("missing required runtime config section [{section}]")]
    MissingSection {
        /// Missing section name.
        section: &'static str,
    },
    /// A subsystem storage section is present but invalid.
    #[error("invalid runtime config section [{section}]: {reason}")]
    InvalidStorage {
        /// Invalid section name.
        section: &'static str,
        /// Validation failure reason.
        reason: &'static str,
    },
    /// Two subsystems were configured to write the same SQLite file.
    #[error(
        "runtime subsystems [{first}] and [{second}] must use separate SQLite \
        files, but both use {path}"
    )]
    SharedSqlitePath {
        /// Duplicated SQLite path.
        path: PathBuf,
        /// First subsystem using the path.
        first: &'static str,
        /// Second subsystem using the path.
        second: &'static str,
    },
    /// A known storage backend is planned but not implemented yet.
    #[error("storage backend '{backend}' is not supported yet for [{section}]")]
    UnsupportedStorageBackend {
        /// Storage section containing the unsupported backend.
        section: &'static str,
        /// Unsupported backend name.
        backend: &'static str,
    },
    /// `secrets.toml` could not be read or parsed.
    #[error("invalid secrets file {path}: {reason}")]
    Secrets {
        /// Path of the secrets file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
    /// A secret this installation needs is not in `secrets.toml`.
    #[error("secrets.toml has no {name}")]
    MissingSecret {
        /// Dotted name of the missing secret.
        name: &'static str,
    },
    /// A required NATS path field is missing or empty.
    #[error("invalid runtime config section [{section}]: {field} {reason}")]
    InvalidNatsConfig {
        /// Invalid section name.
        section: &'static str,
        /// Invalid field name.
        field: &'static str,
        /// Validation failure reason.
        reason: &'static str,
    },
    /// A subsystem retention setting is out of range or set where it is not read.
    #[error("invalid runtime config section [{section}]: {field} {reason}")]
    InvalidRetention {
        /// Invalid section name.
        section: &'static str,
        /// Invalid field name.
        field: &'static str,
        /// Validation failure reason.
        reason: String,
    },
    /// A required lease field is missing or empty.
    #[error("invalid runtime config section [{section}]: {field} {reason}")]
    InvalidLeasesConfig {
        /// Invalid section name.
        section: &'static str,
        /// Invalid field name.
        field: &'static str,
        /// Validation failure reason.
        reason: &'static str,
    },
    /// Authorization trust/context runtime configuration is invalid.
    #[error("invalid runtime config section [auth.authorization]: {field} {reason}")]
    InvalidAuthorizationConfig {
        /// Invalid field name.
        field: &'static str,
        /// Validation failure reason.
        reason: &'static str,
    },
    /// The Console's own origin can't be served beside the Trellis origin.
    #[error("invalid runtime config section [console]: {reason}")]
    InvalidConsole {
        /// Why the origin is refused.
        reason: &'static str,
    },
    /// The configured HTTP public origin is not a valid absolute HTTP(S) origin.
    #[error(
        "invalid runtime config [http] public_origin '{origin}': must be an \
        absolute HTTP(S) origin"
    )]
    InvalidPublicOrigin {
        /// Offending public origin value.
        origin: String,
    },
    /// The application listener transport cannot protect its public origin.
    #[error("invalid runtime config [http] transport for public origin '{origin}': {reason}")]
    InvalidHttpTransport {
        /// Configured public origin.
        origin: String,
        /// Why the transport was rejected.
        reason: &'static str,
    },
}

fn absolute_config_path(path: &Path) -> Result<PathBuf, ConfigError> {
    std::path::absolute(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })
}

fn resolve_path(base_dir: &Path, path: &mut Option<PathBuf>) {
    let Some(value) = path else {
        return;
    };
    if value.is_relative() {
        *value = base_dir.join(&value);
    }
}

fn resolve_required_path(base_dir: &Path, path: &mut PathBuf) {
    if path.is_relative() {
        *path = base_dir.join(&*path);
    }
}

fn invalid_authorization(field: &'static str, reason: &'static str) -> ConfigError {
    ConfigError::InvalidAuthorizationConfig { field, reason }
}

fn storage_section_name(subsystem: SubsystemName) -> &'static str {
    match subsystem {
        SubsystemName::Platform => "platform.storage",
        SubsystemName::Jobs => "jobs.storage",
        SubsystemName::Health => "health.storage",
        SubsystemName::Events => "events.storage",
    }
}

fn require_string(
    section: &'static str,
    field: &'static str,
    value: Option<&str>,
) -> Result<String, ConfigError> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or(ConfigError::InvalidNatsConfig {
            section,
            field,
            reason: "must not be missing or empty",
        })
}

#[cfg(test)]
mod tests;
