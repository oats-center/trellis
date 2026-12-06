//! Selected native credential identity and initial installation pin. Secrets and
//! authenticated successor pins belong to the SDK's existing OAuth custody.
use miette::IntoDiagnostic;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use trellis_rs::{
    auth::{NativeCredentialScope, NativeOAuthClient},
    client::RuntimeAuthorizationTrust,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    pub scope: NativeCredentialScope,
    pub nats_servers: Vec<String>,
    pub issuer_key: trellis_protocol::AuthorityIssuerKey,
    pub rotation_sequence: u64,
    /// Explicitly trusted installation CA files selected at login.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub root_certificates: Vec<PathBuf>,
    /// The installation's NATS sentinel user JWT, published in its metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nats_sentinel: Option<String>,
    /// Default workspace tenant selected via `trellis tenants use <id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_tenant: Option<String>,
}

/// The saved login `--profile` names, for this run.
static PROFILE: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
/// Explicit `--tenant` / `TRELLIS_TENANT` override for this run.
static TENANT: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();

/// Record the explicit `--tenant` / `TRELLIS_TENANT` override for this run.
pub(super) fn init_tenant(tenant: Option<String>) -> miette::Result<()> {
    let cleaned = tenant
        .or_else(|| std::env::var("TRELLIS_TENANT").ok())
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let _ = TENANT.set(cleaned);
    Ok(())
}

/// Returns the active target tenant ID (CLI `--tenant` / `TRELLIS_TENANT`, or
/// the profile's saved `default_tenant`), or `None` for `"default"`.
pub(super) fn active_tenant() -> Option<String> {
    if let Some(explicit) = TENANT.get().and_then(|v| v.as_deref()) {
        return (explicit != "default").then(|| explicit.to_owned());
    }
    Selection::load()
        .ok()
        .and_then(|sel| sel.default_tenant)
        .filter(|tid| !tid.is_empty() && tid != "default")
}

/// Returns the active target tenant as an `AuthTenantId`, if non-default.
pub(super) fn active_tenant_id() -> Option<trellis_runtime_apis::__types::trellis::AuthTenantId> {
    active_tenant().map(trellis_runtime_apis::__types::trellis::AuthTenantId)
}

/// Returns an `extra` JSON map containing `"tenantId"` when a non-default tenant is active.
pub(super) fn active_tenant_extra() -> serde_json::Map<String, serde_json::Value> {
    let mut map = serde_json::Map::new();
    if let Some(tid) = active_tenant() {
        map.insert("tenantId".into(), serde_json::Value::String(tid));
    }
    map
}

/// Updates `default_tenant` in the active profile's saved selection file.
pub(super) fn set_default_tenant(tenant_id: Option<String>) -> miette::Result<()> {
    let mut selection = Selection::load()?;
    selection.default_tenant = tenant_id;
    selection.save()
}

/// Use the saved login `profile` names for this run, or the default one.
pub(super) fn init_profile(profile: Option<String>) -> miette::Result<()> {
    if let Some(name) = &profile {
        miette::ensure!(
            !name.is_empty()
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
            "a profile name has 1 to 64 letters, digits, `-` and `_`: {name:?}"
        );
    }
    let _ = PROFILE.set(profile);
    Ok(())
}

/// The file the selected login is saved in: one per profile.
fn selection_file() -> miette::Result<PathBuf> {
    Ok(
        directory()?.join(match PROFILE.get().and_then(Option::as_deref) {
            Some(profile) => format!("selected.{profile}.json"),
            None => "selected.json".to_owned(),
        }),
    )
}

pub(super) fn directory() -> miette::Result<PathBuf> {
    // An empty or relative XDG_CONFIG_HOME or HOME counts as unset, as the
    // XDG spec says.
    let folder = |variable| {
        std::env::var_os(variable)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    let base = folder("XDG_CONFIG_HOME")
        .or_else(|| folder("HOME").map(|home| home.join(".config")))
        .ok_or_else(|| {
            miette::miette!(
                "native OAuth custody needs XDG_CONFIG_HOME or HOME set to an absolute path"
            )
        })?;
    Ok(base.join("trellis/oauth"))
}

impl Selection {
    pub async fn open(&self) -> miette::Result<NativeOAuthClient> {
        NativeOAuthClient::open(
            directory()?,
            self.scope.clone(),
            RuntimeAuthorizationTrust {
                instance_id: self.scope.instance_id.clone(),
                account: self.scope.account.clone(),
                issuer: self.issuer_key.clone(),
                rotation_sequence: self.rotation_sequence,
                root_certificates: self.root_certificates.clone(),
                nats_server_name: None,
                nats_sentinel: self.nats_sentinel.clone(),
            },
        )
        .await
        .into_diagnostic()
    }

    pub fn save(&self) -> miette::Result<()> {
        use std::io::Write as _;
        // NativeOAuthClient::open has already established owner-only custody.
        let directory = directory()?;
        let mut staged = tempfile::NamedTempFile::new_in(&directory).into_diagnostic()?;
        staged
            .write_all(&serde_json::to_vec(self).into_diagnostic()?)
            .into_diagnostic()?;
        staged.as_file().sync_all().into_diagnostic()?;
        staged
            .persist(selection_file()?)
            .map_err(|error| error.error)
            .into_diagnostic()?;
        std::fs::File::open(directory)
            .into_diagnostic()?
            .sync_all()
            .into_diagnostic()?;
        Ok(())
    }

    pub fn load() -> miette::Result<Self> {
        let path = selection_file()?;
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(match PROFILE.get().and_then(Option::as_deref) {
                    Some(profile) => miette::miette!(
                        help = format!(
                            "Run `trellis --profile {profile} login <url>` with its Trellis address."
                        ),
                        "profile {profile} is not logged in"
                    ),
                    None => miette::miette!(
                        help = "Run `trellis login <url>` with your Trellis address.",
                        "not logged in"
                    ),
                })
            }
            Err(error) => return Err(error).into_diagnostic(),
        };
        if !metadata.is_file() {
            return Err(miette::miette!(
                "the saved login {} must be a regular file",
                path.display()
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if metadata.mode() & 0o077 != 0 || metadata.nlink() != 1 {
                return Err(miette::miette!(
                    help = format!("Run `chmod 600 {}` or log in again.", path.display()),
                    "the saved login {} must be readable only by you",
                    path.display()
                ));
            }
        }
        serde_json::from_slice(&std::fs::read(path).into_diagnostic()?).into_diagnostic()
    }

    pub fn clear() -> miette::Result<bool> {
        let directory = directory()?;
        match std::fs::remove_file(selection_file()?) {
            Ok(()) => {
                std::fs::File::open(directory)
                    .into_diagnostic()?
                    .sync_all()
                    .into_diagnostic()?;
                Ok(true)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error).into_diagnostic(),
        }
    }
}
