//! OCI distribution, Docker credentials, and the content-addressed source-package cache.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    str::FromStr,
};

use docker_credential::{CredentialRetrievalError, DockerCredential};
use miette::{miette, IntoDiagnostic, Result, WrapErr};
use oci_client::{
    client::{Client, ClientConfig, ClientProtocol, Config, ImageLayer},
    errors::{OciDistributionError, OciErrorCode},
    manifest::{OciImageManifest, OCI_IMAGE_MEDIA_TYPE},
    secrets::RegistryAuth,
    Reference,
};
use semver::Version;
use trellis_idl::distribution::{
    archive, canonical_json, extract_archive, frozen_resolution, package_manifest, sha256,
    validate_files, validate_package_digest, FrozenResolution, PackageConfig, CONFIG_MEDIA_TYPE,
    MAX_ARCHIVE_BYTES, MAX_CONFIG_BYTES, MAX_MANIFEST_BYTES, RESOLUTION_PATH, SOURCE_MEDIA_TYPE,
};

use crate::project::{LockedDependency, LockedPackage, LockedSource, ProjectLock};
#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Validated source files and immutable distribution identity for one package release.
#[derive(Clone, Debug)]
pub(crate) struct SourcePackage {
    /// Full package identity, `<workspace>/<name>`, which names its repository.
    pub id: String,
    /// Immutable package release version.
    pub version: Version,
    /// Base64url SHA-256 digest of the compiled package semantics.
    pub package_digest: String,
    /// SHA-256 digest of the exact normalized tar layer.
    pub distribution_digest: String,
    /// Explicit manifest and IDL source files.
    pub files: BTreeMap<PathBuf, Vec<u8>>,
    /// Exact OCI image manifest digest, empty before publication.
    pub manifest_digest: String,
}

/// Build a normalized source package from its explicit manifest and IDL sources.
pub(crate) fn source_package(
    id: &str,
    version: &Version,
    package_digest: &str,
    mut files: BTreeMap<PathBuf, Vec<u8>>,
    dependencies: Vec<LockedDependency>,
    packages: Vec<LockedPackage>,
) -> Result<SourcePackage> {
    miette::ensure!(
        !files.contains_key(Path::new(RESOLUTION_PATH)),
        "package source path '{RESOLUTION_PATH}' is reserved"
    );
    files.insert(
        RESOLUTION_PATH.into(),
        canonical_json(&FrozenResolution {
            format: "trellis.package.resolution.v1".into(),
            dependencies,
            packages,
        })?,
    );
    validate_files(&files)?;
    let manifest = package_manifest(&files)?;
    miette::ensure!(
        manifest.identity() == id && manifest.package.version == *version,
        "source package identity differs from trellis.toml"
    );
    let bytes = archive(&files)?;
    validate_package_digest(package_digest)?;
    Ok(SourcePackage {
        id: id.to_owned(),
        version: version.clone(),
        package_digest: package_digest.to_owned(),
        distribution_digest: sha256(&bytes),
        files,
        manifest_digest: String::new(),
    })
}

impl SourcePackage {
    pub(crate) fn lock(&self, source: LockedSource) -> Result<ProjectLock> {
        let resolution = frozen_resolution(&self.files)?;
        miette::ensure!(
            resolution
                .packages
                .iter()
                .all(|package| matches!(&package.source, LockedSource::Registry { .. })),
            "published frozen resolution contains a path dependency"
        );
        let mut packages = resolution.packages;
        miette::ensure!(
            packages.iter().all(|package| package.id != self.id),
            "frozen resolution repeats its root package"
        );
        packages.push(LockedPackage {
            id: self.id.clone(),
            version: self.version.clone(),
            digest: self.package_digest.clone(),
            distribution_digest: self.distribution_digest.clone(),
            dependencies: resolution.dependencies,
            source,
        });
        packages.sort_by(|left, right| left.id.cmp(&right.id));
        let lock = ProjectLock {
            format: crate::project::LOCK_FORMAT,
            root: self.id.clone(),
            packages,
        };
        lock.validate()?;
        Ok(lock)
    }
}

/// Derive the one OCI repository a package identity owns: its workspace
/// followed by its name.
pub(crate) fn repository(id: &str) -> Result<String> {
    let repository = trellis_idl::project::package_repository(id)?;
    Reference::from_str(&repository)
        .map_err(|error| miette!("invalid OCI repository for package '{id}': {error}"))?;
    Ok(repository)
}

/// List every valid SemVer release tag in one package repository.
pub(crate) async fn versions(name: &str) -> Result<Vec<Version>> {
    let reference =
        Reference::from_str(&repository(name)?).map_err(|error| miette!(error.to_string()))?;
    let auth = registry_auth(reference.resolve_registry())?;
    let client = client(reference.resolve_registry())?;
    let mut tags = Vec::new();
    let mut cursors = BTreeSet::new();
    let mut last = None;
    loop {
        let response = match client
            .list_tags(&reference, &auth, Some(100), last.as_deref())
            .await
        {
            Ok(response) => response,
            Err(error) if tags.is_empty() && missing_repository(&error) => return Ok(Vec::new()),
            Err(error) => return Err(miette!("failed to list releases for '{name}': {error}")),
        };
        let Some(next) = response.tags.last().cloned() else {
            break;
        };
        if !cursors.insert(next.clone()) {
            return Err(miette!(
                "registry returned a non-advancing tag page for '{name}'"
            ));
        }
        tags.extend(response.tags);
        last = Some(next);
    }
    let mut versions = tags
        .into_iter()
        .filter_map(|tag| Version::parse(&tag).ok())
        .collect::<Vec<_>>();
    versions.sort();
    versions.dedup();
    Ok(versions)
}

/// Pull and validate a tagged source-package release.
pub(crate) async fn pull_tag(name: &str, version: &Version) -> Result<SourcePackage> {
    let reference = Reference::from_str(&format!("{}:{version}", repository(name)?))
        .map_err(|error| miette!(error.to_string()))?;
    let pulled = pull_reference(&reference).await?;
    validate_package(&pulled, name, &version.to_string(), None)?;
    write_cache(&pulled)?;
    Ok(pulled)
}

/// Read a locked package from cache or pull its exact OCI manifest digest.
pub(crate) async fn pull_locked(
    name: &str,
    version: &str,
    package_digest: &str,
    distribution_digest: &str,
    manifest_digest: &str,
) -> Result<SourcePackage> {
    if let Ok(pulled) = read_locked(
        name,
        version,
        package_digest,
        distribution_digest,
        manifest_digest,
    ) {
        return Ok(pulled);
    }
    let _ = fs::remove_dir_all(cache_entry(manifest_digest)?);
    let reference = Reference::from_str(&format!("{}@{manifest_digest}", repository(name)?))
        .map_err(|error| miette!(error.to_string()))?;
    let pulled = pull_reference(&reference)
        .await
        .wrap_err_with(|| format!("locked source package {manifest_digest} is unavailable"))?;
    miette::ensure!(
        pulled.manifest_digest == manifest_digest,
        "OCI manifest digest differs from lock"
    );
    validate_package(&pulled, name, version, Some(package_digest))?;
    miette::ensure!(
        pulled.distribution_digest == distribution_digest,
        "Trellis package distribution digest differs from lock"
    );
    write_cache(&pulled)?;
    Ok(pulled)
}

/// The built-in `trellis` package this CLI was built with, byte for byte the
/// release the Trellis project publishes for this version, cached like a pulled
/// one. Its authority is the Trellis build, not a registry, so the CLI uses it
/// instead of downloading the same release.
pub(crate) fn builtin_package() -> Result<SourcePackage> {
    let files: BTreeMap<PathBuf, String> = serde_json::from_str(include_str!(concat!(
        env!("OUT_DIR"),
        "/builtin-package.json"
    )))
    .into_diagnostic()?;
    let files = files
        .into_iter()
        .map(|(path, text)| (path, text.into_bytes()))
        .collect::<BTreeMap<_, _>>();
    let manifest: trellis_idl::project::PackageManifest =
        toml::from_slice(&files[Path::new("trellis.toml")]).into_diagnostic()?;
    let sources = manifest
        .sources
        .iter()
        .map(|(alias, path)| {
            Ok(trellis_idl::SourceUnit {
                alias: alias.clone(),
                path: PathBuf::from(path),
                source: String::from_utf8(files[Path::new(path)].clone()).into_diagnostic()?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let graph = trellis_idl::compile_project(&manifest, sources, BTreeMap::new())?;
    let mut package = source_package(
        &manifest.identity(),
        &manifest.package.version,
        graph.root_digest(),
        files,
        Vec::new(),
        Vec::new(),
    )?;
    package.manifest_digest = image(&package)?.3;
    write_cache(&package)?;
    Ok(package)
}

/// Read and verify an exact locked package without credentials or network access.
pub(crate) fn read_locked(
    name: &str,
    version: &str,
    package_digest: &str,
    distribution_digest: &str,
    manifest_digest: &str,
) -> Result<SourcePackage> {
    let pulled = read_cache(manifest_digest)?;
    validate_package(&pulled, name, version, Some(package_digest))?;
    miette::ensure!(
        pulled.distribution_digest == distribution_digest,
        "Trellis package distribution digest differs from lock"
    );
    Ok(pulled)
}

/// Publish one deterministic source package.
pub(crate) async fn publish(package: &SourcePackage) -> Result<String> {
    let reference =
        Reference::from_str(&format!("{}:{}", repository(&package.id)?, package.version))
            .map_err(|error| miette!(error.to_string()))?;
    let auth = registry_auth(reference.resolve_registry())?;
    let (layer, config_blob, manifest, expected_digest) = image(package)?;
    client(reference.resolve_registry())?
        .push(&reference, &[layer], config_blob, &auth, Some(manifest))
        .await
        .map_err(|error| miette!("failed to publish {}: {error}", package.id))?;
    let pulled = pull_reference(&reference).await?;
    miette::ensure!(
        pulled.manifest_digest == expected_digest,
        "registry stored a different OCI manifest digest"
    );
    validate_package(
        &pulled,
        &package.id,
        &package.version.to_string(),
        Some(&package.package_digest),
    )?;
    write_cache(&pulled)?;
    Ok(pulled.manifest_digest)
}

fn image(package: &SourcePackage) -> Result<(ImageLayer, Config, OciImageManifest, String)> {
    let bytes = archive(&package.files)?;
    miette::ensure!(
        sha256(&bytes) == package.distribution_digest,
        "source package distribution digest does not match its files"
    );
    let config_bytes = config_bytes(package)?;
    let layer = ImageLayer::new(bytes, SOURCE_MEDIA_TYPE.to_owned(), None);
    let config = Config::new(config_bytes, CONFIG_MEDIA_TYPE.to_owned(), None);
    let mut manifest = OciImageManifest::build(std::slice::from_ref(&layer), &config, None);
    manifest.media_type = Some(OCI_IMAGE_MEDIA_TYPE.to_owned());
    manifest.artifact_type = Some(SOURCE_MEDIA_TYPE.to_owned());
    let bytes = canonical_json(&manifest)?;
    Ok((layer, config, manifest, sha256(&bytes)))
}

async fn pull_reference(reference: &Reference) -> Result<SourcePackage> {
    let client = client(reference.resolve_registry())?;
    let auth = registry_auth(reference.resolve_registry())?;
    let (manifest_bytes, manifest_digest) = client
        .pull_manifest_raw(reference, &auth, &[OCI_IMAGE_MEDIA_TYPE])
        .await
        .map_err(|error| miette!("failed to pull {reference}: {error}"))?;
    miette::ensure!(
        manifest_bytes.len() <= MAX_MANIFEST_BYTES,
        "Trellis package manifest is too large"
    );
    miette::ensure!(
        sha256(&manifest_bytes) == manifest_digest,
        "registry returned a manifest with the wrong digest"
    );
    let manifest: OciImageManifest = serde_json::from_slice(&manifest_bytes)
        .into_diagnostic()
        .wrap_err("invalid OCI image manifest")?;
    validate_manifest(&manifest)?;
    let mut config_bytes = Vec::new();
    client
        .pull_blob(reference, &manifest.config, &mut config_bytes)
        .await
        .map_err(|error| miette!("failed to pull Trellis package config: {error}"))?;
    miette::ensure!(
        i64::try_from(config_bytes.len()).ok() == Some(manifest.config.size),
        "Trellis package config size mismatch"
    );
    miette::ensure!(
        sha256(&config_bytes) == manifest.config.digest,
        "Trellis package config digest mismatch"
    );
    let config = PackageConfig::parse(&config_bytes)?;
    let mut bytes = Vec::new();
    client
        .pull_blob(reference, &manifest.layers[0], &mut bytes)
        .await
        .map_err(|error| miette!("failed to pull Trellis source package: {error}"))?;
    miette::ensure!(
        i64::try_from(bytes.len()).ok() == Some(manifest.layers[0].size),
        "Trellis source-package layer size mismatch"
    );
    miette::ensure!(
        sha256(&bytes) == manifest.layers[0].digest,
        "Trellis source-package layer digest mismatch"
    );
    let files = extract_archive(&bytes)?;
    Ok(SourcePackage {
        id: config.id,
        version: Version::parse(&config.version).into_diagnostic()?,
        package_digest: config.package_digest,
        distribution_digest: sha256(&bytes),
        files,
        manifest_digest,
    })
}

fn validate_manifest(manifest: &OciImageManifest) -> Result<()> {
    miette::ensure!(
        manifest.schema_version == 2
            && manifest.media_type.as_deref() == Some(OCI_IMAGE_MEDIA_TYPE)
            && manifest.artifact_type.as_deref() == Some(SOURCE_MEDIA_TYPE)
            && manifest.config.media_type == CONFIG_MEDIA_TYPE
            && manifest.config.size >= 0
            && manifest.config.size <= MAX_CONFIG_BYTES
            && manifest.layers.len() == 1
            && manifest.layers[0].media_type == SOURCE_MEDIA_TYPE
            && manifest.layers[0].size >= 0
            && manifest.layers[0].size
                <= i64::try_from(MAX_ARCHIVE_BYTES)
                    .expect("package bounds fit OCI descriptor size"),
        "OCI image is not a Trellis source package v1 manifest"
    );
    Ok(())
}

fn validate_package(
    package: &SourcePackage,
    name: &str,
    version: &str,
    digest: Option<&str>,
) -> Result<()> {
    // The repository is derived from the identity asked for, so a release
    // whose config or trellis.toml declares another workspace or name was
    // published under a location it does not own.
    miette::ensure!(
        package.id == name,
        "{} holds package '{}', not '{name}'",
        repository(name).unwrap_or_else(|_| name.to_owned()),
        package.id
    );
    miette::ensure!(
        package.version.to_string() == version,
        "remote package version differs from request"
    );
    validate_files(&package.files)?;
    let manifest = package_manifest(&package.files)?;
    miette::ensure!(
        manifest.identity() == package.id && manifest.package.version == package.version,
        "source package identity differs from trellis.toml"
    );
    validate_package_digest(&package.package_digest)?;
    let actual = sha256(&archive(&package.files)?);
    miette::ensure!(
        actual == package.distribution_digest,
        "Trellis source package distribution digest mismatch"
    );
    miette::ensure!(
        digest.is_none_or(|expected| expected == package.package_digest),
        "Trellis source package digest differs from lock"
    );
    Ok(())
}

fn config_bytes(package: &SourcePackage) -> Result<Vec<u8>> {
    canonical_json(&PackageConfig::new(
        &package.id,
        &package.version,
        &package.package_digest,
    ))
}

fn registry_auth(host: &str) -> Result<RegistryAuth> {
    let config = std::env::var_os("DOCKER_CONFIG")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".docker")))
        .map(|directory| directory.join("config.json"));
    if config.as_ref().is_none_or(|path| !path.exists()) {
        return Ok(RegistryAuth::Anonymous);
    }
    credential_auth(docker_credential::get_credential(host), host)
}

fn credential_auth(
    credential: std::result::Result<DockerCredential, CredentialRetrievalError>,
    host: &str,
) -> Result<RegistryAuth> {
    match credential {
        Ok(DockerCredential::UsernamePassword(username, password)) => {
            Ok(RegistryAuth::Basic(username, password))
        }
        Ok(DockerCredential::IdentityToken(token)) => Ok(RegistryAuth::Bearer(token)),
        Err(
            CredentialRetrievalError::ConfigNotFound
            | CredentialRetrievalError::NoCredentialConfigured,
        ) => Ok(RegistryAuth::Anonymous),
        Err(CredentialRetrievalError::HelperFailure { .. }) => Err(miette!(
            "configured Docker credential helper failed for {host}"
        )),
        Err(CredentialRetrievalError::HelperCommunicationError) => Err(miette!(
            "failed to start the configured Docker credential helper for {host}"
        )),
        Err(_) => Err(miette!(
            "Docker credential configuration for {host} is malformed"
        )),
    }
}

fn client(host: &str) -> Result<Client> {
    // Reqwest needs a process provider for its own TLS setup.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let loopback = host.starts_with("localhost:") || host.starts_with("127.0.0.1:");
    Client::try_from(ClientConfig {
        protocol: if loopback {
            ClientProtocol::HttpsExcept(vec![host.to_owned()])
        } else {
            ClientProtocol::Https
        },
        ..ClientConfig::default()
    })
    .map_err(|error| miette!("failed to configure OCI client: {error}"))
}

fn missing_repository(error: &OciDistributionError) -> bool {
    match error {
        OciDistributionError::RegistryError { envelope, .. } => envelope
            .errors
            .iter()
            .all(|error| error.code == OciErrorCode::NameUnknown),
        OciDistributionError::ServerError { code: 404, .. } => true,
        _ => false,
    }
}

fn cache_root() -> Result<PathBuf> {
    Ok(std::env::var_os("TRELLIS_CACHE")
        .map(PathBuf::from)
        .or_else(|| {
            // An empty or relative XDG_CACHE_HOME or HOME counts as unset, as
            // the XDG spec says, so the cache never follows the working
            // directory.
            let folder = |variable| {
                std::env::var_os(variable)
                    .map(PathBuf::from)
                    .filter(|path| path.is_absolute())
            };
            folder("XDG_CACHE_HOME")
                .map(|path| path.join("trellis"))
                .or_else(|| folder("HOME").map(|path| path.join(".cache/trellis")))
        })
        .ok_or_else(|| {
            miette!(
                "no folder for the package cache: set TRELLIS_CACHE, or XDG_CACHE_HOME or HOME \
                 to an absolute path"
            )
        })?
        .join("oci/source-v1"))
}

fn cache_entry(digest: &str) -> Result<PathBuf> {
    let hex = digest
        .strip_prefix("sha256:")
        .filter(|value| value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .ok_or_else(|| miette!("invalid OCI manifest digest '{digest}'"))?;
    Ok(cache_root()?.join("sha256").join(hex))
}

fn read_cache(digest: &str) -> Result<SourcePackage> {
    let entry = cache_entry(digest)?;
    let manifest_bytes = fs::read(entry.join("manifest.json")).into_diagnostic()?;
    miette::ensure!(
        sha256(&manifest_bytes) == digest,
        "cached OCI manifest digest mismatch"
    );
    let manifest: OciImageManifest = serde_json::from_slice(&manifest_bytes).into_diagnostic()?;
    validate_manifest(&manifest)?;
    let config_bytes = fs::read(entry.join("config.json")).into_diagnostic()?;
    miette::ensure!(
        i64::try_from(config_bytes.len()).ok() == Some(manifest.config.size),
        "cached package config size mismatch"
    );
    miette::ensure!(
        sha256(&config_bytes) == manifest.config.digest,
        "cached package config digest mismatch"
    );
    let config = PackageConfig::parse(&config_bytes)?;
    let bytes = fs::read(entry.join("source.tar")).into_diagnostic()?;
    miette::ensure!(
        i64::try_from(bytes.len()).ok() == Some(manifest.layers[0].size),
        "cached source-package layer size mismatch"
    );
    miette::ensure!(
        sha256(&bytes) == manifest.layers[0].digest,
        "cached source-package layer digest mismatch"
    );
    Ok(SourcePackage {
        id: config.id,
        version: Version::parse(&config.version).into_diagnostic()?,
        package_digest: config.package_digest,
        distribution_digest: sha256(&bytes),
        files: extract_archive(&bytes)?,
        manifest_digest: digest.to_owned(),
    })
}

fn write_cache(package: &SourcePackage) -> Result<()> {
    let destination = cache_entry(&package.manifest_digest)?;
    if destination.is_dir() {
        if read_cache(&package.manifest_digest).is_ok() {
            return Ok(());
        }
        fs::remove_dir_all(&destination).into_diagnostic()?;
    }
    let bytes = archive(&package.files)?;
    let config_bytes = config_bytes(package)?;
    let (_, _, manifest, digest) = image(package)?;
    miette::ensure!(
        digest == package.manifest_digest,
        "package manifest digest mismatch"
    );
    let manifest_bytes = canonical_json(&manifest)?;
    let parent = destination
        .parent()
        .ok_or_else(|| miette!("invalid cache path"))?;
    fs::create_dir_all(parent).into_diagnostic()?;
    let staging = tempfile::Builder::new()
        .prefix(".pull-")
        .tempdir_in(parent)
        .into_diagnostic()?;
    for (name, contents) in [
        ("source.tar", bytes.as_slice()),
        ("config.json", config_bytes.as_slice()),
        ("manifest.json", manifest_bytes.as_slice()),
    ] {
        let path = staging.path().join(name);
        fs::write(&path, contents).into_diagnostic()?;
        fs::File::open(path)
            .into_diagnostic()?
            .sync_all()
            .into_diagnostic()?;
    }
    if let Err(error) = fs::rename(staging.path(), &destination) {
        if !destination.is_dir() {
            return Err(error).into_diagnostic();
        }
    }
    read_cache(&package.manifest_digest)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

    #[test]
    fn empty_registry_tag_page_accepts_null() {
        // GHCR's valid final pagination response must terminate enumeration,
        // not fail before a first publication or dependency resolution.
        let page: oci_client::client::TagResponse =
            serde_json::from_str(r#"{"name":"oats-center/trellis","tags":null}"#).unwrap();
        assert!(page.tags.is_empty());
    }

    fn files() -> BTreeMap<PathBuf, Vec<u8>> {
        BTreeMap::from([
            (PathBuf::from("main.trellis"), b"api test@v1 {}\n".to_vec()),
            (
                PathBuf::from("trellis.toml"),
                b"[package]\nname='acme-orders'\nworkspace='ghcr.io/acme'\nversion='1.2.3'\n[sources]\nmain='main.trellis'\n"
                    .to_vec(),
            ),
        ])
    }

    #[test]
    fn package_config_has_required_v1_identity() {
        let package = source_package(
            "ghcr.io/acme/acme-orders",
            &Version::parse("1.2.3").unwrap(),
            &URL_SAFE_NO_PAD.encode([0_u8; 32]),
            files(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&config_bytes(&package).unwrap()).unwrap();
        assert_eq!(value["format"], "trellis.package.source.v1");
        assert_eq!(value["id"], "ghcr.io/acme/acme-orders");
        assert_eq!(value["version"], "1.2.3");
        assert_eq!(value["packageDigest"], package.package_digest);
        let (_, _, manifest, manifest_digest) = image(&package).unwrap();
        assert_eq!(manifest.layers[0].digest, package.distribution_digest);
        assert_ne!(package.package_digest, package.distribution_digest);
        assert_ne!(manifest_digest, package.distribution_digest);
        let mut invalid_manifest = manifest;
        invalid_manifest.layers[0].size = -1;
        assert!(validate_manifest(&invalid_manifest).is_err());
        let lock = package
            .lock(LockedSource::Path { path: ".".into() })
            .unwrap();
        assert_eq!(lock.format, crate::project::LOCK_FORMAT);
        assert_eq!(lock.root, "ghcr.io/acme/acme-orders");
        assert_eq!(lock.packages.len(), 1);
    }

    #[tokio::test]
    async fn exact_cache_revalidates_all_content() {
        let _guard = TEST_ENV_LOCK.lock().await;
        let cache = tempfile::tempdir().unwrap();
        unsafe { std::env::set_var("TRELLIS_CACHE", cache.path()) };
        let mut package = source_package(
            "ghcr.io/acme/acme-orders",
            &Version::parse("1.2.3").unwrap(),
            &URL_SAFE_NO_PAD.encode([0_u8; 32]),
            files(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        package.manifest_digest = image(&package).unwrap().3;
        write_cache(&package).unwrap();
        assert_eq!(
            cache_entry(&package.manifest_digest).unwrap(),
            cache
                .path()
                .join("oci/source-v1/sha256")
                .join(package.manifest_digest.strip_prefix("sha256:").unwrap())
        );
        assert_eq!(
            read_locked(
                &package.id,
                &package.version.to_string(),
                &package.package_digest,
                &package.distribution_digest,
                &package.manifest_digest,
            )
            .unwrap()
            .files,
            package.files
        );
        fs::write(
            cache_entry(&package.manifest_digest)
                .unwrap()
                .join("source.tar"),
            b"corrupt",
        )
        .unwrap();
        assert!(read_locked(
            &package.id,
            &package.version.to_string(),
            &package.package_digest,
            &package.distribution_digest,
            &package.manifest_digest,
        )
        .is_err());
        unsafe { std::env::remove_var("TRELLIS_CACHE") };
    }

    /// Fetched packages are cached under TRELLIS_CACHE, else
    /// XDG_CACHE_HOME/trellis, else HOME/.cache/trellis; with none of them
    /// set, caching fails and names the variables instead of writing to the
    /// shared temp directory. An empty or relative XDG_CACHE_HOME or HOME
    /// counts as unset, so the cache never lands in the working directory.
    #[test]
    fn package_cache_follows_the_cache_variables_or_fails() {
        // Each case runs in a libtest process of its own, since the folder
        // comes from the process environment.
        if let Some(expected) = std::env::var_os("TRELLIS_OCI_CACHE_TEST_EXPECT") {
            let mut package = source_package(
                "ghcr.io/acme/acme-orders",
                &Version::parse("1.2.3").unwrap(),
                &URL_SAFE_NO_PAD.encode([0_u8; 32]),
                files(),
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            package.manifest_digest = image(&package).unwrap().3;
            let written = write_cache(&package);
            if expected.is_empty() {
                let error = format!("{:?}", written.expect_err("no cache folder"));
                for variable in ["TRELLIS_CACHE", "XDG_CACHE_HOME", "HOME"] {
                    assert!(error.contains(variable), "{error}");
                }
            } else {
                written.unwrap();
                let entry = PathBuf::from(expected)
                    .join("oci/source-v1/sha256")
                    .join(package.manifest_digest.strip_prefix("sha256:").unwrap());
                assert!(entry.join("source.tar").is_file(), "{}", entry.display());
            }
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let [trellis, xdg, home] =
            ["trellis", "xdg", "home"].map(|name| directory.path().join(name));
        let (empty, relative) = (PathBuf::new(), PathBuf::from("relative"));
        for (variables, expected) in [
            (
                vec![
                    ("TRELLIS_CACHE", &trellis),
                    ("XDG_CACHE_HOME", &xdg),
                    ("HOME", &home),
                ],
                trellis.clone(),
            ),
            (
                vec![("XDG_CACHE_HOME", &xdg), ("HOME", &home)],
                xdg.join("trellis"),
            ),
            (vec![("HOME", &home)], home.join(".cache/trellis")),
            (
                vec![("XDG_CACHE_HOME", &empty), ("HOME", &home)],
                home.join(".cache/trellis"),
            ),
            (
                vec![("XDG_CACHE_HOME", &relative), ("HOME", &home)],
                home.join(".cache/trellis"),
            ),
            (vec![], PathBuf::new()),
            (
                vec![("XDG_CACHE_HOME", &empty), ("HOME", &empty)],
                PathBuf::new(),
            ),
            (
                vec![("XDG_CACHE_HOME", &relative), ("HOME", &relative)],
                PathBuf::new(),
            ),
        ] {
            // Each case starts from empty folders, so it sees only its own entry.
            for folder in [&trellis, &xdg, &home, &directory.path().join("relative")] {
                let _ = std::fs::remove_dir_all(folder);
            }
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "oci::tests::package_cache_follows_the_cache_variables_or_fails",
                    "--nocapture",
                ])
                .env_remove("TRELLIS_CACHE")
                .env_remove("XDG_CACHE_HOME")
                .env_remove("HOME")
                .envs(variables)
                .env("TRELLIS_OCI_CACHE_TEST_EXPECT", &expected)
                .current_dir(directory.path())
                .status()
                .unwrap();
            assert!(status.success(), "case expecting {}", expected.display());
        }
    }

    #[test]
    fn maps_docker_credentials_without_exposing_secrets() {
        assert_eq!(
            credential_auth(
                Ok(DockerCredential::UsernamePassword(
                    "user".into(),
                    "secret".into()
                )),
                "registry.example"
            )
            .unwrap(),
            RegistryAuth::Basic("user".into(), "secret".into())
        );
        assert_eq!(
            credential_auth(
                Ok(DockerCredential::IdentityToken("token".into())),
                "registry.example"
            )
            .unwrap(),
            RegistryAuth::Bearer("token".into())
        );
        let error = credential_auth(
            Err(CredentialRetrievalError::HelperFailure {
                helper: "test".into(),
                stdout: "secret-token".into(),
                stderr: "secret-password".into(),
            }),
            "registry.example",
        )
        .unwrap_err()
        .to_string();
        assert!(!error.contains("secret"));
    }
}
