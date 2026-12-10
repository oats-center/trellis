//! Release packaging checks: publication archive comparison and the
//! artifact-only testkit verification bundle.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::Path;

use miette::{miette, IntoDiagnostic, Result};
use sha2::{Digest, Sha256};

/// The public crates, in publication order; a testkit verification bundle
/// carries each.
pub(super) const PUBLIC_CRATES: [&str; 4] = [
    "trellis-protocol",
    "trellis-models",
    "trellis-rs",
    "trellis-testkit",
];

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Each regular file of a `.crate` archive with its mode and SHA-256.
fn crate_contents(path: &Path) -> Result<BTreeMap<String, (u32, String)>> {
    let file = fs::File::open(path).into_diagnostic()?;
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
    let mut files = BTreeMap::new();
    for entry in archive.entries().into_diagnostic()? {
        let mut entry = entry.into_diagnostic()?;
        let kind = entry.header().entry_type();
        if kind.is_dir() {
            continue;
        }
        let name = entry
            .path()
            .into_diagnostic()?
            .to_string_lossy()
            .into_owned();
        if !kind.is_file() {
            return Err(miette!("unsupported archive entry: {name}"));
        }
        let mode = entry.header().mode().into_diagnostic()?;
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes).into_diagnostic()?;
        if name.is_empty()
            || files
                .insert(name.clone(), (mode, sha256_hex(&bytes)))
                .is_some()
        {
            return Err(miette!("invalid or duplicate archive entry: {name}"));
        }
    }
    Ok(files)
}

/// Require Cargo's publication archive to carry exactly the file contents and
/// modes of the archive Check accepted; archive metadata such as timestamps
/// may differ.
pub(super) fn compare_crate(accepted: &Path, publication: &Path) -> Result<()> {
    let accepted_files = crate_contents(accepted)?;
    let publication_files = crate_contents(publication)?;
    let differences = accepted_files
        .keys()
        .chain(publication_files.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|name| accepted_files.get(*name) != publication_files.get(*name))
        .cloned()
        .collect::<Vec<_>>();
    if !differences.is_empty() {
        return Err(miette!(
            "publication differs from accepted Check: {}",
            differences.join(", ")
        ));
    }
    println!(
        "Publication contents match accepted Check: {}",
        accepted.display()
    );
    Ok(())
}

/// The files whose contents differ between a published `.crate` and a local
/// package of the same version. Cargo's VCS record and the packaged lockfile
/// differ between any two commits and never reach a dependent, so they don't
/// count.
pub(super) fn published_differences(published: &Path, packaged: &Path) -> Result<Vec<String>> {
    let published = crate_contents(published)?;
    let packaged = crate_contents(packaged)?;
    let counts = |name: &&String| {
        !matches!(
            name.rsplit_once('/').map(|(_, file)| file),
            Some(".cargo_vcs_info.json" | "Cargo.lock")
        )
    };
    Ok(published
        .keys()
        .chain(packaged.keys())
        .filter(counts)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|name| published.get(*name) != packaged.get(*name))
        .map(|name| {
            name.split_once('/')
                .map_or(name.as_str(), |(_, file)| file)
                .to_owned()
        })
        .collect())
}

/// The `[package]` name and version recorded in a `.crate` archive.
fn crate_identity(path: &Path) -> Result<(String, String)> {
    let stem = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_suffix(".crate"))
        .ok_or_else(|| miette!("not a .crate archive: {}", path.display()))?;
    let manifest_path = format!("{stem}/Cargo.toml");
    let file = fs::File::open(path).into_diagnostic()?;
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
    for entry in archive.entries().into_diagnostic()? {
        let mut entry = entry.into_diagnostic()?;
        if entry.path().into_diagnostic()?.to_string_lossy() != manifest_path {
            continue;
        }
        let mut source = String::new();
        entry.read_to_string(&mut source).into_diagnostic()?;
        let manifest = source.parse::<toml_edit::DocumentMut>().into_diagnostic()?;
        let field = |key: &str| {
            manifest["package"][key]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| miette!("{} has no package {key}", path.display()))
        };
        return Ok((field("name")?, field("version")?));
    }
    Err(miette!("{} has no {manifest_path}", path.display()))
}

/// Every regular file under `root`, relative to it, in sorted order.
fn bundle_files(root: &Path, directory: &Path, files: &mut Vec<String>) -> Result<()> {
    for entry in fs::read_dir(directory).into_diagnostic()? {
        let entry = entry.into_diagnostic()?;
        let path = entry.path();
        if entry.file_type().into_diagnostic()?.is_dir() {
            bundle_files(root, &path, files)?;
        } else {
            let relative = path
                .strip_prefix(root)
                .into_diagnostic()?
                .to_string_lossy()
                .into_owned();
            files.push(relative);
        }
    }
    Ok(())
}

/// Write the bundle's `artifact-manifest.json` (file hashes, crate versions
/// and executables) and pack the whole directory, preserving modes.
pub(super) fn stage_testkit_bundle(
    bundle: &Path,
    output: &Path,
    source_sha: &str,
    target: &str,
    version: &str,
) -> Result<()> {
    for directory in ["packages", "nats", "postgres", "native", "consumer"] {
        if !bundle.join(directory).is_dir() {
            return Err(miette!(
                "missing staging directory: {}",
                bundle.join(directory).display()
            ));
        }
    }
    if !bundle.join("verify-rust-test-package.sh").is_file() {
        return Err(miette!(
            "missing {}/verify-rust-test-package.sh",
            bundle.display()
        ));
    }
    let mut names = Vec::new();
    bundle_files(bundle, bundle, &mut names)?;
    names.sort();
    let mut files = BTreeMap::new();
    for name in names {
        if name == "artifact-manifest.json" {
            continue;
        }
        let digest = sha256_hex(&fs::read(bundle.join(&name)).into_diagnostic()?);
        files.insert(name, digest);
    }
    let mut packages = BTreeMap::new();
    for entry in fs::read_dir(bundle.join("packages")).into_diagnostic()? {
        let path = entry.into_diagnostic()?.path();
        if path
            .extension()
            .is_none_or(|extension| extension != "crate")
        {
            continue;
        }
        let (name, crate_version) = crate_identity(&path)?;
        if packages.insert(name.clone(), crate_version).is_some() {
            return Err(miette!("duplicate archive for {name}"));
        }
    }
    for package in PUBLIC_CRATES {
        if !packages.contains_key(package) {
            return Err(miette!("missing {package} .crate in packages/"));
        }
    }
    let mut executables = vec![
        "nats/nats-server",
        "native/trellis",
        "native/trellis-server",
    ];
    for binary in [
        "postgres/bin/postgres",
        "postgres/bin/initdb",
        "postgres/bin/pg_isready",
        "postgres/bin/createdb",
    ] {
        if bundle.join(binary).is_file() {
            executables.push(binary);
        }
    }
    let manifest = serde_json::json!({
        "source_sha": source_sha,
        "target": target,
        "version": version,
        "packages": packages,
        "files": files,
        "executables": executables,
    });
    fs::write(
        bundle.join("artifact-manifest.json"),
        serde_json::to_string_pretty(&manifest).into_diagnostic()? + "\n",
    )
    .into_diagnostic()?;
    let file = fs::File::create(output).into_diagnostic()?;
    let mut archive = tar::Builder::new(flate2::write::GzEncoder::new(
        file,
        flate2::Compression::default(),
    ));
    archive.append_dir_all(".", bundle).into_diagnostic()?;
    archive
        .into_inner()
        .into_diagnostic()?
        .finish()
        .into_diagnostic()?;
    println!("staged {} for {target} at {source_sha}", output.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn crate_with(directory: &Path, name: &str, body: &[u8], mtime: u64) -> std::path::PathBuf {
        crate_of(
            directory,
            name,
            &[("trellis-runtime-1.0.0/generated/web/index.html", body)],
            mtime,
        )
    }

    fn crate_of(
        directory: &Path,
        name: &str,
        files: &[(&str, &[u8])],
        mtime: u64,
    ) -> std::path::PathBuf {
        let path = directory.join(name);
        let file = fs::File::create(&path).unwrap();
        let mut archive = tar::Builder::new(flate2::write::GzEncoder::new(
            file,
            flate2::Compression::default(),
        ));
        for (entry, body) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            // Recompression metadata is not application content.
            header.set_mtime(mtime);
            header.set_cksum();
            archive.append_data(&mut header, entry, *body).unwrap();
        }
        archive.into_inner().unwrap().finish().unwrap();
        path
    }

    #[test]
    fn identical_content_survives_repackaging() {
        let directory = tempfile::tempdir().unwrap();
        let accepted = crate_with(directory.path(), "a.crate", b"<html>accepted</html>", 1);
        let published = crate_with(directory.path(), "b.crate", b"<html>accepted</html>", 2);
        compare_crate(&accepted, &published).unwrap();
    }

    #[test]
    fn changed_content_blocks_publication() {
        let directory = tempfile::tempdir().unwrap();
        let accepted = crate_with(directory.path(), "a.crate", b"<html>accepted</html>", 1);
        let published = crate_with(directory.path(), "b.crate", b"<html>different</html>", 1);
        let error = compare_crate(&accepted, &published)
            .unwrap_err()
            .to_string();
        assert!(error.contains("generated/web/index.html"), "{error}");
    }

    #[test]
    fn a_republished_version_differs_only_by_what_reaches_dependents() {
        let directory = tempfile::tempdir().unwrap();
        let published = crate_of(
            directory.path(),
            "published.crate",
            &[
                (
                    "trellis-models-1.0.0/.cargo_vcs_info.json",
                    b"{\"sha1\":\"a\"}",
                ),
                ("trellis-models-1.0.0/Cargo.lock", b"old lock"),
                ("trellis-models-1.0.0/src/lib.rs", b"pub mod generated;"),
                (
                    "trellis-models-1.0.0/generated/__types.rs",
                    b"version: \"rc.18\"",
                ),
            ],
            1,
        );
        let unchanged = crate_of(
            directory.path(),
            "unchanged.crate",
            &[
                (
                    "trellis-models-1.0.0/.cargo_vcs_info.json",
                    b"{\"sha1\":\"b\"}",
                ),
                ("trellis-models-1.0.0/Cargo.lock", b"new lock"),
                ("trellis-models-1.0.0/src/lib.rs", b"pub mod generated;"),
                (
                    "trellis-models-1.0.0/generated/__types.rs",
                    b"version: \"rc.18\"",
                ),
            ],
            2,
        );
        assert!(published_differences(&published, &unchanged)
            .unwrap()
            .is_empty());
        let regenerated = crate_of(
            directory.path(),
            "regenerated.crate",
            &[
                ("trellis-models-1.0.0/src/lib.rs", b"pub mod generated;"),
                (
                    "trellis-models-1.0.0/generated/__types.rs",
                    b"version: \"rc.20\"",
                ),
            ],
            1,
        );
        assert_eq!(
            published_differences(&published, &regenerated).unwrap(),
            ["generated/__types.rs"]
        );
    }
}
