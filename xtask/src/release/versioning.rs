use std::fs;
use std::path::{Path, PathBuf};

use miette::{miette, IntoDiagnostic, Result, WrapErr};

pub(super) fn check_versions(repo_root: &Path) -> Result<String> {
    let versions = collect_versions(repo_root)?;
    if versions.is_empty() {
        return Err(miette!("no release-managed Trellis versions were found"));
    }
    let expected = versions[0].version.clone();
    let mismatches: Vec<_> = versions
        .iter()
        .filter(|entry| entry.version != expected)
        .collect();
    if !mismatches.is_empty() {
        let mut message =
            format!("release-managed Trellis versions are inconsistent; expected {expected}");
        for mismatch in mismatches {
            message.push_str(&format!("\n- {} uses {}", mismatch.label, mismatch.version));
        }
        return Err(miette!(message));
    }
    Ok(expected)
}

pub(super) fn bump_versions(repo_root: &Path, from: &str, to: &str) -> Result<Vec<PathBuf>> {
    let mut changed = Vec::new();
    for path in release_manifest_paths(repo_root)? {
        let original = fs::read_to_string(&path)
            .into_diagnostic()
            .wrap_err_with(|| format!("failed to read {}", path.display()))?;
        let updated = if is_json_manifest(&path) {
            let updated = rewrite_json_manifest_version(&original, from, to, &path)?;
            rewrite_js_internal_npm_dependency_versions(&updated, Some(from), to, &path)?
        } else if is_npm_lockfile(&path) {
            rewrite_npm_lockfile_versions(&original, Some(from), to, &path)?
        } else if path
            .file_name()
            .is_some_and(|name| name == "Cargo.toml" || name == "trellis.toml")
        {
            rewrite_cargo_manifest_versions(&original, from, to, &path)?
        } else {
            original.clone()
        };
        if updated != original {
            fs::write(&path, updated)
                .into_diagnostic()
                .wrap_err_with(|| format!("failed to write {}", path.display()))?;
            changed.push(path);
        }
    }
    Ok(changed)
}

pub(super) fn prepare_release(repo_root: &Path, release: &ReleaseVersion) -> Result<Vec<PathBuf>> {
    let mut changed = Vec::new();
    for path in release_manifest_paths(repo_root)? {
        let original = fs::read_to_string(&path)
            .into_diagnostic()
            .wrap_err_with(|| format!("failed to read {}", path.display()))?;
        let updated = if is_json_manifest(&path) {
            let updated = rewrite_json_manifest_version_for_release(
                &original,
                &release.version,
                &release.base_version,
                &path,
            )?;
            rewrite_js_internal_npm_dependency_versions(&updated, None, &release.version, &path)?
        } else if is_npm_lockfile(&path) {
            rewrite_npm_lockfile_versions(&original, None, &release.version, &path)?
        } else if path
            .file_name()
            .is_some_and(|name| name == "Cargo.toml" || name == "trellis.toml")
        {
            rewrite_cargo_manifest_versions_for_release(
                &original,
                &release.version,
                &release.base_version,
                &path,
            )?
        } else {
            original.clone()
        };
        if updated != original {
            fs::write(&path, updated)
                .into_diagnostic()
                .wrap_err_with(|| format!("failed to write {}", path.display()))?;
            changed.push(path);
        }
    }
    Ok(changed)
}

pub(super) fn collect_versions(repo_root: &Path) -> Result<Vec<VersionEntry>> {
    let mut versions = Vec::new();
    for path in release_manifest_paths(repo_root)? {
        let contents = fs::read_to_string(&path)
            .into_diagnostic()
            .wrap_err_with(|| format!("failed to read {}", path.display()))?;
        if is_json_manifest(&path) {
            if let Some(version) = json_manifest_version(&contents) {
                if !is_non_release_sentinel_version(&version) {
                    versions.push(VersionEntry::new(
                        display_repo_path(repo_root, &path),
                        version,
                    ));
                }
            }
            collect_js_internal_npm_versions(repo_root, &path, &contents, &mut versions);
            continue;
        }
        if is_npm_lockfile(&path) {
            collect_npm_lockfile_versions(repo_root, &path, &contents, &mut versions)?;
            continue;
        }

        if path
            .file_name()
            .is_some_and(|name| name == "Cargo.toml" || name == "trellis.toml")
        {
            collect_cargo_versions(repo_root, &path, &contents, &mut versions);
            continue;
        }
    }
    Ok(versions)
}

fn release_manifest_paths(repo_root: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    collect_manifest_paths(&repo_root.join("generated"), &mut paths)?;
    collect_manifest_paths(&repo_root.join("ts"), &mut paths)?;
    paths.push(repo_root.join("Cargo.toml"));
    collect_manifest_paths(&repo_root.join("crates"), &mut paths)?;
    // The external testkit fixture carries release-managed versions in its own
    // manifest and its generated application package.
    collect_manifest_paths(&repo_root.join("integration/fixtures/testkit"), &mut paths)?;
    // External consumers built by the verification graph pin the released
    // library version; keep their internal dependency pins in sync so a
    // prerelease candidate resolves against the locally patched checkout.
    collect_manifest_paths(&repo_root.join("integration/fixtures/runtime"), &mut paths)?;
    collect_manifest_paths(
        &repo_root.join("integration/fixtures/runtime-pinned"),
        &mut paths,
    )?;
    collect_manifest_paths(&repo_root.join("demos/rust"), &mut paths)?;
    for directory in [
        "benchmarks/runtime/native",
        "benchmarks/runtime/crates",
        "benchmarks/runtime/packages",
    ] {
        collect_manifest_paths(&repo_root.join(directory), &mut paths)?;
    }
    for relative_path in [
        "crates/builtin-contracts/trellis.toml",
        "ts/packages/trellis-testkit/trellis.toml",
        "integration/fixtures/testkit/trellis.toml",
        "benchmarks/runtime/trellis.toml",
        "web/package.json",
        "portal/package.json",
        "docs/package.json",
        "demos/ts/package.json",
        "demos/app/package.json",
        "docs/examples/orders/package.json",
        // The workspace lock records each workspace package's version and
        // internal dependency specs; they move with the manifests.
        "package-lock.json",
    ] {
        let path = repo_root.join(relative_path);
        if path.exists() {
            paths.push(path);
        }
    }
    paths.sort();
    paths.dedup();
    // Generated packages are git-ignored build output that `cargo xtask
    // install` regenerates from the prepared versions; only authored manifests
    // carry release versions.
    let mut check = std::process::Command::new("git")
        .args(["check-ignore", "--stdin"])
        .current_dir(repo_root)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .into_diagnostic()?;
    {
        use std::io::Write;
        let input = paths
            .iter()
            .map(|path| format!("{}\n", path.display()))
            .collect::<String>();
        let mut stdin = check.stdin.take().expect("piped stdin");
        // Outside a git checkout git exits before reading; nothing is ignored.
        match stdin.write_all(input.as_bytes()) {
            Err(error) if error.kind() != std::io::ErrorKind::BrokenPipe => {
                return Err(error).into_diagnostic();
            }
            _ => {}
        }
    }
    let ignored =
        String::from_utf8(check.wait_with_output().into_diagnostic()?.stdout).into_diagnostic()?;
    let ignored = ignored
        .lines()
        .map(PathBuf::from)
        .collect::<std::collections::HashSet<_>>();
    paths.retain(|path| !ignored.contains(path));
    Ok(paths)
}

fn collect_manifest_paths(dir: &Path, paths: &mut Vec<PathBuf>) -> Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)
        .into_diagnostic()
        .wrap_err_with(|| format!("failed to read directory {}", dir.display()))?
    {
        let entry = entry.into_diagnostic()?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if entry.file_type().into_diagnostic()?.is_dir() {
            if matches!(
                name.as_ref(),
                ".git" | "node_modules" | ".svelte-kit" | "target"
            ) {
                continue;
            }
            collect_manifest_paths(&path, paths)?;
            continue;
        }
        if is_json_manifest(&path) || path.file_name().is_some_and(|file| file == "Cargo.toml") {
            paths.push(path);
        }
    }
    Ok(())
}

fn is_json_manifest(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name == "package.json")
}

fn is_npm_lockfile(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| name == "package-lock.json")
}

/// The internal workspace package versions and internal dependency specs an
/// npm lockfile records.
fn collect_npm_lockfile_versions(
    repo_root: &Path,
    path: &Path,
    contents: &str,
    versions: &mut Vec<VersionEntry>,
) -> Result<()> {
    let lock: serde_json::Value = serde_json::from_str(contents)
        .into_diagnostic()
        .wrap_err_with(|| format!("failed to parse {}", path.display()))?;
    let label = display_repo_path(repo_root, path);
    let Some(packages) = lock.get("packages").and_then(serde_json::Value::as_object) else {
        return Ok(());
    };
    for (key, entry) in packages {
        let name = entry
            .get("name")
            .and_then(serde_json::Value::as_str)
            .filter(|name| is_internal_npm_package(name));
        let version = entry.get("version").and_then(serde_json::Value::as_str);
        if let (Some(name), Some(version)) = (name, version) {
            if !is_non_release_sentinel_version(version) {
                versions.push(VersionEntry::new(
                    format!("{label} {name} version"),
                    version.to_string(),
                ));
            }
        }
        for section in ["dependencies", "devDependencies", "peerDependencies"] {
            let Some(dependencies) = entry.get(section).and_then(serde_json::Value::as_object)
            else {
                continue;
            };
            for (dependency, spec) in dependencies {
                if !is_internal_npm_package(dependency) {
                    continue;
                }
                if let Some(version) = spec.as_str().and_then(npm_dependency_spec_version) {
                    versions.push(VersionEntry::new(
                        format!("{label} {key:?} dependency {dependency}"),
                        version,
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Move an npm lockfile's internal workspace package versions and internal
/// dependency specs to `to`, under the same rules as a manifest's. npm writes
/// each entry's `version` on the line after its `name`.
fn rewrite_npm_lockfile_versions(
    contents: &str,
    from: Option<&str>,
    to: &str,
    path: &Path,
) -> Result<String> {
    let mut lines = Vec::new();
    let mut internal_entry: Option<String> = None;
    for line in contents.lines() {
        let trimmed = line.trim();
        let entry = internal_entry.take();
        internal_entry = trimmed
            .strip_prefix("\"name\": \"")
            .and_then(|rest| rest.strip_suffix("\","))
            .filter(|name| is_internal_npm_package(name))
            .map(str::to_owned);
        let version = trimmed
            .strip_prefix("\"version\": \"")
            .and_then(|rest| rest.split_once('"'))
            .map(|(version, _)| version);
        let (Some(name), Some(version)) = (entry, version) else {
            lines.push(line.to_string());
            continue;
        };
        if version != to && !is_non_release_sentinel_version(version) {
            match from {
                Some(from) if version != from => {
                    return Err(miette!(
                        "{} {name} uses version {version}, expected {from} or {to}",
                        path.display()
                    ));
                }
                None => require_version_base(version, &version_base(to)?, path, &name)?,
                _ => {}
            }
            lines.push(line.replacen(&format!("\"{version}\""), &format!("\"{to}\""), 1));
            continue;
        }
        lines.push(line.to_string());
    }
    let mut updated = lines.join("\n");
    if contents.ends_with('\n') {
        updated.push('\n');
    }
    rewrite_js_internal_npm_dependency_versions(&updated, from, to, path)
}

fn json_manifest_version(contents: &str) -> Option<String> {
    // Native-IDL outputs retain their project's version independently of the SDK.
    if serde_json::from_str::<serde_json::Value>(contents).is_ok_and(|manifest| {
        manifest
            .get("trellisGenerated")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    }) {
        return None;
    }
    for line in contents.lines() {
        if !line.contains("\"version\"") {
            continue;
        }
        let colon = line.find(':')?;
        let after_colon = &line[colon + 1..];
        let start = after_colon.find('"')? + colon + 2;
        let end = line[start..].find('"')? + start;
        return Some(line[start..end].to_string());
    }
    None
}

pub(super) fn rewrite_json_manifest_version(
    contents: &str,
    from: &str,
    to: &str,
    path: &Path,
) -> Result<String> {
    let Some(version) = json_manifest_version(contents) else {
        return Ok(contents.to_string());
    };
    if is_non_release_sentinel_version(&version) {
        return Ok(contents.to_string());
    }
    if version == to {
        return Ok(contents.to_string());
    }
    if version != from {
        return Err(miette!(
            "{} uses version {}, expected {from} or {to}",
            path.display(),
            version
        ));
    }
    Ok(replace_first_version_literal(contents, &version, to))
}

pub(super) fn rewrite_json_manifest_version_for_release(
    contents: &str,
    release_version: &str,
    expected_base_version: &str,
    path: &Path,
) -> Result<String> {
    let Some(version) = json_manifest_version(contents) else {
        return Ok(contents.to_string());
    };
    if is_non_release_sentinel_version(&version) {
        return Ok(contents.to_string());
    }
    let actual_base_version = version_base(&version)?;
    if actual_base_version != expected_base_version {
        return Err(miette!(
            "{} uses version {}, but release tag requires base version {expected_base_version}",
            path.display(),
            version
        ));
    }
    if version == release_version {
        return Ok(contents.to_string());
    }
    Ok(replace_first_version_literal(
        contents,
        &version,
        release_version,
    ))
}

fn collect_js_internal_npm_versions(
    repo_root: &Path,
    path: &Path,
    contents: &str,
    versions: &mut Vec<VersionEntry>,
) {
    for line in contents.lines() {
        let trimmed = line.trim();
        let Some((name, spec)) = json_like_string_property(trimmed) else {
            continue;
        };
        if !is_internal_npm_package(&name) {
            continue;
        }
        if let Some(version) = npm_dependency_spec_version(&spec) {
            versions.push(VersionEntry::new(
                format!("{} dependency {name}", display_repo_path(repo_root, path)),
                version,
            ));
        }
    }
}

/// Point internal npm dependencies at `to`. A bump requires each to be at
/// `from`; a release (`from` is `None`) accepts any version on `to`'s base, such
/// as the previous prerelease.
pub(super) fn rewrite_js_internal_npm_dependency_versions(
    contents: &str,
    from: Option<&str>,
    to: &str,
    path: &Path,
) -> Result<String> {
    let mut lines = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        let Some((name, spec)) = json_like_string_property(trimmed) else {
            lines.push(line.to_string());
            continue;
        };
        if !is_internal_npm_package(&name) {
            lines.push(line.to_string());
            continue;
        }

        let Some(version) = npm_dependency_spec_version(&spec) else {
            lines.push(line.to_string());
            continue;
        };
        if version == to {
            lines.push(line.to_string());
            continue;
        }
        match from {
            Some(from) if version != from => {
                return Err(miette!(
                    "{} dependency {name} uses version {}, expected {from} or {to}",
                    path.display(),
                    version
                ));
            }
            None => require_version_base(
                &version,
                &version_base(to)?,
                path,
                &format!("dependency {name}"),
            )?,
            _ => {}
        }

        let replacement = replace_npm_dependency_spec_version(&spec, to);
        lines.push(line.replacen(&format!("\"{spec}\""), &format!("\"{replacement}\""), 1));
    }
    let mut updated = lines.join("\n");
    if contents.ends_with('\n') {
        updated.push('\n');
    }
    Ok(updated)
}

fn json_like_string_property(trimmed: &str) -> Option<(String, String)> {
    let property_start = trimmed.find("\"@oatscenter/")?;
    let rest = trimmed[property_start..].strip_prefix('"')?;
    let (name, after_name) = rest.split_once('"')?;
    let after_colon = after_name.trim_start().strip_prefix(':')?.trim_start();
    let value_rest = after_colon.strip_prefix('"')?;
    let (value, _) = value_rest.split_once('"')?;
    Some((name.to_string(), value.to_string()))
}

fn npm_dependency_spec_version(spec: &str) -> Option<String> {
    let version = spec.strip_prefix(['^', '~']).unwrap_or(spec);
    version_base(version).ok()?;
    Some(version.to_string())
}

fn replace_npm_dependency_spec_version(spec: &str, version: &str) -> String {
    let prefix = spec
        .chars()
        .next()
        .filter(|ch| matches!(ch, '^' | '~'))
        .map(|ch| ch.to_string())
        .unwrap_or_default();
    format!("{prefix}{version}")
}

fn replace_first_version_literal(contents: &str, from: &str, to: &str) -> String {
    let target = format!("\"version\": \"{from}\"");
    let replacement = format!("\"version\": \"{to}\"");
    if contents.contains(&target) {
        return contents.replacen(&target, &replacement, 1);
    }
    contents.replacen(
        &format!("\"version\":\"{from}\""),
        &format!("\"version\":\"{to}\""),
        1,
    )
}

fn collect_cargo_versions(
    repo_root: &Path,
    path: &Path,
    contents: &str,
    versions: &mut Vec<VersionEntry>,
) {
    let package_name = cargo_package_name(contents);
    let mut section = CargoSection::Other;
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            section = match trimmed {
                "[package]" => CargoSection::Package,
                "[workspace.package]" => CargoSection::WorkspacePackage,
                _ => CargoSection::Other,
            };
            continue;
        }
        if matches!(section, CargoSection::WorkspacePackage) {
            if let Some(version) = cargo_version_assignment(trimmed) {
                if is_non_release_sentinel_version(&version) {
                    continue;
                }
                versions.push(VersionEntry::new(
                    "rust workspace version".to_string(),
                    version,
                ));
            }
        }
        if matches!(section, CargoSection::Package)
            && package_name.as_deref().is_some_and(is_internal_rust_crate)
        {
            if let Some(version) = cargo_version_assignment(trimmed) {
                if is_non_release_sentinel_version(&version) {
                    continue;
                }
                versions.push(VersionEntry::new(
                    format!("{} package version", display_repo_path(repo_root, path)),
                    version,
                ));
            }
        }
        if let Some((name, version)) = cargo_dependency_version(trimmed) {
            if is_internal_rust_crate(&name) {
                versions.push(VersionEntry::new(
                    format!("{} dependency {name}", display_repo_path(repo_root, path)),
                    version,
                ));
            }
        }
    }
}

pub(super) fn rewrite_cargo_manifest_versions(
    contents: &str,
    from: &str,
    to: &str,
    path: &Path,
) -> Result<String> {
    let package_name = cargo_package_name(contents);
    let mut section = CargoSection::Other;
    let mut lines = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            section = match trimmed {
                "[package]" => CargoSection::Package,
                "[workspace.package]" => CargoSection::WorkspacePackage,
                _ => CargoSection::Other,
            };
            lines.push(line.to_string());
            continue;
        }

        let should_update_package_version = matches!(section, CargoSection::WorkspacePackage)
            || (matches!(section, CargoSection::Package)
                && package_name.as_deref().is_some_and(is_internal_rust_crate));
        if should_update_package_version {
            if let Some(version) = cargo_version_assignment(trimmed) {
                if is_non_release_sentinel_version(&version) {
                    lines.push(line.to_string());
                    continue;
                }
                if version != from {
                    if version == to {
                        lines.push(line.to_string());
                        continue;
                    }
                    return Err(miette!(
                        "{} uses version {}, expected {from} or {to}",
                        path.display(),
                        version
                    ));
                }
                lines.push(line.replacen(&format!("\"{from}\""), &format!("\"{to}\""), 1));
                continue;
            }
        }

        if let Some((name, version)) = cargo_dependency_version(trimmed) {
            if is_internal_rust_crate(&name) {
                if version != from {
                    if version == to {
                        lines.push(line.to_string());
                        continue;
                    }
                    return Err(miette!(
                        "{} dependency {name} uses version {}, expected {from} or {to}",
                        path.display(),
                        version
                    ));
                }
                let from_literal = format!("\"{from}\"");
                let to_literal = format!("\"{to}\"");
                lines.push(if trimmed.contains('{') {
                    line.replacen(
                        &format!("version = {from_literal}"),
                        &format!("version = {to_literal}"),
                        1,
                    )
                } else {
                    line.replacen(&from_literal, &to_literal, 1)
                });
                continue;
            }
        }
        lines.push(line.to_string());
    }
    let mut updated = lines.join("\n");
    if contents.ends_with('\n') {
        updated.push('\n');
    }
    Ok(updated)
}

pub(super) fn rewrite_cargo_manifest_versions_for_release(
    contents: &str,
    release_version: &str,
    expected_base_version: &str,
    path: &Path,
) -> Result<String> {
    let package_name = cargo_package_name(contents);
    let mut section = CargoSection::Other;
    let mut lines = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            section = match trimmed {
                "[package]" => CargoSection::Package,
                "[workspace.package]" => CargoSection::WorkspacePackage,
                _ => CargoSection::Other,
            };
            lines.push(line.to_string());
            continue;
        }

        let should_update_package_version = matches!(section, CargoSection::WorkspacePackage)
            || (matches!(section, CargoSection::Package)
                && package_name.as_deref().is_some_and(is_internal_rust_crate));
        if should_update_package_version {
            if let Some(version) = cargo_version_assignment(trimmed) {
                if is_non_release_sentinel_version(&version) {
                    lines.push(line.to_string());
                    continue;
                }
                require_version_base(&version, expected_base_version, path, "version")?;
                lines.push(line.replacen(
                    &format!("\"{version}\""),
                    &format!("\"{release_version}\""),
                    1,
                ));
                continue;
            }
        }

        if let Some((name, version)) = cargo_dependency_version(trimmed) {
            if is_internal_rust_crate(&name) {
                require_version_base(
                    &version,
                    expected_base_version,
                    path,
                    &format!("dependency {name}"),
                )?;
                let from_literal = format!("\"{version}\"");
                let to_literal = format!("\"{release_version}\"");
                lines.push(if trimmed.contains('{') {
                    line.replacen(
                        &format!("version = {from_literal}"),
                        &format!("version = {to_literal}"),
                        1,
                    )
                } else {
                    line.replacen(&from_literal, &to_literal, 1)
                });
                continue;
            }
        }
        lines.push(line.to_string());
    }
    let mut updated = lines.join("\n");
    if contents.ends_with('\n') {
        updated.push('\n');
    }
    Ok(updated)
}

fn require_version_base(
    version: &str,
    expected_base_version: &str,
    path: &Path,
    label: &str,
) -> Result<()> {
    let actual_base_version = version_base(version)?;
    if actual_base_version == expected_base_version {
        Ok(())
    } else {
        Err(miette!(
            "{} {label} uses version {version}, but release tag requires base \
            version {expected_base_version}",
            path.display()
        ))
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum CargoSection {
    Package,
    WorkspacePackage,
    Other,
}

fn cargo_package_name(contents: &str) -> Option<String> {
    let mut in_package = false;
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_package = trimmed == "[package]";
            continue;
        }
        if in_package && trimmed.starts_with("name") {
            return quoted_value_after_equals(trimmed);
        }
    }
    None
}

fn cargo_version_assignment(trimmed: &str) -> Option<String> {
    if !trimmed.starts_with("version") || trimmed.contains("workspace") {
        return None;
    }
    quoted_value_after_equals(trimmed)
}

fn cargo_dependency_version(trimmed: &str) -> Option<(String, String)> {
    let (name, rest) = trimmed.split_once('=')?;
    let rest = rest.trim();
    let version = if let Some(bare) = rest.strip_prefix('"') {
        bare.strip_suffix('"')?.to_string()
    } else {
        let version_index = rest.find("version")?;
        quoted_value_after_equals(&rest[version_index..])?
    };
    Some((name.trim().to_string(), version))
}

fn quoted_value_after_equals(value: &str) -> Option<String> {
    let equals = value.find('=')?;
    let rest = &value[equals + 1..];
    let start = rest.find('"')? + equals + 2;
    let end = value[start..].find('"')? + start;
    Some(value[start..end].to_string())
}

fn is_internal_rust_crate(name: &str) -> bool {
    name.starts_with("trellis-") && !matches!(name, "trellis-protocol" | "trellis-models")
}

/// Change one independently versioned component and its actual dependency requirements.
pub(super) fn prepare_component(
    root: &Path,
    name: &str,
    manifest: &str,
    version: &str,
) -> Result<Vec<PathBuf>> {
    let mut changed = Vec::new();
    let component = root.join(manifest);
    let mut paths = release_manifest_paths(root)?;
    paths.push(component.clone());
    paths.sort();
    paths.dedup();
    for path in paths {
        if path
            .file_name()
            .is_none_or(|file| file != component.file_name().expect("component manifest"))
        {
            continue;
        }
        let source = fs::read_to_string(&path).into_diagnostic()?;
        let mut document = source.parse::<toml_edit::DocumentMut>().into_diagnostic()?;
        if path == component {
            document["package"]["version"] = toml_edit::value(version);
        }
        let update = |dependencies: &mut toml_edit::Item| {
            let Some(dependencies) = dependencies.as_table_like_mut() else {
                return;
            };
            for (key, dependency) in dependencies.iter_mut() {
                let actual = dependency
                    .get("package")
                    .and_then(toml_edit::Item::as_str)
                    .unwrap_or(&key);
                if actual != name {
                    continue;
                }
                if dependency.is_str() {
                    *dependency = toml_edit::value(version);
                } else if dependency.get("version").is_some() {
                    dependency["version"] = toml_edit::value(version);
                }
            }
        };
        for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
            if let Some(dependencies) = document.get_mut(section) {
                update(dependencies);
            }
        }
        if let Some(workspace) = document.get_mut("workspace") {
            if let Some(dependencies) = workspace.get_mut("dependencies") {
                update(dependencies);
            }
        }
        if let Some(targets) = document
            .get_mut("target")
            .and_then(toml_edit::Item::as_table_like_mut)
        {
            for (_, target) in targets.iter_mut() {
                for section in ["dependencies", "dev-dependencies", "build-dependencies"] {
                    if let Some(dependencies) = target.get_mut(section) {
                        update(dependencies);
                    }
                }
            }
        }
        let output = document.to_string();
        if output != source {
            fs::write(&path, output).into_diagnostic()?;
            changed.push(path);
        }
    }
    Ok(changed)
}

fn is_internal_npm_package(name: &str) -> bool {
    matches!(
        name,
        "@oatscenter/result"
            | "@oatscenter/trellis"
            | "@oatscenter/trellis-verifier"
            | "@oatscenter/trellis-svelte"
            | "@oatscenter/trellis-testkit"
    )
}

pub(super) fn require_stable_version(version: &str, label: &str) -> Result<()> {
    if is_stable_semver(version) {
        Ok(())
    } else {
        Err(miette!(
            "{label} must be a stable semver version like 0.9.0"
        ))
    }
}

pub(super) fn parse_release_tag(tag: &str) -> Result<ReleaseVersion> {
    let tag = tag.trim();
    let Some(version) = tag.strip_prefix('v') else {
        return Err(miette!(
            "invalid release tag `{tag}`; expected a tag like v0.100.0 or v0.100.0-rc.1"
        ));
    };
    let base_version = version_base(version)?;
    Ok(ReleaseVersion {
        version: version.to_string(),
        base_version,
    })
}

pub(super) fn version_base(version: &str) -> Result<String> {
    let version = version.trim();
    let suffix_start = [version.find('-'), version.find('+')]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(version.len());
    let base = &version[..suffix_start];
    if is_stable_semver(base) {
        if !version
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '+'))
        {
            return Err(miette!("invalid release version `{version}`"));
        }
        Ok(base.to_string())
    } else {
        Err(miette!("invalid release version `{version}`"))
    }
}

pub(super) fn write_github_env(name: &str, value: &str) -> Result<()> {
    let Some(path) = std::env::var_os("GITHUB_ENV") else {
        return Ok(());
    };
    if path.is_empty() {
        return Ok(());
    }
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .into_diagnostic()
        .wrap_err("failed to open GITHUB_ENV")?;
    use std::io::Write;
    writeln!(file, "{name}={value}")
        .into_diagnostic()
        .wrap_err("failed to write GITHUB_ENV")
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct ReleaseVersion {
    pub(super) version: String,
    pub(super) base_version: String,
}

fn is_stable_semver(version: &str) -> bool {
    let mut parts = version.split('.');
    let Some(major) = parts.next() else {
        return false;
    };
    let Some(minor) = parts.next() else {
        return false;
    };
    let Some(patch) = parts.next() else {
        return false;
    };
    parts.next().is_none()
        && [major, minor, patch]
            .iter()
            .all(|part| !part.is_empty() && part.chars().all(|ch| ch.is_ascii_digit()))
}

pub(super) fn is_non_release_sentinel_version(version: &str) -> bool {
    version == "0.0.0" || version.starts_with("0.0.0-")
}

pub(super) fn display_repo_path(repo_root: &Path, path: &Path) -> String {
    path.strip_prefix(repo_root)
        .unwrap_or(path)
        .display()
        .to_string()
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct VersionEntry {
    pub(super) label: String,
    pub(super) version: String,
}

impl VersionEntry {
    fn new(label: String, version: String) -> Self {
        Self { label, version }
    }
}
